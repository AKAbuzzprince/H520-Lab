"""FRA-04 history collection and temporal membership proxy QA. No price or alpha data."""
import csv,hashlib,json,os,re,socket,sys,time
from collections import Counter,defaultdict
from datetime import date,timedelta
from pathlib import Path
import duckdb
import requests
import fra03_etf_source_probe as sse

START="2019-01-01"; END="2026-09-24"
OUT=Path("fra04_results");OUT.mkdir(exist_ok=True)

def calendar(path):
    assert hashlib.file_digest(open(path,"rb"),"sha256").hexdigest()==sse.SOURCE
    db=duckdb.connect(path,read_only=True)
    ds=[str(x[0]) for x in db.execute("""SELECT CAST(calendar_date AS DATE) FROM trade_calendar
      WHERE calendar_date BETWEEN '2019-01-01' AND '2026-09-24'
      AND TRY_CAST(is_trading_day AS INTEGER)=1 ORDER BY 1""").fetchall()]
    db.close()
    assert len(ds)==len(set(ds)) and all(START<=d<=END for d in ds)
    return ds

def writecsv(path, rows, fields):
    with path.open("w",newline="",encoding="utf-8") as f:
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
def readcsv(path):
    with path.open(encoding="utf-8",newline="") as f:return list(csv.DictReader(f))

def mondays(ds):
    result={}
    for d in ds:
        yr,w,_=date.fromisoformat(d).isocalendar()
        result.setdefault((yr,w),d)
    return list(result.values())

def probe_dates(ds):
    res=[]
    for y in (2019,2021,2023,2025,2026):
        res.append(next(d for d in ds if d.startswith(str(y)+"-01")))
        fridays=[date(y,6,i) for i in range(1,15) if date(y,6,i).weekday()==4]
        assert len(fridays)==2
        res.append(next(d for d in ds if d>str(fridays[1])))
    assert len(set(res))==10 and all(d<=END for d in res)
    return res

def members(ds, mode):
    import baostock as bs
    socket.setdefaulttimeout(20)
    reports=[]; rows=[]
    login=bs.login()
    logged=login.error_code=="0"
    stop=False;bad=0
    try:
      for d in ds:
        r={"request_date":d,"update_date":None,"count":0,"pass":False,"reason":None,"code_hash":None}
        if not logged or stop:r["reason"]="LOGIN_OR_CONNECTION_BLOCK"
        else:
          try:
            q=bs.query_zz500_stocks(date=d)
            if q.error_code!="0":r["reason"]="API_"+str(q.error_code)
            else:
              fields=[x.lower() for x in q.fields]
              assert "updatedate" in fields and "code" in fields
              a,b=fields.index("updatedate"),fields.index("code")
              raw=[]
              while q.error_code=="0" and q.next():
                  item=q.get_row_data();raw.append((item[a],item[b]))
              if q.error_code!="0":r["reason"]="ITERATION_ERROR"
              elif not raw:r["reason"]="EMPTY"
              else:
                  stamp={x[0] for x in raw};codes=[x[1] for x in raw]
                  r["count"]=len(codes)
                  if len(stamp)!=1:r["reason"]="MULTIPLE_UPDATE_DATES"
                  else:
                      u=next(iter(stamp)); delta=(date.fromisoformat(d)-date.fromisoformat(u)).days
                      if not (0<=delta<=14):r["reason"]="FUTURE_OR_STALE_UPDATE"
                      elif not (490<=len(codes)<=500 and len(set(codes))==len(codes) and all(re.fullmatch(r"(sh|sz)[.][0-9]{6}",c) for c in codes)):r["reason"]="INVALID_MEMBERSHIP"
                      else:
                          h=hashlib.sha256("\n".join(sorted(codes)).encode()).hexdigest()
                          r.update(update_date=u,pass_=True,reason="DATED_SNAPSHOT_VALID",code_hash=h)
                          r["pass"]=r.pop("pass_")
                          rows.extend({"request_date":d,"update_date":u,"code":c,"code_hash":h} for c in sorted(codes))
          except Exception as ex:r["reason"]="ERROR_"+type(ex).__name__
          if r["pass"]:bad=0
          else:bad+=1
          if bad>=5:stop=True
          time.sleep(.2)
        reports.append(r)
        if mode=="probe" or not r["pass"] or len(reports)%25==0:print("FRA04_MEMBER "+json.dumps(r),flush=True)
    finally:
      if logged:bs.logout()
    writecsv(OUT/"membership.csv",rows,["request_date","update_date","code","code_hash"])
    writecsv(OUT/"membership_status.csv",reports,["request_date","update_date","count","pass","reason","code_hash"])
    valid=sum(r["pass"] for r in reports);distinct=len({r["code_hash"] for r in reports if r["pass"]})
    gate="PASS_MEMBERSHIP_PROBE" if mode=="probe" and valid==len(ds)==10 and distinct>=2 else ("BLOCK_MEMBERSHIP_PROBE" if mode=="probe" else "COLLECTION_COMPLETE")
    print("FRA04_MEMBERSHIP_RESULT "+json.dumps({"mode":mode,"gate":gate,"requested":len(ds),"valid":valid,"distinct_sets":distinct}),flush=True)
    if mode=="probe" and os.getenv("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"],"a") as f:f.write("pass="+str(gate=="PASS_MEMBERSHIP_PROBE").lower()+"\n")

def shares(ds, part):
    sse.RAW=OUT/"raw";sse.RAW.mkdir(exist_ok=True)
    reports=[];values=[];bad=0;access=0;stop=False
    with requests.Session() as session:
      for d in ds:
        if stop:
            r={"date":d,"pass":False,"http_status":None,"rows":0,"valid_fixed_funds":0,"sha256":None,"reason":"STOPPED_AFTER_FAILURES"};v=[]
        else:
            r,v=sse.probe(session,d)
            if r["pass"]:bad=0;access=0
            else:
                bad+=1
                if r["http_status"] in (401,403,429) or (r["reason"] or "").startswith("REQUEST_"):access+=1
                else:access=0
            if bad>=10 or access>=3:stop=True
            time.sleep(1.25)
        reports.append(r);values.extend(v)
        if not r["pass"] or len(reports)%50==0:
            print("FRA04_SHARE "+json.dumps({"part":part,"processed":len(reports),"total":len(ds),**r}),flush=True)
    writecsv(OUT/"share_status.csv",reports,["date","pass","http_status","rows","valid_fixed_funds","sha256","reason"])
    writecsv(OUT/"fixed_fund_shares.csv",values,["date","code","raw_tot_vol","source_sha256"])
    print("FRA04_SHARE_RESULT "+json.dumps({"part":part,"requested":len(ds),"valid":sum(r["pass"] for r in reports),"rows":len(values)}),flush=True)

def combine(ds,root):
    root=Path(root); ss=[]; vals=[]
    for part in ("early","late"):
        p=root/("FRA04-shares-"+part)
        ss+=readcsv(p/"share_status.csv");vals+=readcsv(p/"fixed_fund_shares.csv")
    p=root/"FRA04-membership"
    ms=readcsv(p/"membership_status.csv"); mm=readcsv(p/"membership.csv")
    valid=lambda r:r["pass"]=="True"
    assert sorted(r["date"] for r in ss)==ds
    weeks=mondays(ds);assert sorted(r["request_date"] for r in ms)==weeks
    exp={r["date"] for r in ss if valid(r)}
    assert len(vals)==len(exp)*3 and len({(r["date"],r["code"]) for r in vals})==len(vals)
    assert {r["date"] for r in vals}==exp
    assert all(r["date"] in exp and r["code"] in sse.FUNDS for r in vals)
    sha={r["date"]:r["sha256"] for r in ss if valid(r)}
    assert all(r["source_sha256"]==sha[r["date"]] for r in vals)
    # Verify original response bytes and count expected-date archive.
    for part in ("early","late"):
      for f in (root/("FRA04-shares-"+part)/"raw").glob("*.json"):
        if f.stem in exp: assert hashlib.sha256(f.read_bytes()).hexdigest()==sha[f.stem]
    assert all(any((root/("FRA04-shares-"+part)/"raw"/(d+".json")).is_file() for part in ("early","late")) for d in exp)
    expected={r["request_date"]:r for r in ms if valid(r)}
    got=defaultdict(list);keys=set()
    for r in mm:
        k=(r["request_date"],r["code"]);assert k not in keys;keys.add(k)
        assert r["request_date"] in expected and r["update_date"]<=r["request_date"]<=END
        assert r["update_date"]==expected[r["request_date"]]["update_date"] and r["code_hash"]==expected[r["request_date"]]["code_hash"]
        got[r["request_date"]].append(r["code"])
    assert set(got)==set(expected)
    for d,codes in got.items():
        assert len(codes)==int(expected[d]["count"]) and hashlib.sha256("\n".join(sorted(codes)).encode()).hexdigest()==expected[d]["code_hash"]
    year={}
    for y in range(2019,2027):
        s=[r for r in ss if r["date"][:4]==str(y)];m=[r for r in ms if r["request_date"][:4]==str(y)]
        year[str(y)]={"share_days":len(s),"share_valid":sum(map(valid,s)),"share_coverage":sum(map(valid,s))/len(s),
          "member_weeks":len(m),"member_valid":sum(map(valid,m)),"member_coverage":sum(map(valid,m))/len(m)}
    member_coverage=len(expected)/len(weeks)
    adj=sum(a in exp and b in exp for a,b in zip(ds,ds[1:]))
    gate=all(r["share_coverage"]>=.99 and r["member_coverage"]>=.95 for r in year.values()) and member_coverage>=.99
    report={"gate":"PASS_DATA_PROXY_ONLY" if gate else "BLOCK_DATA_COVERAGE","share_days_expected":len(ds),"share_days_valid":len(exp),"consecutive_valid_share_pairs":adj,"share_rows":len(vals),"member_weeks_expected":len(weeks),"member_weeks_valid":len(expected),"member_rows":len(mm),"members_coverage":member_coverage,"years":year,"cutoff":END,"first_release_vintage_verified":False,"actual_pcf_verified":False,"alpha_tested":False}
    writecsv(OUT/"fixed_fund_shares.csv",vals,["date","code","raw_tot_vol","source_sha256"])
    writecsv(OUT/"share_status.csv",ss,["date","pass","http_status","rows","valid_fixed_funds","sha256","reason"])
    writecsv(OUT/"membership.csv",mm,["request_date","update_date","code","code_hash"])
    writecsv(OUT/"membership_status.csv",ms,["request_date","update_date","count","pass","reason","code_hash"])
    (OUT/"report.json").write_text(json.dumps(report,indent=2),encoding="utf-8")
    hashes={f.name:hashlib.sha256(f.read_bytes()).hexdigest() for f in OUT.glob("*") if f.is_file()}
    (OUT/"sha256.json").write_text(json.dumps(hashes,indent=2),encoding="utf-8")
    print("FRA04_RESULT "+json.dumps(report),flush=True)

if __name__=="__main__":
    mode=sys.argv[1];ds=calendar(sys.argv[2])
    if mode=="probe":members(probe_dates(ds),mode)
    elif mode=="membership":members(mondays(ds),mode)
    elif mode=="shares":
        part=sys.argv[3];assert part in ("early","late")
        shares([d for d in ds if (d<"2023-01-01")== (part=="early")],part)
    elif mode=="combine":combine(ds,sys.argv[3])
    else:raise ValueError(mode)
