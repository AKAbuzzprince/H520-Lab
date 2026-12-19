"""FRA-04R pinned archive fix. No outcomes, no price-label access."""
import csv,hashlib,json,os,re,sys
from pathlib import Path
from collections import defaultdict
import duckdb,requests
import fra04_passive_history as f4
import fra03_etf_source_probe as sse

END="2026-08-07"; START="2022-01-01"
OUT=Path("fra04r2_results");OUT.mkdir(exist_ok=True)
COMMIT="dd1604c5176176f6cf6418c2a4bab0277b51d4ff"
BLOB="aee21475a1c22e7fe220a1658815b31a04403c40"
URL="https://raw.githubusercontent.com/unliftedq/index-constitution/"+COMMIT+"/history/csi500.csv"
CHECKS=Path("research/official_csi500_checks.json")
def cal(path):return [d for d in f4.calendar(path) if START<=d<=END]
def write(name,rows,fields):f4.writecsv(OUT/name,rows,fields)
def one_archive(path,ds):
    r=requests.get(URL,timeout=(10,30));r.raise_for_status()
    raw=r.content; gitsha=hashlib.sha1(b"blob "+str(len(raw)).encode()+b"\0"+raw).hexdigest()
    assert gitsha==BLOB,(gitsha,BLOB)
    (OUT/"csi500_intervals_original.csv").write_bytes(raw)
    rows=list(csv.DictReader(raw.decode("utf-8-sig").splitlines()))
    assert len(rows)==1097 and all(re.fullmatch(r"(SH|SZ)[0-9]{6}",x["symbol"]) and x["opt-in"] and x["opt-in"]<=END and (not x["opt-out"] or x["opt-in"]<x["opt-out"]<=END) for x in rows)
    assert len({(x["symbol"],x["opt-in"],x["opt-out"]) for x in rows})==len(rows)
    def symbols(d):return [x["symbol"] for x in rows if x["opt-in"]<d and (not x["opt-out"] or d<=x["opt-out"])]
    official=[]
    for c in json.loads(CHECKS.read_text()):
        outs=sorted(x["symbol"][2:] for x in rows if x["opt-out"]==c["close"])
        ins=sorted(x["symbol"][2:] for x in rows if x["opt-in"]==c["close"])
        passed=outs==c["expected_out"] and ins==c["expected_in"] and len(outs)==len(ins)==50
        official.append({"close":c["close"],"verified":len(outs)+len(ins) if passed else 0,"pass":passed,"source":c["source"]})
    assert len(official)==4
    partial_2022=[]
    for d,additions,src in [("2022-06-10",["688180","601607"],"https://www.cs.com.cn/xwzx/hg/202205/t20220527_6272846.html"),("2022-12-09",["603606","688063"],"https://www.cs.com.cn/gppd/gsyj/202211/t20221125_6310359.html")]:
        ins={x["symbol"][2:] for x in rows if x["opt-in"]==d};outs={x["symbol"][2:] for x in rows if x["opt-out"]==d}
        partial_2022.append({"close":d,"pass":len(ins)==len(outs)==50 and set(additions)<=ins,"additions_checked":additions,"source":src})
    assert all(x["pass"] for x in partial_2022)
    # Master metadata, not historical returns; discard dates when code cannot be
    # mapped to an actual listing on that date. No future statuses used.
    db=duckdb.connect(path,read_only=True)
    master=defaultdict(list)
    for code,listed,delisted in db.execute("""SELECT baostock_code,CAST(TRY_CAST(list_date AS DATE) AS VARCHAR),
       CASE WHEN TRY_CAST(delist_date AS DATE)<=DATE '2026-08-07' THEN CAST(TRY_CAST(delist_date AS DATE) AS VARCHAR) ELSE NULL END
       FROM security_master WHERE TRY_CAST(list_date AS DATE)<=DATE '2026-08-07'""").fetchall():
        master[str(code)].append((listed,delisted))
    db.close()
    stats=[];counts=defaultdict(lambda:[0,0]);issues=[];sets=set()
    for d in ds:
        sym=symbols(d);n=len(sym);uniq=len(set(sym));sets.add(tuple(sorted(sym)))
        invalid=[]
        for x in sym:
            c=x[:2].lower()+"."+x[2:]
            matches=[m for m in master[c] if m[0] is not None and m[0]<=d and (m[1] is None or d<=m[1])]
            if len(matches)!=1:invalid.append(c)
        good=n==uniq==500 and not invalid
        stats.append({"date":d,"count":n,"unique":uniq,"invalid_mapping":len(invalid),"pass":good})
        counts[d[:4]][0]+=1;counts[d[:4]][1]+=int(good)
        if invalid:issues.append({"date":d,"invalid":invalid})
    coverage={y:{"expected":v[0],"valid":v[1],"coverage":v[1]/v[0]} for y,v in sorted(counts.items())}
    # Exact 500 composition required throughout. Mapping failures are date-level
    # blocks, never substituted; must be below the frozen per-year tolerance.
    ok=all(x["pass"] for x in official) and len(sets)>=2 and all(x["count"]==x["unique"]==500 for x in stats) and all(v["coverage"]>=.99 for v in coverage.values())
    report={"gate":"PASS_PINNED_ARCHIVE_PROXY" if ok else "BLOCK_MEMBER_ARCHIVE","commit":COMMIT,"blob_sha":gitsha,"sha256":hashlib.sha256(raw).hexdigest(),"intervals":len(rows),"dates":len(ds),"distinct_sets":len(sets),"official":official,"partial_2022":partial_2022,"mapping":coverage,"invalid_mapping_days":len(issues),"scope_end":END,"exact_historical_vintage":False}
    write("membership_day_status.csv",stats,["date","count","unique","invalid_mapping","pass"])
    (OUT/"mapping_issues.json").write_text(json.dumps(issues,indent=2),encoding="utf8")
    (OUT/"membership_report.json").write_text(json.dumps(report,indent=2),encoding="utf8")
    print("FRA04R2_MEMBERSHIP "+json.dumps(report),flush=True)
    if os.getenv("GITHUB_OUTPUT"):
      with open(os.environ["GITHUB_OUTPUT"],"a") as f:f.write("pass="+str(ok).lower()+"\n")

def shares(ds,part):
    f4.OUT=OUT
    f4.shares([d for d in ds if (d<"2024-01-01")== (part=="early")],part)

def merge(ds,root):
    root=Path(root);m=root/"FRA04R2-archive"
    mr=json.loads((m/"membership_report.json").read_text());assert mr["gate"]=="PASS_PINNED_ARCHIVE_PROXY"
    sr=[];vr=[]
    for part in ("early","late"):
        p=root/("FRA04R2-shares-"+part);sr+=f4.readcsv(p/"share_status.csv");vr+=f4.readcsv(p/"fixed_fund_shares.csv")
    assert sorted(x["date"] for x in sr)==ds
    valid={x["date"]:x["sha256"] for x in sr if x["pass"]=="True"}
    assert len(vr)==len(valid)*3 and len({(x["date"],x["code"]) for x in vr})==len(vr)
    assert all(x["date"] in valid and x["source_sha256"]==valid[x["date"]] and x["code"] in sse.FUNDS for x in vr)
    for day,sha in valid.items():
        part="early" if day<"2024-01-01" else "late"
        p=root/("FRA04R2-shares-"+part)/"raw"/(day+".json")
        assert hashlib.sha256(p.read_bytes()).hexdigest()==sha
    years={}
    ms=f4.readcsv(m/"membership_day_status.csv");assert sorted(x["date"] for x in ms)==ds
    known={r["date"] for r in ms if r["pass"]=="True"}
    for y in sorted({d[:4] for d in ds}):
        d0=[d for d in ds if d[:4]==y]
        years[y]={"days":len(d0),"share_valid":sum(d in valid for d in d0),"member_valid":sum(d in known for d in d0),"joint_valid":sum(d in valid and d in known for d in d0)}
        years[y]["share_coverage"]=years[y]["share_valid"]/len(d0)
        years[y]["joint_coverage"]=years[y]["joint_valid"]/len(d0)
    gate=all(x["share_coverage"]>=.99 and x["joint_coverage"]>=.99 for x in years.values())
    report={"gate":"PASS_DATA_PROXY_ONLY" if gate else "BLOCK_DATA_COVERAGE","scope_start":START,"scope_end":END,"days_expected":len(ds),"share_days_valid":len(valid),"member_days_valid":len(known),"joint_days_valid":len(known&set(valid)),"consecutive_valid_share_pairs":sum(a in valid and b in valid for a,b in zip(ds,ds[1:])),"share_rows":len(vr),"years":years,"official_checks":mr["official"],"partial_2022":mr["partial_2022"],"first_release_vintage_verified":False,"actual_pcf_verified":False,"alpha_tested":False}
    write("share_status.csv",sr,["date","pass","http_status","rows","valid_fixed_funds","sha256","reason"])
    write("fixed_fund_shares.csv",vr,["date","code","raw_tot_vol","source_sha256"])
    for f in ("membership_day_status.csv","csi500_intervals_original.csv","membership_report.json","mapping_issues.json"):
        (OUT/f).write_bytes((m/f).read_bytes())
    (OUT/"report.json").write_text(json.dumps(report,indent=2),encoding="utf8")
    hashes={f.name:hashlib.sha256(f.read_bytes()).hexdigest() for f in OUT.iterdir() if f.is_file()}
    (OUT/"sha256.json").write_text(json.dumps(hashes,indent=2),encoding="utf8")
    print("FRA04R2_RESULT "+json.dumps(report),flush=True)

if __name__=="__main__":
    mode=sys.argv[1];path=sys.argv[2];ds=cal(path)
    if mode=="archive":one_archive(path,ds)
    elif mode=="shares":shares(ds,sys.argv[3])
    elif mode=="merge":merge(ds,sys.argv[3])
    else:raise ValueError(mode)
