"""FRA-03 bounded, date-locked public source feasibility probe — no outcomes."""
import csv,json,hashlib,time,sys
from decimal import Decimal, InvalidOperation
from pathlib import Path
import requests,duckdb

OUT=Path("fra03_results");OUT.mkdir(exist_ok=True)
RAW=OUT/"raw";RAW.mkdir(exist_ok=True)
CUTOFF="2026-09-24"; YEARS=(2019,2021,2023,2025,2026)
FUNDS={"510050","510300","510500"}
SOURCE="95601e2f1f5b62595a80e735a52da3a64c7446ebe7f8c984e3394b96f90e4778"
URL="https://query.sse.com.cn/commonQuery.do"
PARAMS={"isPagination":"true","pageHelp.pageSize":"10000","pageHelp.pageNo":"1",
       "pageHelp.beginPage":"1","pageHelp.cacheSize":"1","pageHelp.endPage":"1",
       "sqlId":"COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L"}
HEADERS={"Referer":"https://www.sse.com.cn/","User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept":"application/json, text/plain, */*"}

def normalized_date(x):
    z=str(x).strip()
    if len(z)>=10 and z[4]=="-" and z[7]=="-":return z[:10]
    if len(z)==8 and z.isdigit():return z[:4]+"-"+z[4:6]+"-"+z[6:]
    return None

def dates(dbpath):
    assert hashlib.file_digest(open(dbpath,"rb"),"sha256").hexdigest()==SOURCE
    c=duckdb.connect(dbpath,read_only=True)
    out=[]
    for y in YEARS:
        rs=c.execute("""SELECT CAST(calendar_date AS DATE) FROM trade_calendar WHERE calendar_date BETWEEN ? AND ?
            AND TRY_CAST(is_trading_day AS INTEGER)=1 ORDER BY 1 LIMIT 5""",[f"{y}-01-01",f"{y}-01-31"]).fetchall()
        assert len(rs)==5
        out.extend(str(r[0]) for r in rs)
    c.close()
    assert len(set(out))==25 and all("2019-01-01"<=d<=CUTOFF for d in out)
    return out

def probe(session,day):
    report={"date":day,"pass":False,"http_status":None,"rows":0,"valid_fixed_funds":0,"sha256":None,"reason":None}
    values=[]
    try:
        resp=session.get(URL,params={**PARAMS,"STAT_DATE":day},headers=HEADERS,timeout=(8,15))
        report["http_status"]=resp.status_code
        if resp.status_code!=200: report["reason"]="HTTP_"+str(resp.status_code);return report,values
        obj=resp.json();rows=obj.get("result")
        if not isinstance(rows,list) or not rows:report["reason"]="EMPTY_OR_INVALID_RESULT";return report,values
        report["rows"]=len(rows)
        if any(not isinstance(r,dict) or normalized_date(r.get("STAT_DATE"))!=day for r in rows):
            # A server may ignore STAT_DATE and return the latest snapshot.
            # Never print, persist or examine numeric fields of mismatched dates.
            report["reason"]="DATE_MISMATCH_DISCARDED";return report,values
        # Store only the expected-date response; no future rows of any kind.
        raw=resp.content;report["sha256"]=hashlib.sha256(raw).hexdigest()
        (RAW/(day+".json")).write_bytes(raw)
        found={}
        for row in rows:
            code=str(row.get("SEC_CODE","")).strip()
            if code not in FUNDS:continue
            if code in found:report["reason"]="DUPLICATE_FIXED_FUND";return report,[]
            try:v=Decimal(str(row.get("TOT_VOL","")).replace(",",""))
            except InvalidOperation:report["reason"]="INVALID_SHARE_VALUE";return report,[]
            if not v.is_finite() or v<=0:report["reason"]="INVALID_SHARE_VALUE";return report,[]
            found[code]=str(v)
        report["valid_fixed_funds"]=len(found)
        if set(found)!=FUNDS: report["reason"]="MISSING_FIXED_FUND";return report,[]
        report.update({"pass":True,"reason":"DATE_AND_FIXED_FUNDS_VALID"})
        values=[{"date":day,"code":k,"raw_tot_vol":v,"source_sha256":report["sha256"]} for k,v in sorted(found.items())]
        return report,values
    except requests.exceptions.RequestException as ex:
        report["reason"]="REQUEST_"+type(ex).__name__
    except (ValueError,AttributeError,TypeError):
        report["reason"]="INVALID_JSON_OR_SCHEMA"
    return report,[]

def main(path):
    ds=dates(path); reports=[];values=[];consecutive_block=0
    with requests.Session() as s:
        for day in ds:
            if consecutive_block>=3:
                r={"date":day,"pass":False,"http_status":None,"rows":0,"valid_fixed_funds":0,"sha256":None,"reason":"STOP_AFTER_THREE_CONNECTION_OR_ACCESS_FAILURES"}
                v=[]
            else:
                r,v=probe(s,day)
                if r["http_status"] in (401,403,429) or (r["reason"] or "").startswith("REQUEST_"):consecutive_block+=1
                else:consecutive_block=0
                time.sleep(1.0)
            reports.append(r);values.extend(v)
            print("FRA03_DATE "+json.dumps(r),flush=True)
    good=sum(r["pass"] for r in reports)
    by_year={str(y):sum(r["pass"] for r in reports if r["date"][:4]==str(y)) for y in YEARS}
    gate="PASS_SOURCE_PROBE_FULL_WINDOW" if good==25 else ("PASS_SOURCE_PROBE_RECENT_ONLY" if all(by_year[str(y)]==5 for y in (2023,2025,2026)) else "BLOCK_SOURCE")
    report={"gate":gate,"requested_days":25,"valid_days":good,"by_year":by_year,"valid_fixed_fund_rows":len(values),
        "cutoff":CUTOFF,"source":URL,"release_timestamp_verified":False,"historical_revision_vintages_verified":False,"alpha_tested":False,
        "details":reports}
    with (OUT/"fixed_fund_shares.csv").open("w",newline="",encoding="utf8") as f:
        w=csv.DictWriter(f,fieldnames=["date","code","raw_tot_vol","source_sha256"]);w.writeheader();w.writerows(values)
    (OUT/"report.json").write_text(json.dumps(report,indent=2),encoding="utf8")
    print("FRA03_RESULT "+json.dumps({k:v for k,v in report.items() if k!="details"}),flush=True)

if __name__=="__main__":main(sys.argv[1])
