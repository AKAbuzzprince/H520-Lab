import baostock as bs, re, json, hashlib
from collections import Counter
from datetime import date
from pathlib import Path
DATES=["2023-04-03","2024-08-01","2025-05-06","2026-04-01"]
REQ={"updateDate","code","industry","industryClassification"}
CODE=re.compile(r"(?:sh\.(?:60|68)\d{4}|sz\.(?:00|30)\d{4})\Z")
OUT=Path("evidence");OUT.mkdir(exist_ok=True)
def write(name,x):
    (OUT/name).write_text(json.dumps(x,ensure_ascii=False,indent=2),encoding="utf-8")
def audit(d):
    rs=bs.query_stock_industry(date=d)
    if rs.error_code!="0":
        return {"date":d,"status":"QUERY_FAILED","provider_error_code":str(rs.error_code),"qualified":False}
    fields=rs.fields
    if not REQ.issubset(fields):
        return {"date":d,"status":"SCHEMA_MISMATCH","fields":fields,"qualified":False}
    rows=[];n=0
    while rs.error_code=="0" and rs.next():
        n+=1
        if n>12000: return {"date":d,"status":"ROW_BUDGET_LIMIT","qualified":False}
        vals=rs.get_row_data()
        if len(vals)!=len(fields): return {"date":d,"status":"ROW_SCHEMA_FAILURE","qualified":False}
        a=dict(zip(fields,vals))
        if CODE.fullmatch(a["code"]): rows.append(a)
    if rs.error_code!="0": return {"date":d,"status":"QUERY_STREAM_FAILED","provider_error_code":str(rs.error_code),"qualified":False}
    codes=Counter(a["code"] for a in rows);bad=0;future=0;dates=Counter();nonblank=0;cl=Counter()
    for a in rows:
        try:
            t=date.fromisoformat(a["updateDate"]);dates[str(t)]+=1
            if t>date.fromisoformat(d):future+=1
        except (ValueError,TypeError):bad+=1
        if a["industry"].strip() and a["industryClassification"].strip():
            nonblank+=1;cl[a["industryClassification"]]+=1
    mapping=sorted((a["code"],a["industry"],a["industryClassification"]) for a in rows)
    digest=hashlib.sha256(json.dumps(mapping,ensure_ascii=False,separators=(",",":")).encode()).hexdigest()
    g={"unique_ge_4000":len(codes)>=4000,"no_duplicate_codes":len(rows)==len(codes),
       "all_dates_valid_and_not_future":bad==0 and future==0,
       "classified_ge_90pct":bool(rows) and nonblank/len(rows)>=.90}
    return {"date":d,"status":"DATA_RETURNED","fields":fields,"all_returned_rows":n,
            "prefix_rows":len(rows),"unique_codes":len(codes),"invalid_dates":bad,"future_dated_rows":future,
            "update_date_counts":dict(dates),"classification_counts":dict(cl),"classified":nonblank,
            "mapping_sha256":digest,"gates":g,"qualified":all(g.values())}
def run():
    results=[]
    try:
        login=bs.login()
        if login.error_code!="0":
            write("login.json",{"status":"LOGIN_FAILED","provider_error_code":str(login.error_code)})
        else:
            try:
                for d in DATES:
                    a=audit(d);results.append(a);write(d+".json",a)
                    print("BAOSTOCK_SOURCEQA",json.dumps(a,ensure_ascii=False),flush=True)
                    if a["status"]!="DATA_RETURNED":break
            finally:bs.logout()
    except Exception as e:
        write("exception.json",{"status":"CONNECTION_OR_CLIENT_ERROR","type":type(e).__name__})
    qualified=sum(a["qualified"] for a in results)
    hashes={a["mapping_sha256"] for a in results if a["qualified"]}
    versions={tuple(sorted(a["update_date_counts"])) for a in results if a["qualified"]}
    gate={"status":"CANDIDATE_HISTORICAL_SOURCE_ONLY" if qualified==4 and len(versions)>1 and len(hashes)>1 else "SOURCEQA_INCOMPLETE",
          "planned":4,"completed":len(results),"qualified":qualified,"mapping_version_count":len(hashes),"update_date_set_count":len(versions),
          "pit_validated":False,"synchronized_panel_validated":False,"alpha_validated":False,"market_rows_read":0,"raw_persisted":False}
    write("gate.json",gate);print("FDT_H04_BAOSTOCK_SOURCEQA_GATE",json.dumps(gate),flush=True)
if __name__=="__main__":run()
