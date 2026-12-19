import json, re, hashlib, sys
from pathlib import Path
from datetime import date
OUT=Path("evidence");OUT.mkdir(exist_ok=True)
MANIFEST=Path(__file__).with_name("fdt_h04_pitqa_cases.json")
CASES=json.loads(MANIFEST.read_text(encoding="utf-8"))
REQ={"code","updateDate","industry","industryClassification"}
def write(name,data):
    (OUT/name).write_text(json.dumps(data,ensure_ascii=False,indent=2),encoding="utf-8")
def norm(v):
    m=re.match(r"^\s*([A-Z])(?:[A-Z])?(\d{2})(?!\d)",str(v))
    return m.group(1)+m.group(2) if m else None
def make_cell(case,side):
    import baostock as bs
    d=case[side];expect=case["old" if side=="before" else "new"]
    out=dict(code=case["code"],side=side,date=d,expected=expect)
    rs=bs.query_stock_industry(code=case["code"],date=d)
    if rs.error_code!="0":return dict(out,status="QUERY_FAILED",provider_error_code=str(rs.error_code),qualified=False)
    if not REQ.issubset(rs.fields):return dict(out,status="SCHEMA_MISMATCH",fields=rs.fields,qualified=False)
    rows=[]
    while rs.error_code=="0" and rs.next():
        values=rs.get_row_data()
        if len(values)!=len(rs.fields) or len(rows)>=4:return dict(out,status="UNEXPECTED_RESULT_SHAPE",qualified=False)
        rows.append(dict(zip(rs.fields,values)))
    if rs.error_code!="0":return dict(out,status="STREAM_FAILED",provider_error_code=str(rs.error_code),qualified=False)
    if len(rows)!=1 or rows[0]["code"]!=case["code"]:
        return dict(out,status="NOT_EXACT_ONE_MATCH",returned_rows=len(rows),qualified=False)
    row=rows[0];actual=norm(row["industry"])
    try:
        t=date.fromisoformat(row["updateDate"])
        valid=t<=date.fromisoformat(d)
        after_pub=side!="after" or "published" not in case or t>=date.fromisoformat(case["published"])
    except (ValueError,TypeError):
        valid=False;after_pub=False
    g={"timestamp_not_future":valid,"known_release_not_earlier":after_pub,
       "cscr_classification":row["industryClassification"]=="证监会行业分类","expected_code_match":actual==expect}
    return dict(out,status="DATA_RETURNED",actual=actual,provider_update_date=row["updateDate"],classification=row["industryClassification"],gates=g,qualified=all(g.values()))
def run():
    assert len(CASES)==5 and len({a["code"] for a in CASES})==5
    assert all(a["before"]<a["after"]<="2026-09-24" for a in CASES)
    assert norm("CA13农副食品加工业")=="C13" and norm("C26化学")=="C26" and norm("I64互联网")=="I64"
    import baostock as bs
    try:
        login=bs.login()
        if login.error_code!="0":
            write("login.json",{"status":"LOGIN_FAILED","provider_error_code":str(login.error_code)});return
        try:
            for i,case in enumerate(CASES):
                for side in ("before","after"):
                    a=make_cell(case,side)
                    write(f"case{i}_{side}.json",a)
                    print("PIT_CELL",json.dumps(a,ensure_ascii=False),flush=True)
                    if a["status"] in {"QUERY_FAILED","SCHEMA_MISMATCH","STREAM_FAILED"}:return
        finally:bs.logout()
    except Exception as e:
        write("exception.json",{"status":"CLIENT_OR_CONNECTION_ERROR","type":type(e).__name__})
def agg():
    results=[]
    for i,case in enumerate(CASES):
        records=[]
        for side in ("before","after"):
            p=OUT/f"case{i}_{side}.json"
            if p.exists():
                cell=json.loads(p.read_text(encoding="utf-8"))
                assert cell["code"]==case["code"] and cell["date"]==case[side] and cell["side"]==side
                records.append(cell)
        results.append({"code":case["code"],"case_qualified":len(records)==2 and all(x["qualified"] for x in records),"records":records})
    n=sum(r["case_qualified"] for r in results);m=sum(len(r["records"]) for r in results)
    q=sum(x["qualified"] for r in results for x in r["records"])
    g={"status":"PASS_INDEPENDENT_CHANGE_SENTINELS_ONLY" if n==5 and q==10 else "PIT_SENTINEL_QA_NOT_QUALIFIED",
       "planned_cases":5,"qualified_cases":n,"planned_cells":10,"completed_cells":m,"qualified_cells":q,
       "manifest_sha256":hashlib.sha256(MANIFEST.read_bytes()).hexdigest(),
       "universal_pit_validated":False,"synchronized_panel_validated":False,"alpha_validated":False,"market_rows_read":0}
    write("gate.json",g);write("results.json",results)
    print("FDT_H04_PITQA_GATE",json.dumps(g),flush=True)
if __name__=="__main__":
    if sys.argv[1]=="run":run()
    elif sys.argv[1]=="aggregate":agg()
    else:raise SystemExit("invalid mode")
