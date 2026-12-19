"""DATA-CORE V2: inventory, verified restoration, and fail-closed research admission.
No return estimation, signal selection, or holdout access. Research-only proxy data.
"""
from pathlib import Path
from datetime import date
import argparse, hashlib, json, sys

ROOT=Path(__file__).resolve().parents[1]
CAT=ROOT/"data_core/catalog_v2.json"
CUTOFF="2026-09-24"
RAW_SHA="95601e2f1f5b62595a80e735a52da3a64c7446ebe7f8c984e3394b96f90e4778"
ADMITTED={"VERIFIED_PROXY","VERIFIED_CANDIDATE"}
USES={"mechanism_proxy","quote_features","execution_proxy"}
VERIFIED_IDS={"daily.raw","daily.clean_v12","calendar","security.universe","adjustment.proxy","execution.fra01"}

def digest(path):
    with open(path,"rb") as f: return hashlib.file_digest(f,"sha256").hexdigest()
def read(path):return json.loads(Path(path).read_text(encoding="utf-8"))
def write(path,value):
    p=Path(path);p.parent.mkdir(parents=True,exist_ok=True)
    p.write_text(json.dumps(value,ensure_ascii=False,indent=2,allow_nan=False,default=str)+"\n",encoding="utf-8")
def valid_date(x):
    return isinstance(x,str) and date.fromisoformat(x).isoformat()==x
def load_catalog():
    c=read(CAT)
    assert c["schema_version"]=="2.0" and c["development_cutoff"]==CUTOFF and c["source"]["sha256"]==RAW_SHA
    ids=set()
    for a in c["assets"]:
        assert a["id"] not in ids and a["evidence"] and a["limitations"]
        ids.add(a["id"])
        assert set(a["allowed_uses"])<=USES
        assert not a["allowed_uses"] or a["status"] in ADMITTED
        if a["scope"]:
            z=a["scope"];assert valid_date(z["start"]) and valid_date(z["end"]) and z["start"]<=z["end"]<=CUTOFF
        assert len(a["fields"])==len(set(a["fields"]))
    assert {a["id"] for a in c["assets"] if a["allowed_uses"]}==VERIFIED_IDS
    return c
def verify_manifest(root):
    root=Path(root).resolve(); mf=root/"SHA256SUMS.txt"
    manifest={}
    for line in mf.read_text().splitlines():
        if not line.strip():continue
        h,name=line.split("  ",1)
        assert len(h)==64 and all(x in "0123456789abcdef" for x in h)
        assert name==Path(name).name and name not in manifest and name!="SHA256SUMS.txt" and not name.startswith(".")
        f=root/name
        assert f.is_file() and not f.is_symlink(),name
        assert digest(f)==h,("manifest_mismatch",name)
        manifest[name]=h
    required={"DATA_CONTRACT.json","clean_candidate_v12.parquet","quarantine_and_boundaries.parquet","CLEAN_GATE.csv","COVERAGE.csv","audit.py"}
    assert required<=set(manifest)
    assert set(manifest)=={x.name for x in root.iterdir() if x.is_file() and x.name!="SHA256SUMS.txt"}
    return manifest

def audit(raw,clean,out):
    import duckdb
    from fra01_engine_audit import fixtures,source_audit
    raw=Path(raw).resolve();clean=Path(clean).resolve()
    catalog=load_catalog()
    raw_hash=digest(raw);assert raw_hash==RAW_SHA
    mf=verify_manifest(clean);contract=read(clean/"DATA_CONTRACT.json")
    assert contract["version"]=="CLEAN_CANDIDATE_V1.2" and contract["source_sha256"]==RAW_SHA and contract["data_cutoff"]==CUTOFF and contract["technical_gate_passed"] is True
    assert contract["certification"].startswith("NOT_CERTIFIED")
    result=source_audit(str(raw))
    assert result["data_pass"] and result["duplicate_keys"]==0 and result["calendar_mismatch"]==0
    assert result["mainboard_rows"]==5814814 and result["basic_valid_trading_rows"]==5406878 and result["valid_securities"]==3351
    ft=fixtures();assert len(ft)==30 and all(x["pass"] for x in ft)
    db=duckdb.connect(str(raw),read_only=True,config={"threads":4})
    db.execute("SET memory_limit='3GB'")
    parquet=str(clean/"clean_candidate_v12.parquet").replace("'","''")
    db.execute(f"CREATE TEMP VIEW candidate AS SELECT * FROM read_parquet('{parquet}')")
    # Source is the pinned, historically bounded file. Do not read later price/feature observations.
    cols=["n","strict_rows","links","development_rows","first_dev","last_dev","dev_securities","dev_dates","bad_link","bad_invalid","bad_warmup","cutoff_violations"]
    v=db.execute("""SELECT count(*),count(*) FILTER(WHERE strict_ok),count(*) FILTER(WHERE provisional_link),
       count(*) FILTER(WHERE NOT warmup_only), min(trade_date) FILTER(WHERE NOT warmup_only),
       max(trade_date) FILTER(WHERE NOT warmup_only),count(DISTINCT code) FILTER(WHERE NOT warmup_only),
       count(DISTINCT trade_date) FILTER(WHERE NOT warmup_only),
       count(*) FILTER(WHERE NOT provisional_link AND linked_return IS NOT NULL),
       count(*) FILTER(WHERE NOT strict_ok AND research_close IS NOT NULL),
       count(*) FILTER(WHERE warmup_only IS DISTINCT FROM (trade_date<DATE '2011-01-04')),
       count(*) FILTER(WHERE trade_date>DATE '2026-09-24') FROM candidate""").fetchone()
    stats=dict(zip(cols,v))
    assert (stats["n"],stats["strict_rows"],stats["links"],stats["development_rows"])==(10715663,10366434,10333823,10285356)
    assert (stats["dev_securities"],stats["dev_dates"],str(stats["first_dev"]),str(stats["last_dev"]))==(3419,3822,"2011-01-04",CUTOFF)
    assert all(stats[k]==0 for k in ("bad_link","bad_invalid","bad_warmup","cutoff_violations"))
    duplicates=db.execute("SELECT count(*) FROM (SELECT code,trade_date FROM candidate GROUP BY 1,2 HAVING count(*)>1)").fetchone()[0]
    assert duplicates==0;stats["duplicate_keys"]=duplicates
    # Verify static key tables and dated factor keys directly; only whitelisted historical intervals.
    for table,key,dt in [("trade_calendar","calendar_date","calendar_date"),("adj_factors","security_id,ex_date","ex_date")]:
        q=f"SELECT count(*) FROM (SELECT {key} FROM {table} WHERE {dt} BETWEEN DATE '2010-01-04' AND DATE '{CUTOFF}' GROUP BY {key} HAVING count(*)>1)"
        assert db.execute(q).fetchone()[0]==0,table
    assert db.execute("SELECT count(*) FROM (SELECT security_id FROM security_master WHERE list_date<=DATE '2026-09-24' GROUP BY 1 HAVING count(*)>1)").fetchone()[0]==0
    # Discovery only. Counts/keys are not automatic admission or PIT publication certification.
    profiles={}
    for table,dt,key in [("industry","snap_date","security_id"),("index_daily","trade_date","baostock_code"),("etf_daily","trade_date","symbol")]:
        try:
            schema=[x[0] for x in db.execute(f"DESCRIBE {table}").fetchall()]
            predicate=f"{dt} BETWEEN DATE '2010-01-04' AND DATE '{CUTOFF}'"
            q=f"SELECT count(*),count(DISTINCT {key}),count(DISTINCT {dt}),min({dt}),max({dt}) FROM {table} WHERE {predicate}"
            n,ids,dates,first,last=db.execute(q).fetchone()
            dup=db.execute(f"SELECT count(*) FROM (SELECT {key},{dt} FROM {table} WHERE {predicate} GROUP BY 1,2 HAVING count(*)>1)").fetchone()[0]
            profiles[table]={"schema":schema,"rows":n,"distinct_ids":ids,"dates":dates,"first":first,"last":last,"duplicate_keys":dup,"status":"PROFILE_ONLY"}
        except Exception as e:profiles[table]={"status":"PROFILE_UNAVAILABLE","error":str(e)[:400]}
    db.close()
    report={"status":"DATA_CORE_V2_RESTORE_VERIFIED_PROXY_ONLY","data_cutoff":CUTOFF,"catalog_sha256":digest(CAT),
       "raw_sha256":raw_hash,"clean_manifest_sha256":digest(clean/"SHA256SUMS.txt"),"clean_parquet_sha256":mf["clean_candidate_v12.parquet"],
       "engine_sha256":digest(ROOT/"scripts/fra01_engine_audit.py"),"verified_assets":sorted(VERIFIED_IDS),"raw_audit":result,
       "clean_stats":stats,"clean_manifest":mf,"profiles":profiles,"engine_fixtures":ft,
       "account_certified":False,"alpha_tested":False,"sealed_data_read":False}
    write(Path(out)/"DATA_ASSET_REPORT.json",report)
    print("DATA_CORE_V2_RESULT",json.dumps({"status":report["status"],"raw_valid":result["basic_valid_trading_rows"],
       "clean_development_rows":stats["development_rows"],"clean_strict_rows_including_warmup":stats["strict_rows"],
       "profiles":profiles,"verified_assets":report["verified_assets"],"account_certified":False},default=str,ensure_ascii=False),flush=True)
    return report

def decide(catalog,plan,verified):
    by_id={x["id"]:x for x in catalog["assets"]}; issues=[]
    if not isinstance(plan,dict):return ["invalid_plan"]
    purpose=plan.get("purpose");start=plan.get("start");end=plan.get("end")
    if purpose not in USES:issues.append("purpose_not_admitted")
    try: scope_ok=valid_date(start) and valid_date(end) and start<=end<=CUTOFF
    except (ValueError,TypeError):scope_ok=False
    if not scope_ok:issues.append("date_scope_invalid_or_sealed")
    reqs=plan.get("requires")
    if not isinstance(reqs,list) or not reqs: return issues+["no_asset_requirements"]
    seen=set()
    for req in reqs:
        if not isinstance(req,dict) or not isinstance(req.get("asset"),str):
            issues.append("invalid_asset_requirement");continue
        aid=req["asset"];a=by_id.get(aid)
        if aid in seen:issues.append(f"{aid}:duplicate_requirement")
        seen.add(aid)
        if a is None:issues.append(f"{aid}:unknown_asset");continue
        if a["status"] not in ADMITTED or purpose not in a["allowed_uses"]:
            issues.append(f"{aid}:not_admitted:{a['status']}")
        if aid not in verified:issues.append(f"{aid}:runtime_verification_missing")
        scope=a["scope"]
        if not scope_ok or not scope or start<scope["start"] or end>scope["end"]:
            issues.append(f"{aid}:scope_unavailable")
        fields=req.get("fields")
        if not isinstance(fields,list) or not fields or not all(isinstance(f,str) for f in fields):
            issues.append(f"{aid}:missing_required_fields")
        else:
            missing=sorted(set(fields)-set(a["fields"]))
            if missing:issues.append(f"{aid}:missing_fields:{','.join(missing)}")
    return issues

def gate(plan_path,report_path,raw,clean):
    c=load_catalog();p=read(plan_path);r=read(report_path)
    integrity=[]
    if r.get("status")!="DATA_CORE_V2_RESTORE_VERIFIED_PROXY_ONLY" or r.get("data_cutoff")!=CUTOFF or r.get("catalog_sha256")!=digest(CAT):
        integrity.append("verification_report_not_current")
    if r.get("account_certified") is not False or r.get("alpha_tested") is not False:
        integrity.append("invalid_proof_boundary")
    if digest(raw)!=RAW_SHA or r.get("raw_sha256")!=RAW_SHA:integrity.append("raw_input_changed")
    if digest(Path(clean)/"SHA256SUMS.txt")!=r.get("clean_manifest_sha256"):integrity.append("clean_manifest_changed")
    if digest(Path(clean)/"clean_candidate_v12.parquet")!=r.get("clean_parquet_sha256"):integrity.append("clean_input_changed")
    if digest(ROOT/"scripts/fra01_engine_audit.py")!=r.get("engine_sha256"):integrity.append("engine_changed")
    verified=set(r.get("verified_assets",[])) if not integrity else set()
    issues=integrity+decide(c,p,verified)
    value={"gate":"BLOCK" if issues else "PASS_RESEARCH_PROXY_ONLY","issues":issues,"purpose":p.get("purpose"),"plan":str(plan_path),"account_certified":False}
    print("DATA_CORE_PREFLIGHT",json.dumps(value,ensure_ascii=False),flush=True)
    return 2 if issues else 0

def selftest():
    c=load_catalog()
    def plan(asset,fields,purpose="mechanism_proxy",end=CUTOFF,start="2019-01-01"):
        return {"purpose":purpose,"start":start,"end":end,"requires":[{"asset":asset,"fields":fields}]}
    tests=[
       ("daily_proxy_pass",not decide(c,plan("daily.raw",["close","volume"]),VERIFIED_IDS)),
       ("finance_block",bool(decide(c,plan("margin.weekly",["financing_balance"]),VERIFIED_IDS))),
       ("minute_block",bool(decide(c,plan("minute.history",["5m_OHLCVA"]),VERIFIED_IDS))),
       ("account_block",bool(decide(c,plan("daily.raw",["close"],"account_certified"),VERIFIED_IDS))),
       ("unknown_field_block",bool(decide(c,plan("daily.raw",["actual_official_limit"]),VERIFIED_IDS))),
       ("sealed_end_block",bool(decide(c,plan("daily.raw",["close"],end="2026-09-25"),VERIFIED_IDS))),
       ("no_runtime_proof_block",bool(decide(c,plan("daily.raw",["close"]),set()))),
       ("profile_only_block",bool(decide(c,plan("industry.snapshot",["industry"]),VERIFIED_IDS))),
       ("empty_requires_block",bool(decide(c,{"purpose":"mechanism_proxy","start":"2019-01-01","end":CUTOFF,"requires":[]},VERIFIED_IDS))),
       ("empty_fields_block",bool(decide(c,plan("daily.raw",[]),VERIFIED_IDS))),
    ]
    assert all(x[1] for x in tests)
    print("DATA_CORE_SELFTEST",json.dumps({"passed":len(tests),"total":len(tests),"tests":tests}),flush=True)
def main():
    p=argparse.ArgumentParser();sp=p.add_subparsers(dest="cmd",required=True)
    sp.add_parser("selftest")
    a=sp.add_parser("verify");a.add_argument("--raw",required=True);a.add_argument("--clean",required=True);a.add_argument("--out",required=True)
    g=sp.add_parser("preflight");g.add_argument("--plan",required=True);g.add_argument("--report",required=True);g.add_argument("--raw",required=True);g.add_argument("--clean",required=True)
    a=p.parse_args()
    if a.cmd=="selftest":selftest()
    elif a.cmd=="verify":audit(a.raw,a.clean,a.out)
    else:sys.exit(gate(a.plan,a.report,a.raw,a.clean))
if __name__=="__main__":main()
