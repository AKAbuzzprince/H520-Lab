import json, shutil, sys
from pathlib import Path
OUT=Path("evidence");OUT.mkdir(exist_ok=True)
DATES=["2023-04-03","2024-08-01","2025-05-06","2026-04-01"]
PREV={"2023-04-03":"60644e67f33fc21b83b3734d9ff6373e111adcc7ec5f2b27af403fb814a857cb",
      "2024-08-01":"bbc8b6ab40f7d18b02dfbdd5d3a2081cbee5a74a9b9d76938fda121cb2dfdce6"}
def write(name,x):
    (OUT/name).write_text(json.dumps(x,ensure_ascii=False,indent=2),encoding="utf-8")
def copy_prior():
    for d,digest in PREV.items():
        p=Path("prior")/(d+".json")
        a=json.loads(p.read_text(encoding="utf-8"))
        assert a["date"]==d and a["qualified"] is True and a["mapping_sha256"]==digest
        assert a["status"]=="DATA_RETURNED" and all(a["gates"].values())
        shutil.copyfile(p,OUT/p.name)
    write("prior_receipt.json",{"run_id":50463815074,"artifact_id":17300440808,"artifact_digest":"sha256:0071bc8bd8b2ffecb1440a409350a18d64d2aaf2ecc6fa29e55614c77a9f4d0f","prior_hashes_verified_by_workflow":True})
def run():
    copy_prior()
    import baostock as bs
    import fdt_h04_baostock_sourceqa as q
    try:
        login=bs.login()
        if login.error_code!="0":
            write("login.json",{"status":"LOGIN_FAILED","provider_error_code":str(login.error_code)})
            return
        try:
            for d in DATES[2:]:
                a=q.audit(d);write(d+".json",a)
                print("BAOSTOCK_SOURCEQA",json.dumps(a,ensure_ascii=False),flush=True)
                if a["status"]!="DATA_RETURNED":break
        finally:bs.logout()
    except Exception as e:
        write("exception.json",{"status":"CONNECTION_OR_CLIENT_ERROR","type":type(e).__name__})
def aggregate():
    results=[]
    for d in DATES:
        p=OUT/(d+".json")
        if p.exists():
            a=json.loads(p.read_text(encoding="utf-8"))
            assert a["date"]==d
            if d in PREV: assert a["mapping_sha256"]==PREV[d] and a["qualified"] is True
            results.append(a)
    qualified=sum(a["qualified"] for a in results)
    hashes={a["mapping_sha256"] for a in results if a["qualified"]}
    versions={tuple(sorted(a["update_date_counts"])) for a in results if a["qualified"]}
    gate={"status":"CANDIDATE_HISTORICAL_SOURCE_ONLY" if qualified==4 and len(versions)>1 and len(hashes)>1 else "SOURCEQA_INCOMPLETE",
          "planned":4,"completed":len(results),"qualified":qualified,"mapping_version_count":len(hashes),"update_date_set_count":len(versions),
          "prior_completed_preserved":sum(x["date"] in PREV for x in results),
          "remaining_completed":sum(x["date"] not in PREV for x in results),
          "pit_validated":False,"synchronized_panel_validated":False,"alpha_validated":False,"market_rows_read":0,"raw_persisted":False}
    write("gate.json",gate)
    print("FDT_H04_BAOSTOCK_SOURCEQA_GATE",json.dumps(gate),flush=True)
if __name__=="__main__":
    if sys.argv[1]=="run":run()
    elif sys.argv[1]=="aggregate":aggregate()
    else:raise SystemExit("invalid mode")
