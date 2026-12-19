import sys,json,hashlib
from pathlib import Path
from contextlib import ExitStack
import numpy as np
import fdt_h04_measure_core as q
from fdt_h04_syncqa_runner import Indexed,notional_check,ACCESS
from fdt_h04_syncqa_manifest import DATES,block,write,OUT
from fdt_h04_peer_core import moments,selftest
PREV=Path("prior_sync")
EXPECTED={"2023-04-03":4465,"2024-08-01":3410,"2025-05-06":4095,"2026-04-01":3820}
def run(a):
    selftest()
    gate=json.loads((PREV/"gate.json").read_text())
    assert gate["status"]=="PASS_SYNCHRONOUS_MEASUREMENT_PILOT_ONLY" and gate["stock_status_counts"]=={"QA_PASS":139,"QA_FAIL":5}
    oldrows=json.loads((PREV/"all_slot_qa.json").read_text())
    assert len(oldrows)==144 and sum(r["status"]=="QA_PASS" for r in oldrows)==139
    old={r["code"]:r for r in oldrows if r["anchor"]==a}
    oldblocks={x["anchor"]:x for x in json.loads((PREV/"blocks.json").read_text())}
    assert oldblocks[a]["qualified"] and len(old)==36
    selected=block(a);sectors=sorted({r["industry"] for d in DATES for r in block(d) if r["role"]=="PEER"})
    q.DAY=DATES[a].replace("-","");flows={};receipts=[];nread=0
    for r in selected:
        assert all(r[k]==old[r["code"]][k] for k in r)
        if old[r["code"]]["status"]!="QA_PASS":assert old[r["code"]]["status"]=="QA_FAIL" and old[r["code"]]["failures"]==["INSUFFICIENT_SIGNED_MINUTES"]
    try:
        sizes=q.fetch_sizes(q.DAY)
        if not all(n in sizes for n in q.specs):raise q.Gate("MISSING_STREAM")
        for j in range(3):
            q.budget={"bytes":0,"requests":0}
            selected_shard=[r for r in selected[12*j:12*(j+1)] if old[r["code"]]["status"]=="QA_PASS"]
            with ExitStack() as stack:
                qs=stack.enter_context(q.Remote("行情.parquet",sizes["行情.parquet"]))
                ts=stack.enter_context(q.Remote("逐笔成交.parquet",sizes["逐笔成交.parquet"]))
                qi=Indexed(qs,q.specs["行情.parquet"]);ti=Indexed(ts,q.specs["逐笔成交.parquet"])
                for r in selected_shard:
                    code=r["code"];ex,num=code.split(".");sym=num+"."+ex.upper()
                    qt=qi.fetch(sym,q.DAY);tt=ti.fetch(sym,q.DAY)
                    x,qa=q.qa(sym,qt,tt)
                    if x is None:raise q.Gate("MEASUREMENT_QA_CHANGED")
                    passed,cov=notional_check(sym,tt)
                    if not passed:raise q.Gate("NOTIONAL_QA_CHANGED")
                    mask="".join("1" if v else "0" for v in np.isfinite(x).all(axis=1))
                    prior=old[code]
                    if mask!=prior["valid_mask"] or any(qa[k]!=prior[k] for k in ("quote_rows","trade_rows","signed_minutes")):
                        raise q.Gate("ARCHIVED_MEASUREMENT_MISMATCH")
                    flows[code]=x;nread+=1
                    del qt,tt
            receipts.append(dict(shard=j,qualified_remeasured=len(selected_shard),budget=dict(q.budget)))
            print("PEER_MEASUREMENT_SHARD",json.dumps({"anchor":a,**receipts[-1]}),flush=True)
        assert len(flows)==sum(r["status"]=="QA_PASS" for r in old.values())
        names,Q,n,parts=moments(selected,flows,{g["industry"]:g for g in oldblocks[a]["group_support"]},sectors)
        if n!=EXPECTED[a]:raise q.Gate("OBSERVATION_COUNT_MISMATCH")
        payload={"status":"MOMENTS_COMPLETE","anchor":a,"date":DATES[a],"stock_days_remeasured":nread,"rows":n,"features":names,"moments":Q.tolist(),
                 "parts":parts,"transport_receipts":receipts,"raw_persisted":False}
        write("moments_"+a+".json",payload)
        print("PEER_MOMENTS_COMPLETE",json.dumps({k:v for k,v in payload.items() if k not in ("moments","features")}),flush=True)
    except Exception as e:
        why=str(e) if isinstance(e,q.Gate) else type(e).__name__
        write("failure_"+a+".json",{"status":"DATA_SUPPORT_FAILURE","reason":why,"stock_days_remeasured":nread,"transport_receipts":receipts})
        print("PEER_DATA_SUPPORT_FAILURE",json.dumps({"anchor":a,"reason":why,"stock_days_remeasured":nread}),flush=True)
        raise SystemExit(1)
if __name__=="__main__":run(sys.argv[1])
