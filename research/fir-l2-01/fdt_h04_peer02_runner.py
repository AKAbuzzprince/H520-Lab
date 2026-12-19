import sys,json,re
from contextlib import ExitStack
from pathlib import Path
import numpy as np
import fdt_h04_measure_core as q
from fdt_h04_syncqa_runner import Indexed,notional_check,ACCESS,STOP
from fdt_h04_syncqa_aggregate import evaluate as support_evaluate
from fdt_h04_peer_core import moments,selftest
from fdt_h04_peer02_manifest import DATES,block,write,OUT
def run(a):
    selftest();selected=block(a)
    sectors=sorted({r["industry"] for d in DATES for r in block(d) if r["role"]=="PEER"})
    q.DAY=DATES[a].replace("-","");assert re.fullmatch(r"\d{8}",q.DAY) and q.DAY<="20260924"
    flows={};receipts=[];row_receipts={};global_stop=False
    def emit(r):
        row_receipts[r["code"]]=r;write(a+"_"+r["code"]+".json",r)
        print("PEER02_STOCK_QA",json.dumps({k:v for k,v in r.items() if k!="valid_mask"},ensure_ascii=False),flush=True)
    def fund_error(e):return str(e) if isinstance(e,q.Gate) else type(e).__name__
    def stop_if_denied(reason):
        if reason in ACCESS:
            write("ACCESS_STOP.json",{"anchor":a,"reason":reason})
            return True
        return False
    try:
        sizes=q.fetch_sizes(q.DAY)
        if not all(n in sizes for n in q.specs):raise q.Gate("MISSING_STREAM")
        for j in range(3):
            if global_stop:break
            q.budget={"bytes":0,"requests":0}
            selected_shard=selected[12*j:12*(j+1)];done=0;stop=None
            try:
                with ExitStack() as stack:
                    qs=stack.enter_context(q.Remote("行情.parquet",sizes["行情.parquet"]))
                    ts=stack.enter_context(q.Remote("逐笔成交.parquet",sizes["逐笔成交.parquet"]))
                    qi=Indexed(qs,q.specs["行情.parquet"]);ti=Indexed(ts,q.specs["逐笔成交.parquet"])
                    for row in selected_shard:
                        r=dict(row);code=r["code"];ex,num=code.split(".");sym=num+"."+ex.upper()
                        try:
                            qt=qi.fetch(sym,q.DAY);tt=ti.fetch(sym,q.DAY)
                            x,qa=q.qa(sym,qt,tt);r.update(qa)
                            if x is not None:
                                passed,cov=notional_check(sym,tt);r["signed_notional_coverage"]=cov
                                if not passed:
                                    r["status"]="QA_FAIL";r["failures"].append("SIGNED_NOTIONAL_COVERAGE_OR_IMBALANCE")
                                else:
                                    mask=np.isfinite(x).all(axis=1)
                                    assert len(mask)==237 and int(mask.sum())==r["signed_minutes"]
                                    r["valid_mask"]="".join("1" if v else "0" for v in mask);flows[code]=x
                            del qt,tt,x
                        except Exception as e:
                            why=fund_error(e);r.update(status="READ_FAILED",reason=why)
                            if why in STOP:stop=why
                        emit(r);done+=1
                        if stop:break
            except Exception as e:stop=fund_error(e)
            global_stop=stop_if_denied(stop)
            rec={"anchor":a,"shard":j,"planned":12,"completed":done,"stop_reason":stop,"budget":dict(q.budget),"raw_persisted":False}
            receipts.append(rec);write(a+"_s"+str(j)+"_receipt.json",rec)
            print("PEER02_SHARD_DONE",json.dumps(rec),flush=True)
    except Exception as e:
        why=fund_error(e);global_stop=stop_if_denied(why)
        write("read_failure_"+a+".json",{"anchor":a,"reason":why})
    rows=[row_receipts.get(r["code"],dict(r,status="NOT_ATTEMPTED_OR_INCOMPLETE")) for r in selected]
    metrics=support_evaluate(rows)
    strict=bool(metrics["completed"] and metrics["market_support_pass"] and len(metrics["group_support"])==4 and all(g["qualified"] for g in metrics["group_support"]))
    metrics.update(anchor=a,date=DATES[a],all_four_group_support_pass=strict,transport_receipts=receipts,raw_persisted=False)
    write("support_"+a+".json",metrics)
    print("PEER02_BLOCK_SUPPORT",json.dumps(metrics,ensure_ascii=False),flush=True)
    if not strict:return
    assert len(flows)==metrics["qualified_stock_days"]
    names,Q,n,parts=moments(selected,flows,{g["industry"]:g for g in metrics["group_support"]},sectors)
    expected=sum(g["qualified_members"]*g["common_adjacent_windows"] for g in metrics["group_support"])
    assert n==expected and len(parts)==4
    payload={"status":"MOMENTS_COMPLETE","anchor":a,"date":DATES[a],"stock_days_measured":len(flows),"rows":n,"features":names,
             "moments":Q.tolist(),"parts":parts,"raw_persisted":False}
    write("moments_"+a+".json",payload)
    print("PEER02_MOMENTS_COMPLETE",json.dumps({k:v for k,v in payload.items() if k not in ("moments","features")}),flush=True)
if __name__=="__main__":run(sys.argv[1])
