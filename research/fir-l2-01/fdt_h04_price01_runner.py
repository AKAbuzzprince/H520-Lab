"""Replay exact frozen price-experiment panel from authenticated source."""
import json,sys
from pathlib import Path
from contextlib import ExitStack
from collections import Counter
import numpy as np
import fdt_h04_measure_core as q
from fdt_h04_syncqa_runner import Indexed,notional_check,STOP,ACCESS
from fdt_h04_peer02_repair import exact_unique,same_pre,identity_selftest
from fdt_h04_peer02_manifest import DATES,OUT,block,write
from fdt_h04_syncqa_aggregate import evaluate as support_evaluate
from fdt_h04_price01_core import minute_vwap,price_moments,selftest
P=Path("qualified")
def read(p):return json.loads(p.read_text())
def run(anchor):
    selftest();identity_selftest()
    assert read(P/"gate.json")["status"]=="PASS_INDEPENDENT_PEER_FLOW_REPLICATION_ONLY"
    selected=block(anchor);sectors=sorted({r["industry"] for a in DATES for r in block(a) if r["role"]=="PEER"})
    prior={r["code"]:r for r in read(P/"all_slot_qa.json") if r["anchor"]==anchor};assert len(prior)==36
    q.DAY=DATES[anchor].replace("-","");assert q.DAY<="20260924"
    repaired=anchor=="2025-08-15";flows={};prices={};rows=[];stop_all=None
    try:
        sizes=q.fetch_sizes(q.DAY)
        for shard in range(3):
            if stop_all in ACCESS:break
            q.budget={"bytes":0,"requests":0};stop=None
            try:
                with ExitStack() as stack:
                    qs=stack.enter_context(q.Remote("行情.parquet",sizes["行情.parquet"]))
                    ts=stack.enter_context(q.Remote("逐笔成交.parquet",sizes["逐笔成交.parquet"]))
                    qi=Indexed(qs,q.specs["行情.parquet"]);ti=Indexed(ts,q.specs["逐笔成交.parquet"])
                    if repaired:ti.cols=ti.p.schema_arrow.names
                    for row in selected[shard*12:(shard+1)*12]:
                        r=dict(row);code=r["code"];ex,num=code.split(".");sym=num+"."+ex.upper();old=prior[code]
                        try:
                            qu=qi.fetch(sym,q.DAY);tr=ti.fetch(sym,q.DAY)
                            if repaired:
                                tr,removed=exact_unique(tr)
                                if removed!=old["removed_exact_rows"]:raise q.Gate("REPAIR_COUNT_DRIFT")
                            x,qa=q.qa(sym,qu,tr)
                            if not same_pre(qa,old):raise q.Gate("PRIOR_QA_SOURCE_DRIFT")
                            r.update(qa);r["prior_qa_replayed"]=True
                            if x is not None:
                                good,cov=notional_check(sym,tr);r["signed_notional_coverage"]=cov
                                if not good:raise q.Gate("SIGNED_COVERAGE_DRIFT")
                                mask=np.isfinite(x).all(axis=1);s="".join("1" if v else "0" for v in mask)
                                if s!=old["valid_mask"]:raise q.Gate("VALID_MASK_DRIFT")
                                r["valid_mask"]=s;r["status"]="QA_PASS"
                                tm,tok=q.tm(tr);p=q.arr(tr,"price");v=q.arr(tr,"volume");tc=q.codes(tr,"trade_code")
                                legal=(tc=="0") if sym.endswith("SZ") else np.isin(tc,["OTHER_OR_NULL","0"])
                                eligible=tok&q.pos(p)&q.pos(v)&(tc!="C")&legal&q.session(tm)
                                vw=minute_vwap(tm,p,v,eligible);r["valid_vwap_minutes"]=int(np.isfinite(vw).sum())
                                flows[code]=x;prices[code]=vw
                            del qu,tr,x
                        except Exception as e:
                            why=str(e) if isinstance(e,q.Gate) else type(e).__name__
                            r.update(status="REPLAY_BLOCKED",reason=why)
                            if why in STOP:stop=why
                        rows.append(r);write("price_"+anchor+"_"+code+".json",r)
                        print("PRICE01_STOCK",json.dumps({k:v for k,v in r.items() if k!="valid_mask"},allow_nan=False),flush=True)
                        if stop:break
            except Exception as e:stop=str(e) if isinstance(e,q.Gate) else type(e).__name__
            write("price_"+anchor+"_shard"+str(shard)+".json",{"stop":stop,"budget":dict(q.budget)})
            if stop in ACCESS:stop_all=stop
    except Exception as e:stop_all=str(e) if isinstance(e,q.Gate) else type(e).__name__
    if stop_all in ACCESS:write("ACCESS_STOP.json",{"reason":stop_all,"anchor":anchor})
    by={r["code"]:r for r in rows};account=[by.get(r["code"],dict(r,status="NOT_ATTEMPTED_OR_INCOMPLETE")) for r in selected]
    support=support_evaluate(account)
    replay_complete=len(rows)==36 and all(r.get("prior_qa_replayed") and r["status"] in ("QA_PASS","QA_FAIL") for r in rows)
    old_support=read(P/("support_"+anchor+".json"))
    assert old_support["all_four_group_support_pass"]
    flow_support=bool(replay_complete and support["market_support_pass"] and support["group_support"]==old_support["group_support"] and support["qualified_stock_days"]==old_support["qualified_stock_days"])
    out={"anchor":anchor,"date":DATES[anchor],"replay_complete":replay_complete,"flow_support":flow_support,"qa_counts":dict(Counter(r["status"] for r in account)),
         "price_support":False,"raw_persisted":False,"price_target":"VWAP(t+2)/VWAP(t+1), bps","stop":stop_all}
    if flow_support:
        names,Q,n,parts=price_moments(selected,flows,prices,sectors)
        out.update(parts=parts,price_support=Q is not None,rows=n)
        if Q is not None:write("price_moments_"+anchor+".json",{"date":DATES[anchor],"features":names,"moments":Q.tolist(),"rows":n,"parts":parts})
    write("price_support_"+anchor+".json",out);print("PRICE01_SUPPORT",json.dumps(out,allow_nan=False),flush=True)
if __name__=="__main__":run(sys.argv[1])
