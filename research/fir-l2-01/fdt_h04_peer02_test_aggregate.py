import json
from collections import Counter
import numpy as np
from fdt_h04_peer02_manifest import DATES,OUT,write,block
from fdt_h04_peer_core import evaluate,selftest
def main():
    selftest();data=[];support=[];slots=[];reason=None
    for a in DATES:
        p=OUT/("support_"+a+".json")
        if p.exists():support.append(json.loads(p.read_text()))
        try:
            planned=block(a)
        except Exception:
            planned=[]
        for r in planned:
            p=OUT/(a+"_"+r["code"]+".json")
            if p.exists():
                x=json.loads(p.read_text());assert all(x[k]==r[k] for k in r)
                slots.append(x)
            else:slots.append(dict(r,status="NOT_ATTEMPTED_OR_INCOMPLETE"))
        p=OUT/("moments_"+a+".json")
        if p.exists():
            r=json.loads(p.read_text());assert r["status"]=="MOMENTS_COMPLETE" and r["anchor"]==a and r["date"]==DATES[a]
            data.append(r)
    passed=len(support)==4 and all(r["all_four_group_support_pass"] for r in support)
    results=[]
    if passed and len(data)==4:
        try:
            names=data[0]["features"];mat=[np.asarray(r["moments"],dtype=float) for r in data]
            assert all(r["features"]==names for r in data)
            assert all(M.shape==(len(names),len(names)) and np.isfinite(M).all() and abs(M[0,0]-1)<1e-10 and np.allclose(M,M.T) for M in mat)
            for i in range(1,4):
                d=evaluate(np.mean(mat[:i],axis=0),mat[i],names)
                d.update(train_dates=[r["date"] for r in data[:i]],test_date=data[i]["date"],test_rows=data[i]["rows"])
                results.append(d);print("PEER02_HELDOUT",json.dumps(d),flush=True)
        except Exception as e:reason=type(e).__name__
    n=int(sum(d["qualified"] for d in results))
    status="SUPPORT_INSUFFICIENT" if len(results)!=3 else "PASS_INDEPENDENT_PEER_FLOW_REPLICATION_ONLY" if n==3 else "NOT_QUALIFIED_INDEPENDENT_REPLICATION"
    g={"status":status,"planned_stock_days":144,"stock_status_counts":dict(Counter(x["status"] for x in slots)),
       "completed_support_blocks":len(support),"strict_support_blocks":int(sum(r["all_four_group_support_pass"] for r in support)),
       "qualified_industry_blocks":int(sum(g["qualified"] for r in support for g in r["group_support"])),
       "completed_moment_blocks":len(data),"target_minute_rows":sum(r["rows"] for r in data),"heldout_tests":len(results),
       "heldout_tests_qualified":n,"equal_date_mean_relative_mse_gain":float(np.mean([r["relative_mse_gain"] for r in results])) if results else None,
       "reason":reason,"discovery_rows_used_in_training":0,"independent_replication":status=="PASS_INDEPENDENT_PEER_FLOW_REPLICATION_ONLY",
       "price_alpha_validated":False,"raw_persisted":False}
    write("gate.json",g);write("heldout_results.json",results);write("support_blocks.json",support);write("all_slot_qa.json",slots)
    print("FDT_H04_PEER02_GATE",json.dumps(g),flush=True)
if __name__=="__main__":main()
