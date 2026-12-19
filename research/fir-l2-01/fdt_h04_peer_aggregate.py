import json
import numpy as np
from fdt_h04_syncqa_manifest import DATES,OUT,write
from fdt_h04_peer_core import evaluate,selftest
def main():
    selftest()
    data=[]
    for a in DATES:
        p=OUT/("moments_"+a+".json")
        if not p.exists():break
        r=json.loads(p.read_text());assert r["status"]=="MOMENTS_COMPLETE" and r["anchor"]==a and r["date"]==DATES[a]
        data.append(r)
    results=[];reason=None
    if len(data)==4:
        try:
            names=data[0]["features"];mat=[np.asarray(r["moments"],dtype=float) for r in data]
            assert all(r["features"]==names for r in data)
            assert all(M.shape==(len(names),len(names)) and np.isfinite(M).all() and abs(M[0,0]-1)<1e-10 and np.allclose(M,M.T) for M in mat)
            for i in range(1,4):
                d=evaluate(np.mean(mat[:i],axis=0),mat[i],names)
                d.update(train_dates=[r["date"] for r in data[:i]],test_date=data[i]["date"],test_rows=data[i]["rows"])
                results.append(d);print("PEER_HELDOUT",json.dumps(d),flush=True)
        except Exception as e:reason=type(e).__name__
    n=int(sum(d["qualified"] for d in results))
    status="SUPPORT_INSUFFICIENT" if len(results)!=3 else "PASS_EXPLORATORY_PEER_MECHANISM_ONLY" if n==3 else "NOT_QUALIFIED_INCREMENTAL_ASSOCIATION"
    g={"status":status,"completed_date_blocks":len(data),"target_minute_rows":sum(r["rows"] for r in data),"heldout_tests":len(results),
       "heldout_tests_qualified":n,"equal_date_mean_relative_mse_gain":float(np.mean([r["relative_mse_gain"] for r in results])) if results else None,
       "reason":reason,"independent_replication":False,"price_alpha_validated":False,"raw_persisted":False}
    write("gate.json",g);write("heldout_results.json",results)
    print("FDT_H04_PEER01_GATE",json.dumps(g),flush=True)
if __name__=="__main__":main()
