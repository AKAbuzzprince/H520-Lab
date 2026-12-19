import json
import numpy as np
from fdt_h04_peer02_manifest import DATES,OUT,write
from fdt_h04_price01_core import evaluate_price,selftest
def main():
    selftest();support=[];data=[];tests=[]
    for a in DATES:
        s=OUT/("price_support_"+a+".json");m=OUT/("price_moments_"+a+".json")
        if s.exists():support.append(json.loads(s.read_text()))
        if m.exists():data.append(json.loads(m.read_text()))
    passed=len(support)==4 and all(s["replay_complete"] and s["flow_support"] and s["price_support"] for s in support)
    if passed and len(data)==4:
        names=data[0]["features"];Q=[np.array(d["moments"],float) for d in data]
        assert all(d["features"]==names for d in data) and all(m.shape==(len(names),len(names)) and np.isfinite(m).all() and abs(m[0,0]-1)<1e-10 and np.allclose(m,m.T) for m in Q)
        for i in range(1,4):
            r=evaluate_price(np.mean(Q[:i],axis=0),Q[i],names);r.update(train_dates=[d["date"] for d in data[:i]],test_date=data[i]["date"],test_rows=data[i]["rows"])
            tests.append(r);print("PRICE01_HELDOUT",json.dumps(r,allow_nan=False),flush=True)
    qualified=sum(r["qualified"] for r in tests)
    g={"status":"PASS_EXPLORATORY_DELAYED_PRICE_ONLY" if qualified==3 else "NOT_QUALIFIED_DELAYED_PRICE" if len(tests)==3 else "PRICE_SUPPORT_INSUFFICIENT",
       "support_dates":len(support),"price_support_dates":sum(s["price_support"] for s in support),"qualified_groups":sum(g["qualified"] for s in support for g in s.get("parts",[])),
       "target_minute_rows":sum(d["rows"] for d in data),"heldout_tests":len(tests),"qualified_tests":qualified,
       "equal_date_mean_relative_mse_gain":float(np.mean([r["relative_mse_gain"] for r in tests])) if tests else None,
       "independent_price_replication":False,"price_alpha_validated":False,"tradeability_validated":False,"raw_persisted":False}
    write("price_gate.json",g);write("price_heldout_results.json",tests);print("PRICE01_GATE",json.dumps(g,allow_nan=False),flush=True)
if __name__=="__main__":main()
