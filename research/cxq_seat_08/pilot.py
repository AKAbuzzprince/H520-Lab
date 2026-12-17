import json, math, hashlib
from pathlib import Path
import numpy as np
import pandas as pd
SRC=Path("CXQ07");OUT=Path("cxq_08_output");OUT.mkdir(exist_ok=True)
SPLIT="2025-07-01"
def sha(p):
    with p.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()
def dump(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str))
def stat(x):
    if len(x)==0:return {"days":0,"mean":None,"ci":[None,None],"months":0,"subperiod":{}}
    m=x.groupby(x.index.str[:7]).agg(["sum","count"])
    n=len(m);ci=[None,None];loo=None
    if n>=6 and len(x)>=30:
        rng=np.random.default_rng(20261217)
        ids=rng.integers(0,n,size=(4000,n))
        v=m["sum"].to_numpy()[ids].sum(axis=1)/m["count"].to_numpy()[ids].sum(axis=1)
        ci=np.quantile(v,[.025,.975]).tolist()
    if n>=2:
        v=(x.sum()-m["sum"])/(len(x)-m["count"])
        loo=[float(v.min()),float(v.max())]
    return {"days":len(x),"mean":float(x.mean()),"ci":ci,"months":n,"leave_month":loo,
        "positive_day_rate":float((x>0).mean()),"subperiod":{k:float(x[z].mean()) if z.any() else None for k,z in [("2025H2",(x.index>="2025-07-01")&(x.index<"2026-01-01")),("2026YTD",x.index>="2026-01-01")]}}
def main():
    for line in (SRC/"SHA256SUMS.txt").read_text().splitlines():
        if line.strip():
            h,n=line.split(maxsplit=1);assert sha(SRC/n.strip())==h,n
    q=pd.read_csv(SRC/"states.csv",dtype={"date":str,"prev_date":str,"code":str})
    assert len(q)==7891 and not q.duplicated(["date","code"]).any()
    assert q.date.max()<="2026-09-24"
    assert q.valid.isin([True,False]).all()
    q=q[q.valid].copy();assert len(q)==7640 and len(q[q.date>=SPLIT])==2789
    assert (q.prev_date<q.date).all() and q.breadth.notna().all() and q.prev_breadth.notna().all()
    q["change"]=q.breadth-q.prev_breadth
    q["dynamic"]=np.where(q.change.ge(.1),"EXPAND",np.where(q.change.le(-.1),"CONTRACT","STABLE"))
    q["static"]=np.where(q.breadth.ge(.1),"SUPPORT",np.where(q.breadth.le(-.1),"ISOLATED","NEUTRAL"))
    q.to_csv(OUT/"classified.csv",index=False)
    pairs=[]
    # Primary: expansion vs contraction at equal current breadth, previous leader state, and matched trading covariates.
    # Two secondary decompositions; reuse across contrasts permitted, never within.
    for contrast,a,z in [("DYNAMIC","EXPAND","CONTRACT"),("POSITIVE_END","EXPAND","STABLE"),("NEGATIVE_END","STABLE","CONTRACT")]:
        for day,g in q.groupby("date"):
            aa=g[g.dynamic==a].sort_values("code");zz=g[g.dynamic==z].sort_values("code")
            used=set()
            for x in aa.itertuples():
                y=zz[(~zz.code.isin(used))&(zz.prior_core==x.prior_core)&(zz.static==x.static)].copy()
                if y.empty:continue
                r=(y.signal_ret-x.signal_ret).abs();u=np.abs(np.log(y.prior_amount/x.prior_amount));w=np.abs(np.log(y.cl/x.cl));f=(y.breadth-x.breadth).abs()
                keep=(r<=1.5)&(u<=math.log(2))&(w<=math.log(2))&(f<=.05)
                y["distance"]=r/1.5+(u+w)/math.log(2)+f/.05
                y=y[keep]
                if y.empty:continue
                y=y.sort_values(["distance","code"]).iloc[0];used.add(y.code)
                row={"contrast":contrast,"date":day,"a_code":x.code,"b_code":y.code,"static":x.static,"prior_core":x.prior_core,"a_breadth":x.breadth,"b_breadth":y.breadth,"a_change":x.change,"b_change":y.change,"a_ret":x.signal_ret,"b_ret":y.signal_ret,"amount_ratio":x.prior_amount/y.prior_amount,"price_ratio":x.cl/y.cl,"a_label":x.label_next,"b_label":y.label_next}
                for h in (2,5):
                    for k,o in [("a",x),("b",y)]:
                        row[f"{k}{h}"]=getattr(o,f"OPEN_ALL_{h}")
                        row[f"{k}s{h}"]=getattr(o,f"OPEN_ALL_{h}_status")
                pairs.append(row)
    t=pd.DataFrame(pairs);assert len(t)>0;t.to_csv(OUT/"pairs.csv",index=False)
    assert (t.a_breadth-t.b_breadth).abs().le(.05+1e-12).all()
    assert (t.a_ret-t.b_ret).abs().le(1.5+1e-12).all()
    out={}
    for name,z in [("train",q[q.date<SPLIT]),("test",q[q.date>=SPLIT])]:
        r={"events":len(z),"states":{},"contrasts":{}}
        for (s,d),g in z.groupby(["static","dynamic"]):
            r["states"][s+"/"+d]={"events":len(g),"days":g.date.nunique(),"r2":stat(g.groupby("date").OPEN_ALL_2.mean()),"r5":stat(g.groupby("date").OPEN_ALL_5.mean()),"target":int(g.label_next.sum())}
        zz=t[t.date.ge(SPLIT) if name=="test" else t.date.lt(SPLIT)]
        for c in ("DYNAMIC","POSITIVE_END","NEGATIVE_END"):
            p=zz[zz.contrast==c].copy()
            cr={"pairs":len(p),"days":p.date.nunique(),"horizons":{}}
            if len(p):
                cr["label_next"]=[int(p.a_label.sum()),int(p.b_label.sum())]
                for h in (2,5):
                    a=f"a{h}";b=f"b{h}";p["delta"]=p[a]-p[b]
                    assert p[[a,b]].notna().all().all()
                    d=p.groupby("date")[[a,b,"delta"]].mean()
                    both=p[p[f"as{h}"].eq("CLOSED")&p[f"bs{h}"].eq("CLOSED")]
                    un=int(p[f"as{h}"].eq("UNRESOLVED").sum()+p[f"bs{h}"].eq("UNRESOLVED").sum())
                    v={"a":stat(d[a]),"b":stat(d[b]),"delta":stat(d.delta),"common_filled":stat(both.groupby("date").delta.mean()),"common_filled_pairs":len(both),"unresolved":un,"by_static":{k:{"pairs":len(g),"delta":stat(g.groupby("date").delta.mean())} for k,g in p.groupby("static")}}
                    dt=v["delta"];ci=dt["ci"];sp=dt["subperiod"]
                    v["diagnostic_gate"]=bool(len(p)>=100 and len(d)>=30 and ci[0] is not None and ci[0]>0 and all(x is not None and x>0 for x in sp.values()) and un==0)
                    cr["horizons"][str(h)]=v
                cr["mean_abs_breadth_difference"]=float((p.a_breadth-p.b_breadth).abs().mean())
            r["contrasts"][c]=cr
        out[name]=r
    result={"status":"RESEARCH_COMPLETE","qualification":"RESEARCH_ONLY","primary":"DYNAMIC_2","threshold":.1,"breadth_caliper":.05,"windows":out,"note":"Reused historical sample; paired comparisons are predictive, not causal. Month-cluster bootstrap withheld if fewer than six months or thirty dates."}
    dump("summary.json",result);print("FINAL",json.dumps(result,ensure_ascii=False),flush=True)
if __name__=="__main__":
    try:main()
    except Exception as e:dump("error.json",{"status":"GATE_FAILED","error":str(e)});raise
    finally:(OUT/"SHA256SUMS.txt").write_text("\n".join(sha(p)+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
