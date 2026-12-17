import json,math
from pathlib import Path
import numpy as np
import pandas as pd
import hashlib
OUT=Path("cxq_06_output");OUT.mkdir(exist_ok=True)
SRC=Path("CXQ05");SPLIT="2025-07-01"
def sha(p):
    with p.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()
def dump(n,r):(OUT/n).write_text(json.dumps(r,ensure_ascii=False,indent=2,default=str))
def boot(x,block=20):
    a=np.asarray(x,float);n=len(a)
    if not n:return [None,None]
    rng=np.random.default_rng(20261217)
    starts=rng.integers(0,n,size=(4000,math.ceil(n/block)))
    ids=(starts[:,:,None]+np.arange(block))%n
    return np.quantile(a[ids.reshape(4000,-1)[:,:n]].mean(axis=1),[.025,.975]).tolist()
def attribution(x):
    n=len(x)
    if not n:return {"days":0}
    month=x.groupby(x.index.str[:7]).agg(["sum","count"])
    loo=[(x.sum()-v["sum"])/(n-v["count"]) for _,v in month.iterrows() if n>v["count"]]
    lod=[(x.sum()-v)/(n-1) for v in x] if n>1 else []
    up=x[x>0];share=float(up.nlargest(5).sum()/up.sum()) if len(up) else None
    return dict(days=n,mean=float(x.mean()),ci=boot(x),positive_day_rate=float((x>0).mean()),top5_positive_contribution=share,
                leave_month_range=[float(min(loo)),float(max(loo))] if loo else None,
                leave_day_range=[float(min(lod)),float(max(lod))] if lod else None,
                monthly_means=x.groupby(x.index.str[:7]).mean().to_dict(),
                subperiod={n:float(x[m].mean()) if m.any() else None for n,m in [("2025H2",(x.index>="2025-07-01")&(x.index<"2026-01-01")),("2026YTD",x.index>="2026-01-01")]})
def verify():
    for line in (SRC/"SHA256SUMS.txt").read_text().splitlines():
        if line.strip():
            h,n=line.split(maxsplit=1);assert sha(SRC/n.strip())==h,n
def edges(x,y):
    r=abs(x.signal_ret-y.signal_ret)/1.5
    a=abs(math.log(x.prior_amount/y.prior_amount))/math.log(2)
    p=abs(math.log(x.cl/y.cl))/math.log(2)
    return r+a+p if max(r,a,p)<=1+1e-12 else float("inf")
def main():
    verify()
    q=pd.read_csv(SRC/"candidate_breadth.csv",dtype={"date":str,"code":str});assert len(q)==7891 and not q.duplicated(["date","code"]).any()
    prior=pd.read_csv(SRC/"matched_pairs.csv",dtype={"date":str,"support_code":str,"isolated_code":str})
    z=prior[prior.date>=SPLIT].copy();z["delta"]=z.s5-z.i5;d=z.groupby("date").delta.mean()
    assert len(z)==148 and len(d)==98 and abs(d.mean()-.03460835991004965)<1e-10
    common=z[(z.ss5=="CLOSED")&(z.is5=="CLOSED")]
    orig={"pairs":len(z),"attribution":attribution(d),"common_filled_pairs":len(common),"common_filled":attribution(common.groupby("date").delta.mean())}
    print("ORIGINAL_REPLAY",json.dumps(orig,ensure_ascii=False),flush=True)
    triples=[]
    q=q[q.breadth.notna()].copy()
    q["group"]=np.where(q.breadth.ge(.1),"SUPPORT",np.where(q.breadth.le(-.1),"ISOLATED","NEUTRAL"))
    for day,g in q.groupby("date"):
        groups={k:list(v.sort_values("code").itertuples()) for k,v in g.groupby("group")}
        seenS=set();seenN=set()
        for x in groups.get("ISOLATED",[]):
            ss=[(a,edges(x,a)) for a in groups.get("SUPPORT",[]) if a.code not in seenS]
            nn=[(a,edges(x,a)) for a in groups.get("NEUTRAL",[]) if a.code not in seenN]
            combos=[]
            for a,da in ss:
                if not math.isfinite(da):continue
                for z,dz in nn:
                    if not math.isfinite(dz):continue
                    m=edges(a,z)
                    if math.isfinite(m):combos.append((da+dz+m,a.code,z.code,a,z))
            if not combos:continue
            _,_,_,a,z=min(combos,key=lambda r:r[:3]);seenS.add(a.code);seenN.add(z.code)
            r={"date":day,"s_code":a.code,"n_code":z.code,"i_code":x.code,"s_sector":a.sector,"n_sector":z.sector,"i_sector":x.sector}
            for h in (2,5):
                # itertuples supports valid column names.
                for k,v in [("s",a),("n",z),("i",x)]:
                    r[f"{k}{h}"]=getattr(v,f"OPEN_ALL_{h}")
                    r[f"{k}status{h}"]=getattr(v,f"OPEN_ALL_{h}_status")
            triples.append(r)
    t=pd.DataFrame(triples);assert len(t)>0
    t.to_csv(OUT/"triads.csv",index=False)
    result={}
    for name,z in [("train",t[t.date<SPLIT]),("test",t[t.date>=SPLIT])]:
        z=z.copy();out={"triads":len(z),"days":z.date.nunique(),"horizons":{}}
        for h in (2,5):
            s,n,i=[f"{k}{h}" for k in ("s","n","i")]
            z["positive_end"]=z[s]-z[n];z["negative_end"]=z[n]-z[i];z["total"]=z[s]-z[i]
            assert np.allclose(z.positive_end+z.negative_end,z.total,atol=1e-12)
            day=z.groupby("date")[[s,n,i,"positive_end","negative_end","total"]].mean()
            r={k:attribution(day[k]) for k in day.columns}
            total=day.total.mean()
            r["positive_share_of_gap"]=float(day.positive_end.mean()/total) if abs(total)>1e-12 else None
            r["negative_share_of_gap"]=float(day.negative_end.mean()/total) if abs(total)>1e-12 else None
            g=z[(z[f"sstatus{h}"]=="CLOSED")&(z[f"nstatus{h}"]=="CLOSED")&(z[f"istatus{h}"]=="CLOSED")]
            r["common_filled_triads"]=len(g)
            r["common_filled"]=attribution(g.groupby("date").total.mean())
            r["unresolved"]=sum(int((z[f"{k}status{h}"]=="UNRESOLVED").sum()) for k in ("s","n","i"))
            r["classification"]="INCONCLUSIVE"
            if len(z)>=100 and len(day)>=30 and total>0 and r["total"]["ci"][0]>0 and all(v is not None and v>0 for v in r["total"]["subperiod"].values()):
                p=r["positive_end"]["ci"][0]>0;n=r["negative_end"]["ci"][0]>0
                if p and n:r["classification"]="BOTH_ENDS"
                elif n:r["classification"]="NEGATIVE_END_CANDIDATE"
                elif p:r["classification"]="POSITIVE_END_CANDIDATE"
            out["horizons"][str(h)]=r
        result[name]=out
    dump("summary.json",{"status":"DIAGNOSTIC_COMPLETE","original":orig,"triads":result,"qualification":"RESEARCH_ONLY"})
    print("FINAL",json.dumps({"status":"DIAGNOSTIC_COMPLETE","original":orig,"triads":result,"qualification":"RESEARCH_ONLY"},ensure_ascii=False,default=str),flush=True)
if __name__=="__main__":
    try:main()
    except Exception as e:dump("error.json",{"status":"GATE_FAILED","error":str(e)});raise
    finally:(OUT/"SHA256SUMS.txt").write_text("\n".join(sha(p)+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
