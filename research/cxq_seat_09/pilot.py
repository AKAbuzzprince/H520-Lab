import json,math,hashlib
from pathlib import Path
import numpy as np
import pandas as pd
import duckdb
SRC=Path("CXQ08");MA=Path("MA/dev.parquet");OUT=Path("cxq_09_output");OUT.mkdir(exist_ok=True)
SPLIT="2025-07-01"
def sha(p):
    with p.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()
def dump(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str))
def stat(x):
    if not len(x):return {"days":0,"mean":None,"ci":[None,None],"months":0,"subperiod":{}}
    m=x.groupby(x.index.str[:7]).agg(["sum","count"]);n=len(m);ci=[None,None];loo=None
    if n>=6 and len(x)>=30:
        ids=np.random.default_rng(20261217).integers(0,n,size=(4000,n))
        ci=np.quantile(m["sum"].to_numpy()[ids].sum(axis=1)/m["count"].to_numpy()[ids].sum(axis=1),[.025,.975]).tolist()
    if n>=2:
        v=(x.sum()-m["sum"])/(len(x)-m["count"]);loo=[float(v.min()),float(v.max())]
    return {"days":len(x),"mean":float(x.mean()),"ci":ci,"months":n,"leave_month":loo,"subperiod":{k:float(x[z].mean()) if z.any() else None for k,z in [("2025H2",(x.index>="2025-07-01")&(x.index<"2026-01-01")),("2026YTD",x.index>="2026-01-01")]}}
def main():
    assert sha(MA)=="46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0"
    for line in (SRC/"SHA256SUMS.txt").read_text().splitlines():
        if line.strip():
            h,n=line.split(maxsplit=1);assert sha(SRC/n.strip())==h,n
    q=pd.read_csv(SRC/"classified.csv",dtype={"date":str,"code":str})
    assert len(q)==7640 and len(q[q.date>=SPLIT])==2789 and not q.duplicated(["date","code"]).any()
    con=duckdb.connect()
    con.register("candidate_keys",q[["date","code"]])
    # Out-of-candidate sector peers; no future rows. Whole market calendar before eligibility filtering.
    stmt="""with cal as (select d,row_number() over(order by d) as idx from (select distinct d from read_parquet(?) where d between '2023-01-01' and '2026-09-24')),
    raw as (select cast(p.d as varchar) as day, cal.idx, split_part(p.code,'.',2) as code, p.sector, p.amt as amt, p.cl as close,
    case when p.cl>p.pc then 1 else 0 end as up
    from read_parquet(?) p join cal on p.d=cal.d
    where ts=1 and st=0 and op>0 and cl>0 and pc>0 and hi>=greatest(op,cl) and lo<=least(op,cl) and lo>0 and vol>0 and amt>0 and tr>=0 and tr<=100 and fac>0),
    m as (select *,sum(up) over(partition by day) mu,count(*) over(partition by day) mn from raw),
    ok as (select * from m where sector is not null and trim(cast(sector as varchar)) not in ('','None','nan','未知','--','未分类','无')),
    a as (select *,sum(amt) over(partition by day,sector) sa,sum(amt*amt) over(partition by day,sector) sq,count(*) over(partition by day,sector) sn,sum(up) over(partition by day,sector) su from ok),
    f as (select *,ln(amt/(sa-amt)) as own_log,
        ((sq-amt*amt)/((sa-amt)*(sa-amt))-1.0/(sn-1))/(1.0-1.0/(sn-1)) as peer_hhi,
        (su-up)*1.0/(sn-1)-(mu-up)*1.0/(mn-1) as breadth_replay
        from a where sn>=11 and mn>1 and sa>amt),
    l as (select *,avg(own_log) over w as own_base,avg(peer_hhi) over w as peer_base,
       count(*) over w as prior_n,min(idx) over w as first_idx, max(idx) over w as last_idx
       from f window w as (partition by code,sector order by idx rows between 20 preceding and 1 preceding))
    select day as date, l.code, l.sector as sector_check,close,amt,sn,breadth_replay,own_log,peer_hhi,own_base,peer_base,prior_n,first_idx,last_idx,idx
    from l join candidate_keys k on l.day=k.date and l.code=k.code"""
    d=con.execute(stmt,[str(MA),str(MA)]).df()
    assert not d.duplicated(["date","code"]).any() and len(d)==len(q),(len(d),len(q))
    q=q.merge(d,on=["date","code"],validate="one_to_one")
    assert (q.sector==q.sector_check).all()
    assert np.allclose(q.breadth,q.breadth_replay,atol=1e-10) and np.allclose(q.cl,q.close)
    assert q.peer_hhi.between(-1e-10,1+1e-10).all()
    q["history_valid"]=q.prior_n.eq(20)&q.first_idx.eq(q.idx-20)&q.last_idx.eq(q.idx-1)&q.own_base.notna()&q.peer_base.notna()
    q["own_delta"]=q.own_log-q.own_base;q["peer_delta"]=q.peer_hhi-q.peer_base
    q["own_up"]=q.own_delta.gt(0);q["peer_up"]=q.peer_delta.gt(0)
    q.to_csv(OUT/"concentration.csv",index=False)
    out={};pairs=[]
    valid=q[q.history_valid].copy()
    # Pair at decision close; exactly match static breadth group and prior core flag.
    # Primary own turnover-share gain vs loss, same direction of peer HHI. Secondary HHI vs decline, same own direction.
    # Same-industry-only sensitivity cannot stand in for primary coverage.
    for contrast,field,control,same_sector in [("OWN","own_up","peer_up",False),("PEER","peer_up","own_up",False),("OWN_SAME_SECTOR","own_up","peer_up",True)]:
        for day,g in valid.groupby("date"):
            aa=g[g[field]].sort_values("code");zz=g[~g[field]].sort_values("code");used=set()
            for x in aa.itertuples():
                y=zz[(~zz.code.isin(used))&(zz[control]==getattr(x,control))&(zz.prior_core==x.prior_core)&(zz.static==x.static)].copy()
                if same_sector:y=y[y.sector==x.sector]
                if y.empty:continue
                r=(y.signal_ret-x.signal_ret).abs();u=np.abs(np.log(y.prior_amount/x.prior_amount));w=np.abs(np.log(y.cl/x.cl));f=(y.breadth-x.breadth).abs()
                keep=(r<=1.5)&(u<=math.log(2))&(w<=math.log(2))&(f<=.05)
                y["distance"]=r/1.5+(u+w)/math.log(2)+f/.05;y=y[keep]
                if y.empty:continue
                y=y.sort_values(["distance","code"]).iloc[0];used.add(y.code)
                row={"date":day,"contrast":contrast,"a_code":x.code,"b_code":y.code,"a_sector":x.sector,"b_sector":y.sector,"a_own":x.own_delta,"b_own":y.own_delta,"a_peer":x.peer_delta,"b_peer":y.peer_delta,"a_breadth":x.breadth,"b_breadth":y.breadth,"a_ret":x.signal_ret,"b_ret":y.signal_ret,"a_label":x.label_next,"b_label":y.label_next}
                for h in (2,5):
                    for k,o in [("a",x),("b",y)]:
                        row[f"{k}{h}"]=getattr(o,f"OPEN_ALL_{h}");row[f"{k}s{h}"]=getattr(o,f"OPEN_ALL_{h}_status")
                pairs.append(row)
    t=pd.DataFrame(pairs);assert len(t)>0;t.to_csv(OUT/"pairs.csv",index=False)
    for name,z in [("train",q[q.date<SPLIT]),("test",q[q.date>=SPLIT])]:
        r={"events":len(z),"valid":int(z.history_valid.sum()),"groups":{},"contrasts":{}}
        for (a,b),g in z[z.history_valid].groupby(["own_up","peer_up"]):
            r["groups"][f"own_{a}_peer_{b}"]={"events":len(g),"days":g.date.nunique(),"labels":int(g.label_next.sum()),"r2":stat(g.groupby("date").OPEN_ALL_2.mean()),"r5":stat(g.groupby("date").OPEN_ALL_5.mean())}
        tz=t[t.date.ge(SPLIT) if name=="test" else t.date.lt(SPLIT)]
        for c in ("OWN","PEER","OWN_SAME_SECTOR"):
            p=tz[tz.contrast==c].copy();cr={"pairs":len(p),"days":p.date.nunique(),"horizons":{}}
            if len(p):
                cr["labels"]=[int(p.a_label.sum()),int(p.b_label.sum())]
                cr["same_sector_pairs"]=int(p.a_sector.eq(p.b_sector).sum())
                for h in (2,5):
                    a=f"a{h}";b=f"b{h}";p["delta"]=p[a]-p[b];assert p[[a,b]].notna().all().all()
                    d=p.groupby("date")[[a,b,"delta"]].mean()
                    both=p[p[f"as{h}"].eq("CLOSED")&p[f"bs{h}"].eq("CLOSED")]
                    un=int(p[f"as{h}"].eq("UNRESOLVED").sum()+p[f"bs{h}"].eq("UNRESOLVED").sum())
                    v={"a":stat(d[a]),"b":stat(d[b]),"delta":stat(d.delta),"common_filled":stat(both.groupby("date").delta.mean()),"common_filled_pairs":len(both),"unresolved":un}
                    dt=v["delta"];ci=dt["ci"];sp=dt["subperiod"]
                    v["gate"]=bool(len(p)>=100 and len(d)>=30 and ci[0] is not None and ci[0]>0 and all(x is not None and x>0 for x in sp.values()) and un==0)
                    cr["horizons"][str(h)]=v
            r["contrasts"][c]=cr
        out[name]=r
    result={"status":"RESEARCH_COMPLETE","primary":"OWN_2","qualification":"RESEARCH_ONLY","windows":out,"note":"Turnover amount is two-sided gross trading, not true net capital flow; reuse of dev history and industry proxy; no causal claim or trade permission."}
    dump("summary.json",result);print("FINAL",json.dumps(result,ensure_ascii=False),flush=True)
if __name__=="__main__":
    try:main()
    except Exception as e:dump("error.json",{"status":"GATE_FAILED","error":str(e)});raise
    finally:(OUT/"SHA256SUMS.txt").write_text("\n".join(sha(p)+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
