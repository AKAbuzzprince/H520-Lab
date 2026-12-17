import sys,json,math
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"cxq_seat_02"))
import pilot as b
import numpy as np
import pandas as pd
import duckdb
OUT=Path("cxq_03_output");OUT.mkdir(exist_ok=True)
def dump(name,obj):(OUT/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str))
def settle(i,j,op,cl,pc,fac,good,st,h):
    if not good[i,j] or st[i,j]!=0 or not .902<op[i,j]/pc[i,j]<1.098:return 0.,"NO_FILL"
    buy=op[i,j]*1.0005;qty=b.amount_qty(buy)
    if qty<100:return 0.,"NO_CASH"
    paid=qty*buy+b.commission(qty*buy)
    for e in range(i+h-1,i+h+10):
        if not good[e,j]:continue
        if cl[e,j]/pc[e,j]<=(.952 if st[e,j]==1 else .902):continue
        val=qty*cl[e,j]*(fac[e,j]/fac[i,j])*.9995
        return (val-b.commission(val)-.0005*val-paid)/b.BUDGET,"CLOSED"
    return -paid/b.BUDGET,"UNRESOLVED"
def main():
    b.verify();lhb,target,dates=b.read_lhb()
    con=duckdb.connect()
    df=con.execute("""select code,d,op,hi,lo,cl,pc,vol,amt,tr,ts,st,fac from read_parquet(?) where d between ? and ? order by d,code""",[str(b.MA),b.START,b.END]).df()
    assert not df.duplicated(["code","d"]).any()
    df["date"]=pd.to_datetime(df.d).dt.strftime("%Y-%m-%d")
    D=sorted(df.date.unique());assert D==dates
    codes=sorted(df.code.unique());C=[x.split(".")[-1] for x in codes];assert len(C)==len(set(C))
    di={d:i for i,d in enumerate(D)};ci={c:i for i,c in enumerate(C)}
    ii=df.date.map(di).to_numpy();jj=df.code.map({x:j for j,x in enumerate(codes)}).to_numpy()
    shape=(len(D),len(C))
    def arr(c):
        x=np.full(shape,np.nan);x[ii,jj]=pd.to_numeric(df[c],errors="coerce").to_numpy();return x
    o,h,l,c,p,v,a,tr,ts,st,f=map(arr,["op","hi","lo","cl","pc","vol","amt","tr","ts","st","fac"])
    rows=len(df);del df,ii,jj
    good=(ts==1)&(o>0)&(c>0)&(p>0)&(h>=np.maximum(o,c))&(l<=np.minimum(o,c))&(l>0)&(v>0)&(a>0)&(tr>=0)&(tr<=100)&(f>0)&np.isfinite(st)
    clean=good&(st==0)
    mh=np.zeros(shape,dtype=np.int8);sh=np.zeros(shape,dtype=np.int8)
    for d,k in lhb:
        if k in ci:mh[di[d],ci[k]]=1
    for d,k in target:sh[di[d],ci[k]]=1
    assert sh.sum()==111
    past=b.before(mh,20);elig=b.before(clean,20)==20
    with np.errstate(divide="ignore",invalid="ignore"):
        ret=100*(c/p-1);clv=(c-l)/(h-l)
    core=np.zeros(shape,dtype=bool)
    for i in range(20,len(D)):
        ids=np.flatnonzero(elig[i])
        if not len(ids):continue
        order=np.lexsort((ids,-a[i-1,ids]))
        core[i,ids[order[:math.ceil(len(ids)*.1)]]]=True
    core&=past>=1
    strong=core&clean&(ret>=3)&(h>l)&(clv>=.8)
    repair=strong&(l<=.995*p);direct=strong&(l>=p)
    assert not (repair&direct).any()
    pairs=[]
    for i in range(20,len(D)):
        aa=np.flatnonzero(repair[i]);bb=np.flatnonzero(direct[i]);used=set()
        for j in aa:
            j2=np.array([x for x in bb if x not in used],dtype=int)
            if not len(j2):continue
            r=np.abs(ret[i,j]-ret[i,j2]);pr=np.abs(ret[i-1,j]-ret[i-1,j2])
            amt=np.abs(np.log(a[i-1,j]/a[i-1,j2]));hist=np.abs(past[i,j]-past[i,j2])
            allowed=(r<=1.5)&(pr<=3)&(amt<=math.log(2))&(hist<=3)
            candidates=j2[allowed]
            if not len(candidates):continue
            distance=(r/1.5+pr/3+amt/math.log(2)+hist/3)[allowed]
            k=candidates[np.lexsort((candidates,distance))[0]];used.add(k)
            x=dict(date=D[i],repair_code=C[j],direct_code=C[k],repair_label=int(sh[i,j]),direct_label=int(sh[i,k]),
                   repair_ret=ret[i,j],direct_ret=ret[i,k],repair_low=100*(l[i,j]/p[i,j]-1),direct_low=100*(l[i,k]/p[i,k]-1),
                   repair_prior_amt=a[i-1,j],direct_prior_amt=a[i-1,k],repair_lhb20=int(past[i,j]),direct_lhb20=int(past[i,k]))
            if i+15<len(D) and c[i,j]<=45 and c[i,k]<=45:
                for n in (2,5):
                    x[f"r{n}"],x[f"rs{n}"]=settle(i+1,j,o,c,p,f,good,st,n)
                    x[f"d{n}"],x[f"ds{n}"]=settle(i+1,k,o,c,p,f,good,st,n)
            pairs.append(x)
    q=pd.DataFrame(pairs);assert len(q)>0
    q.to_csv(OUT/"pairs.csv",index=False)
    split=di[next(d for d in D if d>=b.SPLIT)]
    counts={}
    for n,s in [("train",slice(0,split)),("test",slice(split,None))]:
        counts[n]={k:{"events":int(z[s].sum()),"target_labels":int((z[s]&sh[s].astype(bool)).sum())} for k,z in [("core",core),("strong",strong),("repair",repair),("direct",direct)]}
    print("RISKSET",json.dumps(counts),flush=True)
    summary={}
    for name,z in [("train",q[q.date<b.SPLIT]),("test",q[q.date>=b.SPLIT])]:
        z=z.copy();z["delta_label"]=z.repair_label-z.direct_label
        by=z.groupby("date").delta_label.mean()
        labels=int(z.repair_label.sum()+z.direct_label.sum());label_days=int(z.groupby("date")[["repair_label","direct_label"]].sum().sum(axis=1).gt(0).sum())
        bc=dict(pairs=len(z),days=len(by),repair_labels=int(z.repair_label.sum()),direct_labels=int(z.direct_label.sum()),label_days=label_days,rate_diff=float(by.mean()),ci=b.boot(by),enough=bool(labels>=20 and label_days>=15))
        bc["candidate"]=bool(bc["enough"] and bc["ci"][0]>0)
        out={"behavior":bc,"returns":{}}
        for n in (2,5):
            rr=f"r{n}";dd=f"d{n}";g=z.dropna(subset=[rr,dd]).copy()
            g["delta"]=g[rr]-g[dd];d=g.groupby("date")[[rr,dd,"delta"]].mean()
            un=int((g[f"rs{n}"]=="UNRESOLVED").sum()+(g[f"ds{n}"]=="UNRESOLVED").sum())
            sub={"2025H2":float(d.loc[(d.index>="2025-07-01")&(d.index<"2026-01-01"),"delta"].mean()),"2026YTD":float(d.loc[d.index>="2026-01-01","delta"].mean())}
            rv={"pairs":len(g),"days":len(d),"repair":float(d[rr].mean()),"direct":float(d[dd].mean()),"delta":float(d.delta.mean()),"repair_ci":b.boot(d[rr],20),"delta_ci":b.boot(d.delta,20),"subperiod_delta":sub,"unresolved":un,"repair_status":g[f"rs{n}"].value_counts().to_dict(),"direct_status":g[f"ds{n}"].value_counts().to_dict()}
            rv["candidate"]=bool(len(g)>=100 and len(d)>=30 and rv["repair_ci"][0]>0 and rv["delta_ci"][0]>0 and all(v>0 for v in sub.values()) and un==0)
            out["returns"][str(n)]=rv
        summary[name]=out
    bt=summary["test"]["behavior"];rt=summary["test"]["returns"]["2"]
    result={"status":"RESEARCH_COMPLETE","market_rows":rows,"riskset":counts,"results":summary,"behavior_gate":"CANDIDATE" if bt["candidate"] else ("INCONCLUSIVE" if not bt["enough"] else "NOT_SUPPORTED"),"return_gate":"CANDIDATE" if rt["candidate"] else "NOT_QUALIFIED","next_phase":"FORWARD_CANDIDATE_ONLY" if bt["candidate"] and rt["candidate"] else "NO_FORWARD_QUALIFICATION"}
    dump("summary.json",result);print("FINAL",json.dumps(result,ensure_ascii=False,default=str),flush=True)
if __name__=="__main__":
    try:main()
    except Exception as ex:
        dump("error.json",{"status":"GATE_FAILED","error":str(ex)});raise
    finally:
        (OUT/"SHA256SUMS.txt").write_text("\n".join(b.sha(p)+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
