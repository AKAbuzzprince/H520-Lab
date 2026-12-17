import sys,json,math
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"cxq_seat_02"))
import pilot as b
import numpy as np
import pandas as pd
import duckdb
OUT=Path("cxq_04_output");OUT.mkdir(exist_ok=True)
def dump(name,obj):(OUT/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str))
MODES={"OPEN_ALL":None,"ANCHOR0":0.,"ANCHOR2":.02}
def settle(i,j,o,c,p,f,good,st,n,cap):
    if not good[i,j]:return 0.,"NO_QUOTE_OR_SUSPENDED"
    if st[i,j]!=0 or not .902<o[i,j]/p[i,j]<1.098:return 0.,"NO_FILL"
    buy=o[i,j]*1.0005
    if cap is not None and not buy<p[i,j]*(1+cap):return 0.,"PRICE_REJECT"
    qty=b.amount_qty(buy)
    if qty<100:return 0.,"NO_CASH"
    paid=qty*buy+b.commission(qty*buy)
    for e in range(i+n-1,i+n+10):
        if not good[e,j]:continue
        if c[e,j]/p[e,j]<=(.952 if st[e,j]==1 else .902):continue
        val=qty*c[e,j]*(f[e,j]/f[i,j])*.9995
        return (val-b.commission(val)-.0005*val-paid)/b.BUDGET,"CLOSED"
    return -paid/b.BUDGET,"UNRESOLVED"
def main():
    b.verify();lhb,target,dates=b.read_lhb()
    df=duckdb.connect().execute("""select code,d,op,hi,lo,cl,pc,vol,amt,tr,ts,st,fac from read_parquet(?) where d between ? and ? order by d,code""",[str(b.MA),b.START,b.END]).df()
    assert not df.duplicated(["code","d"]).any()
    df["date"]=pd.to_datetime(df.d).dt.strftime("%Y-%m-%d")
    D=sorted(df.date.unique());assert D==dates
    codes=sorted(df.code.unique());C=[x.split(".")[-1] for x in codes];assert len(C)==len(set(C))
    di={d:i for i,d in enumerate(D)};ci={c:i for i,c in enumerate(C)}
    ii=df.date.map(di).to_numpy();jj=df.code.map({x:j for j,x in enumerate(codes)}).to_numpy()
    shape=(len(D),len(C))
    def arr(k):
        x=np.full(shape,np.nan);x[ii,jj]=pd.to_numeric(df[k],errors="coerce").to_numpy();return x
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
        if len(ids):
            order=np.lexsort((ids,-a[i-1,ids]));core[i,ids[order[:math.ceil(len(ids)*.1)]]]=True
    core&=past>=1
    strong=core&clean&(ret>=3)&(h>l)&(clv>=.8)&(c<=45.)
    candidates=[];daily=[]
    for i in range(20,len(D)-15):
        ids=np.flatnonzero(strong[i])
        def build(j):
            x=dict(date=D[i],code=C[j],label=int(sh[i,j]),prior_amount=a[i-1,j],signal_ret=ret[i,j],
                   gap=None,confirm_log=None,overnight_log=None,postopen_log=None,total_log=None)
            if good[i+1,j]:
                x["gap"]=o[i+1,j]/p[i+1,j]-1
                x["confirm_log"]=math.log((c[i,j]*f[i,j])/(c[i-1,j]*f[i-1,j]))
                x["overnight_log"]=math.log((o[i+1,j]*f[i+1,j])/(c[i,j]*f[i,j]))
                if good[i+2,j]:
                    x["postopen_log"]=math.log((c[i+2,j]*f[i+2,j])/(o[i+1,j]*f[i+1,j]))
                    x["total_log"]=x["overnight_log"]+x["postopen_log"]
                    assert abs(x["total_log"]-math.log(c[i+2,j]*f[i+2,j]/(c[i,j]*f[i,j])))<1e-10
            for mode,cap in MODES.items():
                for n in (2,5):
                    rr,ss=settle(i+1,j,o,c,p,f,good,st,n,cap);x[f"{mode}_{n}"]=rr;x[f"{mode}_{n}_status"]=ss
            return x
        if len(ids):
            order=np.lexsort((ids,-a[i-1,ids]))
            d=[build(j) for j in ids[order]];candidates.extend(d);daily.append(d[0])
        else:
            x=dict(date=D[i],code="",label=0,gap=None)
            for mode in MODES:
                for n in (2,5):x[f"{mode}_{n}"]=0.;x[f"{mode}_{n}_status"]="NO_SIGNAL"
            daily.append(x)
    q=pd.DataFrame(candidates);dt=pd.DataFrame(daily)
    q.to_csv(OUT/"candidate_decomposition.csv",index=False);dt.to_csv(OUT/"daily_policies.csv",index=False)
    summary={}
    for name,z,d in [("train",q[q.date<b.SPLIT],dt[dt.date<b.SPLIT]),("test",q[q.date>=b.SPLIT],dt[dt.date>=b.SPLIT])]:
        zz=z.dropna(subset=["confirm_log","overnight_log","postopen_log","total_log"])
        same=zz.groupby("date")[["confirm_log","overnight_log","postopen_log","total_log"]].mean()
        dec={"candidates":len(z),"complete":len(zz),"days":len(same),"target_labels":int(z.label.sum()),"log_means":same.mean().to_dict(),"overnight_ci":b.boot(same.overnight_log,20),"postopen_ci":b.boot(same.postopen_log,20)}
        buckets={}
        for k,g in [("LE_NEG2",zz[zz.gap<=-.02]),("NEG2_TO_0",zz[(zz.gap>-.02)&(zz.gap<=0)]),("0_TO_2",zz[(zz.gap>0)&(zz.gap<=.02)]),("GT_2",zz[zz.gap>.02])]:
            zday=g.groupby("date")[["postopen_log","overnight_log","OPEN_ALL_2"]].mean()
            buckets[k]={"events":len(g),"days":len(zday),"means":zday.mean().to_dict(),"postopen_ci":b.boot(zday.postopen_log,20)}
        dec["gap_buckets"]=buckets
        signals=int(d.code.ne("").sum())
        results={}
        for n in (2,5):
            for mode in MODES:
                key=f"{mode}_{n}";x=d[key];status=d[key+"_status"];diff=x-d[f"OPEN_ALL_{n}"]
                sd={}
                for period,mask in [("2025H2",(d.date>="2025-07-01")&(d.date<"2026-01-01")),("2026YTD",d.date>="2026-01-01")]:
                    sd[period]=float(diff[mask].mean()) if mask.any() else None
                results[key]={"mean":float(x.mean()),"ci":b.boot(x,20),"signal_mean":float(x[d.code.ne("")].mean()),"delta":float(diff.mean()),"delta_ci":b.boot(diff,20),"subperiod_delta":sd,"statuses":status.value_counts().to_dict()}
        rr=results["ANCHOR0_2"];finished=rr["statuses"].get("CLOSED",0);unresolved=sum(z["statuses"].get("UNRESOLVED",0) for z in results.values())
        gate=bool(signals>=100 and finished>=40 and rr["ci"][0]>0 and rr["delta_ci"][0]>0 and all(x is not None and x>0 for x in rr["subperiod_delta"].values()) and unresolved==0)
        summary[name]={"decomposition":dec,"daily_days":len(d),"signal_days":signals,"policies":results,"gate":gate}
    result={"status":"RESEARCH_COMPLETE","market_rows":rows,"windows":summary,"next_phase":"FORWARD_CANDIDATE_ONLY" if summary["test"]["gate"] else "NO_FORWARD_QUALIFICATION"}
    dump("summary.json",result);print("FINAL",json.dumps(result,ensure_ascii=False,default=str),flush=True)
if __name__=="__main__":
    try:main()
    except Exception as e:dump("error.json",{"status":"GATE_FAILED","error":str(e)});raise
    finally:(OUT/"SHA256SUMS.txt").write_text("\n".join(b.sha(p)+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
