import hashlib,json,math
from pathlib import Path
import numpy as np
import pandas as pd
import duckdb
np.seterr(all="ignore")
MA=Path("MA/dev.parquet");OUT=Path("fir_01_output");OUT.mkdir(exist_ok=True)
START="2021-01-01";END="2026-09-24";SPLIT="2024-01-01"
def sha(p):
    with p.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()
def dump(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str))
def roll(x,n):return pd.DataFrame(x).rolling(n,min_periods=n).mean().to_numpy()
def lag(x,n=1):
    z=np.full(x.shape,np.nan);z[n:]=x[:-n];return z
def rank(v):return pd.Series(v).rank(method="average",pct=True).to_numpy()-.5
def centered(x,s):
    counts=np.bincount(s); sums=np.bincount(s,weights=x)
    return x-sums[s]/counts[s]
def residual(y,X):
    return y-X@np.linalg.lstsq(X,y,rcond=None)[0]
def stat(v):
    x=v.dropna()
    if not len(x):return {"n":0}
    g=x.groupby(x.index.str[:7]).agg(["sum","count"]);n=len(g)
    ci=None
    if n>=6 and len(x)>=30:
        ids=np.random.default_rng(20261218).integers(0,n,size=(4000,n))
        ci=np.quantile(g["sum"].to_numpy()[ids].sum(axis=1)/g["count"].to_numpy()[ids].sum(axis=1),[.025,.975]).tolist()
    leave=None
    if n>=2:
        z=(x.sum()-g["sum"])/(len(x)-g["count"]);leave=[float(z.min()),float(z.max())]
    return {"n":len(x),"mean":float(x.mean()),"ci":ci,"positive_day_rate":float((x>0).mean()),"leave_month":leave,
        "annual":{k:float(z.mean()) for k,z in x.groupby(x.index.str[:4])}}
def main():
    assert sha(MA)=="46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0"
    con=duckdb.connect()
    df=con.execute("""select d,code,sector,op,hi,lo,cl,pc,vol,amt,tr,ts,st,fac from read_parquet(?) where d between '2020-09-01' and ? order by d,code""",[str(MA),END]).df()
    assert not df.duplicated(["d","code"]).any()
    D=sorted(pd.to_datetime(df.d).dt.strftime("%Y-%m-%d").unique());C=sorted(df.code.unique())
    assert D[-1]==END
    ii=pd.to_datetime(df.d).dt.strftime("%Y-%m-%d").map(dict(zip(D,range(len(D))))).to_numpy();jj=df.code.map(dict(zip(C,range(len(C))))).to_numpy()
    shape=(len(D),len(C));rows=len(df)
    def arr(k):
        a=np.full(shape,np.nan);a[ii,jj]=pd.to_numeric(df[k],errors="coerce").to_numpy();return a
    o,h,l,c,p,v,a,tr,ts,st,f=map(arr,["op","hi","lo","cl","pc","vol","amt","tr","ts","st","fac"])
    sectors=df.sector.where(df.sector.notna()&~df.sector.astype(str).str.strip().isin(["","None","nan","未知","--","未分类","无"]))
    sc,_=pd.factorize(sectors,sort=True);s=np.full(shape,-1,dtype=np.int32);s[ii,jj]=sc
    del df,ii,jj,sc,sectors
    good=(ts==1)&(o>0)&(c>0)&(p>0)&(h>=np.maximum(o,c))&(l<=np.minimum(o,c))&(l>0)&(v>0)&(a>0)&(tr>=0)&(tr<=100)&(f>0)&np.isfinite(st)
    x=np.where(good,c*f,np.nan);px=lag(x);bridge=(np.abs(p*f/px-1)>.005)&good&(lag(ts)==1)
    clean=good&(st==0)&~bridge
    ret=np.where(clean&np.isfinite(px),x/px-1,np.nan)
    market=np.nanmean(ret,axis=1)
    excess=np.full(shape,np.nan);share=np.full(shape,np.nan)
    for i in range(len(D)):
        q=np.flatnonzero(np.isfinite(ret[i])&(s[i]>=0))
        if not len(q):continue
        sec=s[i,q];cnt=np.bincount(sec);sr=np.bincount(sec,weights=ret[i,q]);sa=np.bincount(sec,weights=a[i,q])
        mask=cnt[sec]>=11;q=q[mask];sec=sec[mask]
        excess[i,q]=ret[i,q]-(sr[sec]-ret[i,q])/(cnt[sec]-1)
        share[i,q]=np.log(a[i,q]/(sa[sec]-a[i,q]))
    # 20 session up/down conditional excess, including T; minimum five of each direction.
    up=(market>0)[:,None];dn=(market<0)[:,None]
    valid=np.isfinite(excess)
    uc=roll(np.where(valid,up.astype(float),np.nan),20)*20;dc=roll(np.where(valid,dn.astype(float),np.nan),20)*20
    attack=roll(np.where(valid,np.where(up,excess,0.),np.nan),20)*20/uc
    defend=roll(np.where(valid,np.where(dn,excess,0.),np.nan),20)*20/dc
    attack[uc<5-1e-8]=np.nan;defend[dc<5-1e-8]=np.nan
    flow=roll(share,5)-lag(roll(share,20),5)
    mom=x/lag(x,20)-1;adv=roll(np.where(clean,a,np.nan),20)
    # No verified historical market cap column used: value/turnover is a float-value proxy, not true market cap.
    size=roll(np.where(clean&(tr>0),a/(tr/100),np.nan),20)
    vol=pd.DataFrame(ret).rolling(20,min_periods=20).std().to_numpy()
    # Require unchanged known sector over all 25 observed sessions.
    stable=np.zeros(shape,bool)
    for i in range(24,len(D)):
        stable[i]=(s[i]>=0)&np.all(s[i-24:i+1]==s[i],axis=0)
    ok=stable&clean&np.isfinite(attack)&np.isfinite(defend)&np.isfinite(flow)&np.isfinite(mom)&np.isfinite(adv)&np.isfinite(size)&np.isfinite(vol)&(adv>0)&(size>0)&(c>0)
    print("DATA_GATE",json.dumps({"rows":rows,"codes":len(C),"days":len(D),"eligible_stock_days":int(ok.sum()),"start":D[0],"end":D[-1]}),flush=True)
    del h,l,v,tr,ts,bridge,px,uc,dc,valid,share,excess
    records=[];cover=[];samples=[]
    for i in range(25,len(D)-5):
        date=D[i]
        if date<START:continue
        ids=np.flatnonzero(ok[i]);se=s[i,ids]
        if len(ids)<100:continue
        # Within-sector fixed effects, then control ordinary momentum, volatility, liquidity, float-value proxy and raw price.
        controls=np.column_stack([rank(z[i,ids]) for z in (mom,vol,adv,size,c)])
        X=np.column_stack([np.ones(len(ids)),*[centered(controls[:,j],se) for j in range(controls.shape[1])]])
        u=rank(attack[i,ids]);d=rank(defend[i,ids]);joint=np.minimum(u,d)
        jf=residual(centered(rank(joint),se),X)
        fl=residual(centered(rank(flow[i,ids]),se),X)
        # Both independent rankings; flow incremental to joint and vice versa via joint regression.
        jrank=rank(jf);frank=rank(fl)
        aj=residual(centered(u,se),X);dj=residual(centered(d,se),X)
        Q={"JOINT":jrank,"FLOW":frank,"ATTACK":rank(aj),"DEFEND":rank(dj)}
        for n,vv in Q.items():
            assert len(vv)==len(ids)
        # Outcomes never define ranked groups; missing exits remain unknown, coverage reported.
        for horizon in (5,10,20):
            k=i+horizon
            if k>=len(D) or (date<SPLIT and D[k]>=SPLIT):continue
            y=x[k,ids]/x[i,ids]-1
            ym=np.isfinite(y)
            # Quote-based entry/exit proxy: no assumed fill on near-limit opens; no invented exits.
            entry=good[i+1,ids]&(st[i+1,ids]==0)&(o[i+1,ids]/p[i+1,ids]>.902)&(o[i+1,ids]/p[i+1,ids]<1.098)
            exitok=good[k,ids]&(c[k,ids]/p[k,ids]>.902)
            proxy=np.full(len(ids),np.nan);proxy[good[i+1,ids]&~entry]=0.
            both=entry&exitok
            proxy[both]=(x[k,ids[both]]/(o[i+1,ids[both]]*f[i+1,ids[both]]))*(.995/1.005)-1
            # Fixed group assignments based on signal-date ranks; no re-ranking after fill.
            row={"date":date,"horizon":horizon,"n":len(ids),"label_coverage":float(ym.mean())}
            for key,rr in Q.items():
                top=rr>=.3;bot=rr<=-.3
                for tag,mask in [("top",top),("bottom",bot)]:
                    row[f"{key}_{tag}_n"]=int(mask.sum())
                    row[f"{key}_{tag}_cov"]=float(ym[mask].mean())
                    row[f"{key}_{tag}_gross"]=float(np.nanmean(y[mask]))
                    row[f"{key}_{tag}_proxy_cov"]=float(np.isfinite(proxy[mask]).mean())
                    row[f"{key}_{tag}_proxy"]=float(np.nanmean(proxy[mask]))
                row[key+"_spread"]=row[key+"_top_gross"]-row[key+"_bottom_gross"]
                row[key+"_proxy_spread"]=row[key+"_top_proxy"]-row[key+"_bottom_proxy"]
            if ym.sum()>=100:
                ss=se[ym];yb=centered(y[ym],ss)
                A=np.column_stack([centered(controls[ym,j],ss) for j in range(controls.shape[1])]+[centered(rank(joint)[ym],ss),centered(rank(flow[i,ids])[ym],ss)])
                b=np.linalg.lstsq(A,yb,rcond=None)[0]
                row["joint_coef"]=float(b[-2]);row["flow_coef"]=float(b[-1])
            records.append(row)
        # Signal-day score diagnostics sampled independently of future returns (last qualifying session of each month not used in selection).
        cover.append({"date":date,"eligible":len(ids),"market_return":market[i],"attack_defend_corr":float(np.corrcoef(u,d)[0,1]),"joint_flow_corr":float(np.corrcoef(jrank,frank)[0,1])})
    r=pd.DataFrame(records);r.to_csv(OUT/"daily.csv",index=False);pd.DataFrame(cover).to_csv(OUT/"coverage.csv",index=False)
    summary={}
    cols=["JOINT_spread","FLOW_spread","ATTACK_spread","DEFEND_spread","JOINT_proxy_spread","FLOW_proxy_spread","JOINT_top_proxy","FLOW_top_proxy","joint_coef","flow_coef"]
    for name,z in [("train",r[r.date<SPLIT]),("test",r[r.date>=SPLIT])]:
        summary[name]={}
        for h,g in z.groupby("horizon"):
            g=g.set_index("date");res={k:stat(g[k]) for k in cols}
            res["coverage"]={k:float(g[k].mean()) for k in ["label_coverage","JOINT_top_cov","JOINT_bottom_cov","FLOW_top_cov","FLOW_bottom_cov","JOINT_top_proxy_cov","JOINT_bottom_proxy_cov","FLOW_top_proxy_cov","FLOW_bottom_proxy_cov"]}
            summary[name][str(h)]=res
    result={"status":"FIR01_COMPLETE","qualification":"RESEARCH_ONLY","primary":"JOINT_5 and FLOW_5 incremental daily cross-sectional coefficients","summary":summary,
       "notes":"Fixed 20/5 windows, 2021-23 vs reused development 2024-26; conditional returns and turnover share are proxies, historical float-value proxy not real market cap; quote feasibility and 50bp per side are descriptive not account execution. Missing outcome labels may be informative. No sealed dates."}
    dump("summary.json",result);print("FINAL",json.dumps(result,ensure_ascii=False),flush=True)
if __name__=="__main__":
    try:main()
    except Exception as e:dump("error.json",{"status":"GATE_FAILED","error":str(e)});raise
    finally:(OUT/"SHA256SUMS.txt").write_text("\n".join(sha(p)+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
