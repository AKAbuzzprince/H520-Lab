import hashlib,json,math
from pathlib import Path
import numpy as np
import pandas as pd
import duckdb
np.seterr(all="ignore")
MA=Path("MA/dev.parquet");OUT=Path("fir_02_output");OUT.mkdir(exist_ok=True)
START="2017-01-01";END="2020-12-31"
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
    df=con.execute("""select d,code,sector,op,hi,lo,cl,pc,vol,amt,tr,ts,st,fac from read_parquet(?) where d between '2016-09-01' and ? order by d,code""",[str(MA),END]).df()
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
    records=[];placebos=[];rng=np.random.default_rng(20261218)
    for i in range(25,len(D)-5):
        date=D[i]
        if date<START:continue
        ids=np.flatnonzero(ok[i]);se=s[i,ids];k=i+5
        if len(ids)<100:continue
        controls=np.column_stack([rank(z[i,ids]) for z in (mom,vol,adv,size,c)])
        X=np.column_stack([np.ones(len(ids)),*[centered(controls[:,j],se) for j in range(controls.shape[1])]])
        # Exact ATTACK score from pinned FIR01; no reparameterization.
        u=rank(attack[i,ids]);aj=residual(centered(u,se),X);rr=rank(aj)
        top=rr>=.3;bot=rr<=-.3
        y=x[k,ids]/x[i,ids]-1;ym=np.isfinite(y)
        row={"date":date,"idx":i,"n":len(ids),"label_coverage":float(ym.mean()),"top_cov":float(ym[top].mean()),"bottom_cov":float(ym[bot].mean()),
            "gross_top":float(np.nanmean(y[top])),"gross_bottom":float(np.nanmean(y[bot])),"gross_all":float(np.nanmean(y))}
        row["spread"]=row["gross_top"]-row["gross_bottom"]
        entry=good[i+1,ids]&(st[i+1,ids]==0)&(o[i+1,ids]/p[i+1,ids]>.902)&(o[i+1,ids]/p[i+1,ids]<1.098)
        exitok=good[k,ids]&(c[k,ids]/p[k,ids]>.902)
        both=entry&exitok
        # Same quote proxy as primary, 75bp fixed stress; unknown missing data are not zero.
        for bps in (50,75):
            b=bps/10000;proxy=np.full(len(ids),np.nan);proxy[good[i+1,ids]&~entry]=0.
            proxy[both]=(x[k,ids[both]]/(o[i+1,ids[both]]*f[i+1,ids[both]]))*((1-b)/(1+b))-1
            row[f"net{bps}_top"]=float(np.nanmean(proxy[top]));row[f"net{bps}_all"]=float(np.nanmean(proxy))
            row[f"net{bps}_delta"]=row[f"net{bps}_top"]-row[f"net{bps}_all"]
            row[f"net{bps}_top_cov"]=float(np.isfinite(proxy[top]).mean());row[f"net{bps}_all_cov"]=float(np.isfinite(proxy).mean())
        # Auxiliary within-industry + momentum and liquidity tercile control.
        # All matching strata set at signal date, never conditioned on outcomes.
        bins=np.clip(np.floor((controls[:,[0,2]]+.5)*3).astype(int),0,2)
        groups=se*9+bins[:,0]*3+bins[:,1]
        matched=0;deltas=[];weights=[]
        for g in np.unique(groups[top]):
            u0=top&(groups==g);v0=(~top)&(groups==g)
            if not v0.any():continue
            matched+=int(u0.sum())
            aa=y[u0];bb=y[v0]
            if np.isfinite(aa).any() and np.isfinite(bb).any():
                deltas.append(float(np.nanmean(aa)-np.nanmean(bb)));weights.append(int(u0.sum()))
        row["matched_top_fraction"]=matched/int(top.sum())
        row["matched_gross_delta"]=float(np.average(deltas,weights=weights)) if weights else None
        # 100 fixed placebo permutations of signal-date ranks within industry, preserving group size.
        perm=np.empty((100,len(ids)))
        for sector in np.unique(se):
            z=np.flatnonzero(se==sector);v=np.broadcast_to(rr[z],(100,len(z))).copy()
            perm[:,z]=rng.permuted(v,axis=1)
        pt=perm>=.3;pb=perm<=-.3
        num=np.nan_to_num(y,nan=0.)
        pv=(pt@num)/(pt@ym.astype(float))-(pb@num)/(pb@ym.astype(float))
        assert np.isfinite(pv).all()
        placebos.append(pv)
        records.append(row)
    r=pd.DataFrame(records);assert len(r)>0
    r.to_csv(OUT/"daily.csv",index=False)
    p=np.stack(placebos);pd.DataFrame(p,index=r.date).to_csv(OUT/"placebo_daily.csv")
    z=r.set_index("date")
    keys=["spread","gross_top","gross_all","net50_top","net50_all","net50_delta","net75_top","net75_all","net75_delta","matched_gross_delta"]
    results={a:stat(z[a]) for a in keys}
    coverage={a:float(z[a].mean()) for a in ["label_coverage","top_cov","bottom_cov","net50_top_cov","net50_all_cov","net75_top_cov","net75_all_cov","matched_top_fraction"]}
    sub={a:float(g.spread.mean()) if len(g) else None for a,g in [("2017_18",z[z.index<"2019-01-01"]),("2019_20",z[z.index>="2019-01-01"])]}
    phases={str(n):stat(z[z.idx%5==n].spread) for n in range(5)}
    pm=p.mean(axis=0);obs=results["spread"]["mean"]
    placebo={"n":100,"mean":float(pm.mean()),"p95":float(np.quantile(pm,.95)),"fraction_at_least_observed":float((1+(pm>=obs).sum())/101)}
    ss=results["spread"]
    statistical=bool(len(z)>=300 and min(coverage[a] for a in ("label_coverage","top_cov","bottom_cov"))>=.95 and obs>0 and ss["ci"] is not None and ss["ci"][0]>0 and all(a is not None and a>0 for a in sub.values()) and ss["leave_month"] is not None and ss["leave_month"][0]>0)
    economic=bool(results["net50_top"]["mean"]>0 and results["net50_delta"]["mean"]>0 and min(coverage["net50_top_cov"],coverage["net50_all_cov"])>=.95)
    placebo_pass=bool(obs>placebo["p95"])
    verdict="HISTORICAL_REPLICATION_ONLY" if statistical and economic and placebo_pass else "PRICE_DESCRIPTION_ONLY" if statistical and placebo_pass else "MECHANISM_CLOSED"
    result={"status":"FIR02_COMPLETE","qualification":"RESEARCH_ONLY","verdict":verdict,"primary":"ATTACK_5 gross top-bottom","metrics":results,"coverage":coverage,"subperiod":sub,"phase":phases,"placebo":placebo,"gates":{"statistical":statistical,"economic":economic,"placebo":placebo_pass},"note":"Same frozen FIR01 feature score; 2017-2020 is an earlier historical replication, not independent blind data. Quote proxy omits actual queue and integer-lot fees. No new parameter search. No sealed dates."}
    dump("summary.json",result);print("FINAL",json.dumps(result,ensure_ascii=False),flush=True)
if __name__=="__main__":
    try:main()
    except Exception as e:dump("error.json",{"status":"GATE_FAILED","error":str(e)});raise
    finally:(OUT/"SHA256SUMS.txt").write_text("\n".join(sha(p)+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
