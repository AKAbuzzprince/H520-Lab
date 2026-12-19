"""One frozen exploratory post-signal price endpoint; no executable return."""
import numpy as np
from flow_core_matched import CLOCK
from fdt_h04_peer_core import feature_names,fit
def minute_vwap(ts,p,v,legal):
    out=np.full(len(CLOCK),np.nan)
    for i,lo in enumerate(CLOCK):
        use=legal&(ts>=lo)&(ts<lo+60000)
        if use.any():
            a=float(np.dot(p[use],v[use]));b=float(v[use].sum())
            if a>0 and b>0 and np.isfinite(a+b):out[i]=a/b
    return out
def price_changes(p):
    assert len(p)==237
    current=np.full(237,np.nan);future=np.full(237,np.nan)
    for i in range(1,235):
        if CLOCK[i+2]-CLOCK[i-1]!=180000:continue
        if np.isfinite(p[i-1:i+1]).all() and min(p[i-1:i+1])>0:
            current[i]=1e4*np.log(p[i]/p[i-1])
        if np.isfinite(p[i+1:i+3]).all() and min(p[i+1:i+3])>0:
            future[i]=1e4*np.log(p[i+2]/p[i+1])
    return current,future
def price_moments(rows,flows,prices,sectors):
    groups=sorted({r["industry"] for r in rows if r["role"]=="PEER"})
    market=[r for r in rows if r["role"]=="MARKET" and r["code"] in flows]
    assert len(groups)==4 and len(market)>=12 and set(flows)==set(prices)
    names=feature_names(sectors)[:-2]+["own_current_vwap_bps","market_current_vwap_bps","peer_current_vwap_bps","peer_residual","forward_price_bps"]
    n=len(names);Q=np.zeros((n,n),float);total=0;parts=[]
    mr=np.stack([price_changes(prices[r["code"]])[0] for r in market]);m=np.stack([flows[r["code"]] for r in market])
    with np.errstate(divide="ignore",invalid="ignore"):
        mf=np.mean(m[:,:,1]/m[:,:,0],axis=0);ml=np.mean(np.log1p(m[:,:,0]),axis=0)
    mp=np.mean(mr,axis=0)
    for g in groups:
        members=[r for r in rows if r["role"]=="PEER" and r["industry"]==g and r["code"] in flows]
        assert len(members)>=4
        a=np.stack([flows[r["code"]] for r in members])
        current,future=zip(*[price_changes(prices[r["code"]]) for r in members]);cur=np.stack(current);fut=np.stack(future)
        with np.errstate(divide="ignore",invalid="ignore"):
            s=a[:,:,1]/a[:,:,0];l=np.log1p(a[:,:,0])
        past=np.isfinite(m).all(axis=(0,2))&np.isfinite(mr).all(axis=0)&np.isfinite(a).all(axis=(0,2))&np.isfinite(cur).all(axis=0)
        candidates=np.flatnonzero(past);ix=np.flatnonzero(past&np.isfinite(fut).all(axis=0))
        # Identical eligible rows for nested models. 100 common windows per group is inherited support.
        qualified=len(ix)>=100
        parts.append({"industry":g,"members":len(members),"signal_eligible_windows":len(candidates),"label_complete_windows":len(ix),
                      "target_rows":len(members)*len(ix),"qualified":bool(qualified)})
        if not qualified:continue
        for k,row in enumerate(members):
            oth=[v for v in range(len(members)) if v!=k]
            peer=s[oth][:,ix].mean(axis=0)-mf[ix]
            z=np.column_stack([np.ones(len(ix)),s[k,ix],l[k,ix],mf[ix],ml[ix],l[oth][:,ix].mean(axis=0),
                np.full(len(ix),float(row["code"].startswith("sz.")))]+
                [np.full(len(ix),float(int(row["quartile"])==i)) for i in (2,3,4)]+
                [(ix//15==i).astype(float) for i in range(1,16)]+
                [np.full(len(ix),float(g==h)) for h in sorted(sectors)]+
                [cur[k,ix],mp[ix],cur[oth][:,ix].mean(axis=0),peer,fut[k,ix]])
            assert z.shape==(len(ix),n) and np.isfinite(z).all()
            w=1/(len(groups)*len(members)*len(ix));Q+=w*(z.T@z);total+=len(ix)
    all_supported=len(parts)==4 and all(r["qualified"] for r in parts)
    if all_supported:assert abs(Q[0,0]-1)<1e-10 and np.isfinite(Q).all()
    return names,Q if all_supported else None,total if all_supported else 0,parts
def evaluate_price(train,test,names):
    p=names.index("peer_residual");y=names.index("forward_price_bps");c=list(range(1,p))
    base=fit(train,c,y);full=fit(train,c+[p],y);predp=fit(train,c,p)
    def unit(i):
        x=np.zeros(len(names));x[i]=1;return x
    eb=unit(y)-base;ef=unit(y)-full;ep=unit(p)-predp
    loss0=float(eb@test@eb/test[0,0]);loss1=float(ef@test@ef/test[0,0])
    variance=float(ep@test@ep/test[0,0]);trainvar=float(ep@train@ep/train[0,0])
    if min(variance,trainvar)<=1e-12 or loss0<=1e-12 or loss1<0:raise ValueError("DEGENERATE_SUPPORT")
    held=float((eb@test@ep/test[0,0])/variance)
    d={"baseline_mse_bps2":loss0,"extended_mse_bps2":loss1,"relative_mse_gain":(loss0-loss1)/loss0,
       "heldout_partial_coefficient_bps":held,"trained_peer_coefficient_bps":float(full[p])}
    assert np.isfinite(list(d.values())).all()
    d["qualified"]=bool(held>0 and loss1<loss0 and full[p]>0)
    return d
def selftest():
    p=np.ones(237);p[10]=2;p[11]=3;p[12]=6
    c,f=price_changes(p)
    assert np.isclose(c[10],1e4*np.log(2)) and np.isclose(f[10],1e4*np.log(2))
    p[10]=999
    assert np.isclose(price_changes(p)[1][10],f[10]) # label excludes signal-minute price
    assert np.isnan(c[119]) and np.isnan(f[118]) and np.isnan(f[119]) and np.isnan(c[120])
    v=minute_vwap(np.array([34200000,34259999,34260000]),np.array([1.,3.,9.]),np.array([1.,3.,1.]),np.ones(3,bool))
    assert np.allclose(v[:2],[2.5,9]) and np.isnan(v[2])
    x=np.tile([-1.,-1.,1.,1.],10);s=np.tile([-1.,1.,-1.,1.],10);z=np.column_stack([np.ones(len(x)),x,s,0.2*x+0.3*s+0.1*x*s])
    Q=z.T@z/len(z);d=evaluate_price(Q,Q,["intercept","own","peer_residual","forward_price_bps"])
    assert d["qualified"] and abs(d["heldout_partial_coefficient_bps"]-.3)<1e-9
if __name__=="__main__":selftest();print("PRICE01_SELFTEST_PASS")
