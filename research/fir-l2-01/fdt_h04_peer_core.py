import numpy as np
def feature_names(sectors):
    return ["intercept","own_flow","own_log_gross","market_flow","market_log_gross","peer_log_gross","venue_SZ"]+["adv_q"+str(i) for i in (2,3,4)]+["clock_"+str(i) for i in range(1,16)]+["sector_"+s for s in sorted(sectors)]+["peer_residual","next_own_flow"]
def moments(rows,flows,archived,sectors):
    names=feature_names(sectors);n=len(names)
    Q=np.zeros((n,n),dtype=float);total=0;parts=[]
    market=[r for r in rows if r["role"]=="MARKET" and r["code"] in flows]
    groups=sorted({r["industry"] for r in rows if r["role"]=="PEER"})
    assert len(groups)==4 and len(market)>=12
    m=np.stack([flows[r["code"]] for r in market])
    okm=np.isfinite(m).all(axis=(0,2)) # 237 minutes
    with np.errstate(invalid="ignore",divide="ignore"):
        mf=np.mean(m[:,:,1]/m[:,:,0],axis=0)
        ml=np.mean(np.log1p(m[:,:,0]),axis=0)
    for g in groups:
        members=[r for r in rows if r["role"]=="PEER" and r["industry"]==g and r["code"] in flows]
        assert len(members)>=4
        a=np.stack([flows[r["code"]] for r in members])
        ok=np.isfinite(a).all(axis=(0,2))
        ix=np.array([i for i in range(236) if i!=119 and okm[i] and ok[i] and ok[i+1]],dtype=int)
        old=archived[g]
        assert old["qualified"] and old["qualified_members"]==len(members) and old["common_adjacent_windows"]==len(ix) and len(ix)>=100
        s=a[:,:,1]/a[:,:,0];l=np.log1p(a[:,:,0])
        for k,r in enumerate(members):
            other=[v for v in range(len(members)) if v!=k]
            assert k not in other and len(other)>=3
            p=s[other][:,ix].mean(axis=0)-mf[ix]
            peer_l=l[other][:,ix].mean(axis=0)
            z=np.column_stack([np.ones(len(ix)),s[k,ix],l[k,ix],mf[ix],ml[ix],peer_l,
                np.full(len(ix),float(r["code"].startswith("sz.")))]+
                [np.full(len(ix),float(int(r["quartile"])==i)) for i in (2,3,4)]+
                [(ix//15==i).astype(float) for i in range(1,16)]+
                [np.full(len(ix),float(g==h)) for h in sorted(sectors)]+[p,s[k,ix+1]])
            assert z.shape==(len(ix),n) and np.isfinite(z).all()
            w=1/(len(groups)*len(members)*len(ix))
            Q+=w*(z.T@z);total+=len(ix)
        parts.append({"industry":g,"members":len(members),"windows":len(ix),"target_rows":len(members)*len(ix)})
    assert abs(Q[0,0]-1)<1e-10 and np.isfinite(Q).all()
    return names,Q,total,parts
def fit(Q,cols,target):
    w=Q[0,0];assert w>0
    mx=Q[0,cols]/w;my=Q[0,target]/w
    c=Q[np.ix_(cols,cols)]/w-np.outer(mx,mx)
    v=Q[cols,target]/w-mx*my
    sd=np.sqrt(np.maximum(0,np.diag(c)));use=sd>1e-10
    b=np.zeros(len(cols))
    if use.any():
        r=c[np.ix_(use,use)]/np.outer(sd[use],sd[use])
        r=(r+r.T)/2
        b[use]=(np.linalg.pinv(r,rcond=1e-10,hermitian=True)@(v[use]/sd[use]))/sd[use]
    ret=np.zeros(len(Q));ret[0]=my-b@mx;ret[cols]=b
    return ret
def evaluate(train,test,names):
    p=names.index("peer_residual");y=names.index("next_own_flow");c=list(range(1,p))
    base=fit(train,c,y);full=fit(train,c+[p],y);predp=fit(train,c,p)
    def unit(i):
        v=np.zeros(len(names));v[i]=1;return v
    eb=unit(y)-base;ef=unit(y)-full;ep=unit(p)-predp
    w=test[0,0];loss0=float(eb@test@eb/w);loss1=float(ef@test@ef/w)
    variance=float(ep@test@ep/w);train_var=float(ep@train@ep/train[0,0])
    cross=float(eb@test@ep/w)
    if min(variance,train_var)<=1e-12 or loss0<=1e-12 or loss1<0:raise ValueError("DEGENERATE_SUPPORT")
    partial=cross/variance
    d={"baseline_mse":loss0,"extended_mse":loss1,"mse_gain":loss0-loss1,"relative_mse_gain":(loss0-loss1)/loss0,
       "heldout_partial_coefficient":partial,"trained_peer_coefficient":float(full[p]),"heldout_residual_peer_second_moment":variance}
    if not all(np.isfinite(list(d.values()))):raise ValueError("NONFINITE_RESULT")
    d["qualified"]=bool(partial>0 and d["mse_gain"]>0 and full[p]>0)
    return d
def selftest():
    # Synthetic orthogonal controls, positive peer slope, chronological fixed moments.
    x=np.tile([-1.,-1.,1.,1.],10);p=np.tile([-1.,1.,-1.,1.],10)
    z=np.column_stack([np.ones(len(x)),x,p,0.2*x+0.3*p+0.1*x*p])
    Q=z.T@z/len(z)
    d=evaluate(Q,Q,["intercept","own_flow","peer_residual","next_own_flow"])
    assert d["qualified"] and abs(d["trained_peer_coefficient"]-.3)<1e-9 and abs(d["heldout_partial_coefficient"]-.3)<1e-9
if __name__=="__main__":selftest();print("PEER_MOMENT_SELFTEST_PASS",flush=True)
