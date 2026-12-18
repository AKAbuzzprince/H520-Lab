"""FIR-LIQ-01: within-minute market impact, not forward alpha."""
import numpy as np
from collections import defaultdict,Counter
from flow_core_matched import CLOCK

def valid_px(x):
    return np.isfinite(x).all() and (x>=100).all() and (x<=1e8).all() and np.allclose(x/100,np.rint(x/100),atol=1e-8,rtol=0)

def snapshot_index(ts,bound):
    # Do not fall back to an older valid quote; ambiguous duplicate timestamps rejected.
    k=int(np.searchsorted(ts,bound,side='left'))-1
    if k<0 or not (0<bound-ts[k]<=5000):return None
    if k>0 and ts[k-1]==ts[k]:return None
    return k

def endpoint_index(ts,bound):
    # First snapshot strictly after completed minute; no fallback on failure.
    k=int(np.searchsorted(ts,bound,side='right'))
    if k>=len(ts) or not (0<ts[k]-bound<=5000):return None
    if k+1<len(ts) and ts[k+1]==ts[k]:return None
    return k

def best_mid(ap,bp):
    if not valid_px(np.array([ap,bp])) or ap<=bp:return None
    return (ap+bp)/2

def records(flow,qt,ask,bid,av,bv):
    order=np.argsort(qt,kind='stable')
    ts=qt[order];ask=ask[order];bid=bid[order];av=av[order];bv=bv[order]
    out=[];counts=Counter()
    for i,start in enumerate(CLOCK):
        if start in (34200000,46800000,41340000,53760000):continue
        counts['candidate_minutes']+=1
        if not np.isfinite(flow[i]).all() or flow[i,1]==0:
            counts['missing_or_zero_signed_flow']+=1;continue
        k=snapshot_index(ts,start);j=endpoint_index(ts,start+60000)
        if k is None or j is None or j<=k or ts[j]<start:
            counts['stale_or_ambiguous_quote']+=1;continue
        p0=best_mid(ask[k,0],bid[k,0]);p1=best_mid(ask[j,0],bid[j,0])
        if p0 is None or p1 is None:
            counts['invalid_best_quote']+=1;continue
        sign=1 if flow[i,1]>0 else -1
        # Validate both five-level ladders, reject incomplete/zero/invalid book.
        if not(valid_px(ask[k]) and valid_px(bid[k]) and (np.diff(ask[k])>0).all() and (np.diff(bid[k])<0).all()):
            counts['invalid_depth_prices']+=1;continue
        v=np.r_[av[k],bv[k]]
        if not(np.isfinite(v).all() and (v>0).all() and (v<1e10).all()):
            counts['invalid_depth_volumes']+=1;continue
        depth=float(np.dot(ask[k],av[k]) if sign==1 else np.dot(bid[k],bv[k]))/10000
        spread=int(round((ask[k,0]-bid[k,0])/100))
        if depth<=0 or spread<=0:
            counts['invalid_depth_or_spread']+=1;continue
        y=sign*10000*float(np.log(p1/p0))
        out.append((int(start),int(start//1800000),sign,spread,float(abs(flow[i,1])),depth,y))
        counts['eligible_minutes']+=1
    return out,dict(counts)

def pair_records(rows):
    # Within a stock-day: same 30-minute bucket, sign, exact opening spread.
    # Thin side <= thick side in signed magnitude, within 20%; depth at least 20% thinner.
    # Greedy closest flow matches; no outcome dependence or reuse.
    groups=defaultdict(list)
    for r in rows:groups[r[1:4]].append(r)
    pairs=[]
    for g in groups.values():
        cand=[]
        for x in g:
            for z in g:
                if x[0]==z[0] or x[5]>.8*z[5] or not .8*z[4]<=x[4]<=z[4]:continue
                cand.append((abs(np.log(x[4]/z[4])),x[0],z[0],x,z))
        used=set()
        for _,a,b,x,z in sorted(cand,key=lambda c:c[:3]):
            if a in used or b in used:continue
            used.update([a,b]);pairs.append((x,z))
    return pairs

def stats(pairs):
    return {'n':len(pairs),'sum_delta_bps':sum(x[6]-z[6] for x,z in pairs),'sum_thin_bps':sum(x[6] for x,z in pairs),'sum_thick_bps':sum(z[6] for x,z in pairs),'wins':sum(x[6]>z[6] for x,z in pairs),'sum_flow_ratio':sum(x[4]/z[4] for x,z in pairs),'sum_depth_ratio':sum(x[5]/z[5] for x,z in pairs)}

def measure(flow,qt,ask,bid,av,bv):
    r,c=records(flow,qt,ask,bid,av,bv)
    p=pair_records(r)
    return {'counts':c,'pairs':stats(p),'by_side':{str(s):stats([(x,z) for x,z in p if x[2]==s]) for s in [-1,1]}}

def selftest():
    assert snapshot_index(np.array([1000,2000,3000]),2000)==0
    assert snapshot_index(np.array([1000,2000,2000]),2500) is None
    assert snapshot_index(np.array([1000]),9000) is None
    a=(60000,0,1,1,90.,50.,20.)
    b=(120000,0,1,1,100.,100.,5.)
    c=(180000,0,1,2,91.,100.,-200.)
    p=pair_records([a,b,c]);assert p==[(a,b)] and stats(p)['sum_delta_bps']==15
    # Change outcome only: pairs unchanged.
    assert [(x[0],z[0]) for x,z in pair_records([a[:-1]+(-100.,),b[:-1]+(100.,),c])]==[(a[0],b[0])]
    d=(240000,0,1,1,110.,10.,100.)
    assert len(pair_records([b,d]))==0
    assert best_mid(10100.,10000.)==10050.
    assert best_mid(10000.,10000.) is None
    flow=np.full((len(CLOCK),2),np.nan);flow[1]=[100.,50.]
    qt=np.array([CLOCK[1]-1000,CLOCK[1],CLOCK[2]+1000])
    ask=np.array([[10100,10200,10300,10400,10500],[20100,20200,20300,20400,20500],[10200,10300,10400,10500,10600]],float)
    bid=ask-100;bid[:,1:]=bid[:,0,None]-np.arange(1,5)*100
    v=np.ones_like(ask)*10
    rr,cc=records(flow,qt,ask,bid,v,v)
    assert len(rr)==1 and abs(rr[0][-1]-10000*np.log(10150/10050))<1e-8
if __name__=='__main__':
    selftest();print('FIR_LIQ_CORE_SELFTEST_PASS')
