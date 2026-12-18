"""FIR-TICK-01: infer minute signed notional from unsigned execution stream."""
from collections import Counter
import numpy as np
from flow_core_matched import CLOCK
from persistence_core import imbalance

def reconstruct(ts,price,vol,legal):
    """Columns: gross, inferred signed, unresolved notional.
    No aggressor flags, quote fields, or order IDs."""
    out=np.zeros((len(CLOCK),3))
    for lo,hi,offset in ((34200000,41400000,0),(46800000,53820000,120)):
        g=legal&(ts>=lo)&(ts<hi)
        t,p,v=ts[g],price[g],vol[g]
        if not len(t):continue
        o=np.argsort(t,kind='stable');t=t[o];p=p[o];v=v[o]
        cut=np.r_[0,1+np.flatnonzero(np.diff(t)!=0)]
        tt=t[cut];n=np.add.reduceat(p*v/10000,cut)
        pmin=np.minimum.reduceat(p,cut);pmax=np.maximum.reduceat(p,cut)
        last=None;sign=0
        for time,gross,a,b in zip(tt,n,pmin,pmax):
            i=offset+int((time-lo)//60000)
            out[i,0]+=gross
            if a!=b:
                last=None;sign=0 # same timestamp, unordered different prices
            elif last is None:
                last=a;sign=0
            else:
                if a>last:sign=1
                elif a<last:sign=-1
                # equal price carries last non-zero tick direction within session.
                last=a
            if sign:out[i,1]+=sign*gross
            else:out[i,2]+=gross
    return out

def classify(a,g):
    gross,signed,unknown=a
    if not np.isfinite(a).all() or not np.isclose(gross,g,rtol=1e-9,atol=.01) or gross<=0:return 'ambiguous'
    eps=max(gross,1.)*1e-10
    if signed>unknown+eps:return 'up'
    if signed<-unknown-eps:return 'down'
    return 'ambiguous' if unknown>eps else 'flat'

def measure(flow,ts,price,vol,legal):
    xhat=reconstruct(ts,price,vol,legal);c=Counter()
    for i,t in enumerate(CLOCK):
        c['candidate_minutes']+=1
        x=imbalance(*flow[i])
        if x is None:c['invalid_true_flow']+=1;continue
        if x==0:c['zero_true_flow']+=1;continue
        truth='buy' if x>0 else 'sell';c[truth+'_n']+=1
        pred=classify(xhat[i],flow[i,0])
        c[truth+'_'+pred]+=1;c['pred_'+pred+'_n']+=1;c['pred_'+pred+'_sum_X']+=x
        c['sum_proxy_unresolved_fraction']+=xhat[i,2]/xhat[i,0] if xhat[i,0]>0 else 1
    return dict(c)

def selftest():
    t=np.array([34200001,34200002,34200003,34260001,34260001,34260002,34260003,34260004,46800001,46800002])
    p=np.array([10000.,10100.,10100.,10000.,10200.,10000.,9900.,9900.,11000.,10900.])
    v=np.ones(len(t));z=reconstruct(t,p,v,np.ones(len(t),bool))
    assert np.allclose(z[0],[3.02,2.02,1.])
    # Group at 34260001 has unequal prices, reset. Next group unknown, last two down.
    assert np.allclose(z[1],[5.,-1.98,3.02])
    # Afternoon starts without morning state.
    assert np.allclose(z[120],[2.19,-1.09,1.10])
    assert classify(z[0],3.02)=='up' and classify(z[1],5.)=='ambiguous'
    assert classify(z[120],2.19)=='ambiguous'
    assert classify(np.array([10.,-6.,2.]),10.)=='down'
    assert classify(np.array([10.,-2.,2.]),10.)=='ambiguous'
    assert classify(np.array([10.,6.,0.]),11.)=='ambiguous'
    f=np.full((len(CLOCK),2),np.nan);f[0]=[3.02,2.];f[1]=[5.,-1.]
    c=measure(f,t,p,v,np.ones(len(t),bool))
    assert c['buy_up']==1 and c['sell_ambiguous']==1
if __name__=='__main__':
    selftest();print('FIR_TICK_CORE_SELFTEST_PASS')
