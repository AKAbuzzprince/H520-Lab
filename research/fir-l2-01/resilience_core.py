"""FIR-RES-01: fixed-price visible depth maintenance; no future-price outcomes."""
import numpy as np
from collections import Counter
import liquidity_core as base

def continuous(t):
    return 34200000<=t<41400000 or 46800000<=t<53820000

def measure(qt,ap,bp,av,bv,tt,tp,bs):
    qi=np.argsort(qt,kind='stable');qt=qt[qi];ap=ap[qi];bp=bp[qi];av=av[qi];bv=bv[qi]
    ti=np.argsort(tt,kind='stable');tt=tt[ti];tp=tp[ti];bs=bs[ti]
    dup=np.r_[False,np.diff(qt)==0]|np.r_[np.diff(qt)==0,False] if len(qt) else np.zeros(0,dtype=bool)
    counts=Counter()
    sides={s:Counter() for s in ('B','S')}
    for i in range(len(qt)-1):
        a,b=qt[i],qt[i+1]
        if not continuous(a) or not continuous(b) or (a<41400000)!=(b<41400000):continue
        counts['candidate_intervals']+=1
        if dup[i] or dup[i+1] or not 0<b-a<=5000:
            counts['ambiguous_or_stale']+=1;continue
        if base.best_mid(ap[i],bp[i]) is None or base.best_mid(ap[i+1],bp[i+1]) is None:
            counts['invalid_best_quotes']+=1;continue
        if ap[i]!=ap[i+1] or bp[i]!=bp[i+1]:
            counts['changed_endpoint_prices']+=1;continue
        v=np.array([av[i],av[i+1],bv[i],bv[i+1]])
        if not(np.isfinite(v).all() and (v>0).all() and (v<1e10).all()):
            counts['invalid_depth']+=1;continue
        # Strictly exclude all executions at either snapshot timestamp.
        l=int(np.searchsorted(tt,a,'left'));k=int(np.searchsorted(tt,a,'right'))
        j=int(np.searchsorted(tt,b,'left'));r=int(np.searchsorted(tt,b,'right'))
        if l!=k or j!=r:
            counts['trade_at_boundary']+=1;continue
        if not np.isin(bs[k:j],['B','S']).all():
            counts['unsigned_trade']+=1;continue
        counts['stable_price_intervals']+=1
        for side,price,vol in [('B',ap[i],av),('S',bp[i],bv)]:
            d=sides[side]
            match=(tp[k:j]==price)&(bs[k:j]==side)
            if not match.any():
                d['no_execution_at_best']+=1;continue
            d['executed_intervals']+=1
            d['execution_rows']+=int(match.sum())
            before,after=vol[i],vol[i+1]
            d['maintained_or_increased']+=int(after>=before)
            d['increased']+=int(after>before)
            d['unchanged']+=int(after==before)
            d['decreased']+=int(after<before)
            d['sum_log_depth_ratio']+=float(np.log(after/before))
    return {'counts':dict(counts),'by_side':{s:dict(d) for s,d in sides.items()}}

def selftest():
    t=34200000
    qt=np.array([t+1000,t+4000,t+7000,t+10000])
    ap=np.array([10100,10100,10100,10200.]);bp=np.array([10000,10000,10000,10100.])
    av=np.array([100,100,80,100.]);bv=np.array([100,90,100,100.])
    tt=np.array([t+2000,t+5000,t+6000]);tp=np.array([10100,10100,10000.]);bs=np.array(['B','B','S'])
    r=measure(qt,ap,bp,av,bv,tt,tp,bs);assert r['counts']['stable_price_intervals']==2 and r['counts']['changed_endpoint_prices']==1
    assert r['by_side']['B']['executed_intervals']==2 and r['by_side']['B']['maintained_or_increased']==1
    assert r['by_side']['S']['executed_intervals']==1 and r['by_side']['S']['increased']==1
    r=measure(qt,ap,bp,av,bv,np.r_[tt,t+4000],np.r_[tp,10100],np.concatenate([bs,['B']]))
    assert r['counts']['trade_at_boundary']==2
if __name__=='__main__':
    selftest();print('FIR_RES_CORE_SELFTEST_PASS')
