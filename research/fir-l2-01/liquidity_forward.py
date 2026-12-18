"""Frozen LIQ-01/02 pairing; new strictly post-completion 5-minute midpoint label."""
import numpy as np
import liquidity_core as base

def future_label(row,ts,ask,bid):
    start,_,sign,*_=row
    cut=start+60000;end=cut+300000
    # Both end snapshots must be within the same continuous session.
    session_end=41400000 if start<41400000 else 53820000
    if end>=session_end:return None
    k=base.endpoint_index(ts,cut)
    j=base.endpoint_index(ts,end)
    if k is None or j is None or j<=k or ts[j]>=session_end:return None
    m0=base.best_mid(ask[k,0],bid[k,0]);m1=base.best_mid(ask[j,0],bid[j,0])
    if m0 is None or m1 is None:return None
    return sign*10000*float(np.log(m1/m0))

def measure(flow,qt,ask,bid,av,bv):
    # Exact inherited pairing first; future data cannot determine matching.
    rows,c=base.records(flow,qt,ask,bid,av,bv)
    pairs=base.pair_records(rows)
    idx=np.argsort(qt,kind='stable');ts=qt[idx];ap=ask[idx];bp=bid[idx]
    forward=[];complete_current=[]
    for x,z in pairs:
        a=future_label(x,ts,ap,bp);b=future_label(z,ts,ap,bp)
        if a is None or b is None:continue
        forward.append((x[:-1]+(a,),z[:-1]+(b,)))
        complete_current.append((x,z))
    c.update({'original_pairs':len(pairs),'forward_pairs':len(forward),'missing_forward_pairs':len(pairs)-len(forward),
              'current_delta_sum_bps_all_pairs':base.stats(pairs)['sum_delta_bps'],
              'current_delta_sum_bps_labelled_pairs':base.stats(complete_current)['sum_delta_bps']})
    return {'counts':c,'pairs':base.stats(forward),'by_side':{str(s):base.stats([(x,z) for x,z in forward if x[2]==s]) for s in [-1,1]}}

def selftest():
    base.selftest()
    start=34260000
    row=(start,0,1,1,10.,50.,3.)
    times=np.array([start+60000,start+60001,start+360000,start+360001])
    ask=np.array([[20100],[10100],[30100],[10200]],float);bid=ask-100
    r=future_label(row,times,ask,bid)
    assert abs(r-10000*np.log(10150/10050))<1e-8
    assert abs(future_label(row[:2]+(-1,)+row[3:],times,ask,bid)+r)<1e-8
    assert future_label(row,times[:2],ask[:2],bid[:2]) is None
    assert future_label((41340000,)+row[1:],times,ask,bid) is None
    # Equal timestamps are not substituted; no use of quote at exact boundary.
    assert future_label(row,np.array([start+60001,start+60001,start+360001]),np.ones((3,1))*10100,np.ones((3,1))*10000) is None
if __name__=='__main__':
    selftest();print('FIR_LIQ_FORWARD_SELFTEST_PASS')
