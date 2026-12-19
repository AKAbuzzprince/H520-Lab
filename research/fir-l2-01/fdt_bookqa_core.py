"""FDT-BOOKQA-01: original order / execution / cancel volume conservation, SZ only."""
import numpy as np,json
from collections import defaultdict,Counter

def valid_id(x):return x is not None and int(x)>0
def pos(x):return np.isfinite(x)&(x>0)&(x<1e12)

def audit(ot,ook,oc,otp,oid,op,ov,tt,tok,tc,bid,ask,tp,tv):
    # Valid originals. Ambiguous duplicate keys never silently deduplicated.
    orders={};ambig=set();used=defaultdict(float)
    eligible=ook&np.isin(oc,['B','S'])&(otp!='D')&pos(ov)&np.isfinite(op)&(op>=0)&(op<1e12)
    for i in np.flatnonzero(eligible):
        if not valid_id(oid[i]):continue
        k=(str(oc[i]),int(oid[i]))
        z=(float(ot[i]),str(otp[i]),float(op[i]),float(ov[i]))
        if k in orders:ambig.add(k)
        else:orders[k]=z
    for k in ambig:orders.pop(k,None)
    m={a:{'events':0,'volume':0.,'matched_volume':0.,'strict_before_volume':0.,'equal_time_volume':0.,'after_volume':0.,
         'ambiguous_key_volume':0.,'missing_key_volume':0.,'limit_matched_volume':0.,'limit_price_violation_volume':0.} for a in ('execution_side','cancel')}
    def handle(typ,j,side,ref,v,price=None):
        z=m[typ];z['events']+=1;z['volume']+=v
        if side is None or not valid_id(ref):z['ambiguous_key_volume']+=v;return
        k=(side,int(ref))
        if k in ambig:z['ambiguous_key_volume']+=v;return
        if k not in orders:z['missing_key_volume']+=v;return
        t,otype,p,q=orders[k];z['matched_volume']+=v;used[k]+=v
        if t<tt[j]:z['strict_before_volume']+=v
        elif t==tt[j]:z['equal_time_volume']+=v
        else:z['after_volume']+=v
        if typ=='execution_side' and otype in ('0','2'):
            z['limit_matched_volume']+=v
            if p<=0 or (side=='B' and price>p+1e-8) or (side=='S' and price<p-1e-8):z['limit_price_violation_volume']+=v
    executes=tok&(tc=='0')&pos(tp)&pos(tv)
    cancels=tok&(tc=='C')&pos(tv)
    for j in np.flatnonzero(executes):
        v=float(tv[j]);p=float(tp[j])
        handle('execution_side',j,'B',bid[j],v,p)
        handle('execution_side',j,'S',ask[j],v,p)
    for j in np.flatnonzero(cancels):
        b=valid_id(bid[j]);a=valid_id(ask[j]);v=float(tv[j])
        # No price/side guess: require exactly one nonzero reference.
        if b and not a:handle('cancel',j,'B',bid[j],v)
        elif a and not b:handle('cancel',j,'S',ask[j],v)
        else:handle('cancel',j,None,None,v)
    matched=sum(used.values());excess=0.;affected=0.;over=0
    for k,q in used.items():
        size=orders[k][3]
        if q>size+max(1e-6,abs(size)*1e-9):
            excess+=q-size;affected+=q;over+=1
    def ratio(a,b):return float(a/b) if b>0 else None
    def measures(z):
        return dict(z,match_share=ratio(z['matched_volume'],z['volume']),
             nonfuture_share=ratio(z['strict_before_volume']+z['equal_time_volume'],z['matched_volume']),
             limit_price_violation_share=ratio(z['limit_price_violation_volume'],z['limit_matched_volume']))
    out={'order_rows':len(ot),'eligible_order_rows':int(eligible.sum()),'usable_unique_originals':len(orders),'ambiguous_original_keys':len(ambig),
      'order_type_counts':dict(Counter(str(x) for x in otp)),'trade_code_counts':dict(Counter(str(x) for x in tc)),
      'valid_exec_rows':int(executes.sum()),'valid_cancel_rows':int(cancels.sum()),
      'invalid_exec_rows':int(((tc=='0')&~executes).sum()),'invalid_cancel_rows':int(((tc=='C')&~cancels).sum()),
      'execution_side':measures(m['execution_side']),'cancel':measures(m['cancel']),
      'overconsumed_keys':over,'overconsumed_affected_volume_share':ratio(affected,matched),'excess_volume_share':ratio(excess,matched),
      'raw_persisted':False}
    e=out['execution_side'];c=out['cancel']
    def ge(x,level):return x is not None and x>=level
    def le(x,level):return x is not None and x<=level
    out['gates']={'execution_match_ge99pct':ge(e['match_share'],.99),'cancel_match_ge99pct':ge(c['match_share'],.99),
      'execution_nonfuture_ge99pct':ge(e['nonfuture_share'],.99),'cancel_nonfuture_ge99pct':ge(c['nonfuture_share'],.99),
      'nonzero_limit_support':e['limit_matched_volume']>0,'limit_price_violation_le0_1pct':le(e['limit_price_violation_share'],.001),
      'overconsumed_affected_volume_le1pct':le(out['overconsumed_affected_volume_share'],.01),
      'excess_volume_le0_1pct':le(out['excess_volume_share'],.001),
      'all_exec_cancel_rows_numeric_valid':out['invalid_exec_rows']==0 and out['invalid_cancel_rows']==0}
    out['qualified']=all(out['gates'].values())
    return out

def selftest():
    o=np.array([1.,1.]);ook=np.ones(2,dtype=bool);oc=np.array(['B','S']);otp=np.array(['0','2']);oid=[1,2];op=np.array([100.,99.]);ov=np.array([100.,100.])
    t=np.array([2.,3.,4.]);tok=np.ones(3,dtype=bool);tc=np.array(['0','C','C']);bid=[1,1,0];ask=[2,0,2];price=np.array([99.,0.,0.]);vol=np.array([40.,60.,60.])
    g=audit(o,ook,oc,otp,oid,op,ov,t,tok,tc,bid,ask,price,vol)
    assert g['qualified'] and g['execution_side']['matched_volume']==80 and g['cancel']['matched_volume']==120
    assert g['overconsumed_keys']==0 and json.loads(json.dumps(g,allow_nan=False))==g
    vol[1]=61
    g=audit(o,ook,oc,otp,oid,op,ov,t,tok,tc,bid,ask,price,vol)
    assert not g['qualified'] and g['overconsumed_keys']==1
    vol[1]=60;ask[1]=2
    g=audit(o,ook,oc,otp,oid,op,ov,t,tok,tc,bid,ask,price,vol)
    assert not g['qualified'] and g['cancel']['match_share']==.5
if __name__=='__main__':selftest();print('FDT_BOOKQA_CORE_SELFTEST_PASS')
