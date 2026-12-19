"""FDT-AUCQA-01: verify opening uncross imbalance using SZ order and trade records."""
import numpy as np,json
from collections import Counter,defaultdict
CUT=33900000;END=33960000;CONT=34200000
def iv(v,lo=0,hi=10**12):return np.isfinite(v) and lo<=v<hi and float(v).is_integer()
def rid(v):return v is not None and int(v)>0
def px(v):return iv(v,100,10**8+1) and int(v)%100==0
def audit(ot,ook,os,otp,oid,op,ov,tt,tok,tc,bid,ask,tp,tv,qt,qok,qo,qv,qa):
    c=Counter();err=Counter();orders={};dup=set()
    badtime=int((~ook&np.isin(os,['B','S'])&np.isfinite(ov)&(ov>0)).sum())
    if badtime:err['positive_original_bad_timestamp']=badtime
    for i in np.flatnonzero(ook&(ot<=CUT)):
        if os[i] not in ('B','S') or not iv(ov[i],1) or not rid(oid[i]) or otp[i]=='D':
            if os[i] in ('B','S') and np.isfinite(ov[i]) and ov[i]>0:err['invalid_positive_pre_cut_original']+=1
            continue
        if ot[i]==CUT:err['original_exact_cut_ambiguous']+=1;continue
        key=(str(os[i]),int(oid[i]))
        if key in orders:dup.add(key);err['duplicate_original']+=1;continue
        p=int(op[i]) if otp[i] in ('0','2') and px(op[i]) else None
        orders[key]=[float(ot[i]),p,int(ov[i])]
    for k in dup:orders.pop(k,None)
    # Subtract only cancellations with strictly pre-cut timestamps.
    for j in np.flatnonzero(tok&(tt<=CUT)&(tc=='C')):
        if tt[j]==CUT:err['cancel_exact_cut_ambiguous']+=1;continue
        if not iv(tv[j],1):err['invalid_pre_cut_cancel_qty']+=1;continue
        b=rid(bid[j]);a=rid(ask[j])
        if b==a:err['ambiguous_pre_cut_cancel']+=1;continue
        key=('B',int(bid[j])) if b else ('S',int(ask[j]));z=orders.get(key)
        if z is None or z[0]>tt[j] or z[2]<tv[j]:err['invalid_pre_cut_cancel_link']+=1;continue
        z[2]-=int(tv[j]);c['pre_cut_cancellations']+=1
    unknown=sum(z[2] for z in orders.values() if z[1] is None)
    # All genuine executions before continuous start must occur in the fixed uncross window.
    allix=np.flatnonzero(tok&(tt<CONT)&(tc=='0'))
    ix=np.flatnonzero(tok&(tt>=CUT)&(tt<END)&(tc=='0'))
    c['pre_continuous_exec_rows']=len(allix);c['auction_exec_rows']=len(ix)
    if len(allix)!=len(ix):err['execution_outside_auction_window']+=1
    if any(not(iv(tv[j],1) and px(tp[j]) and rid(bid[j]) and rid(ask[j])) for j in ix):err['invalid_auction_execution']+=1
    prices={int(tp[j]) for j in ix if px(tp[j])}
    volume=sum(int(tv[j]) for j in ix if iv(tv[j],1));P=next(iter(prices)) if len(prices)==1 else None
    d=s=maxv=None;bid_left=ask_left=None;imbalance=None;price_priority=False
    qm=False;quote_found=False;qty_match=False;amount_match=False
    if P is not None and volume>0:
        fills=defaultdict(int)
        for j in ix:
            if not(iv(tv[j],1) and rid(bid[j]) and rid(ask[j])):continue
            for side,k in [('B',bid[j]),('S',ask[j])]:
                key=(side,int(k));z=orders.get(key);v=int(tv[j])
                if z is None or z[0]>=CUT or z[1] is None:err['auction_execution_unlinked_or_unknown']+=1;continue
                if (side=='B' and z[1]<P) or (side=='S' and z[1]>P):err['auction_execution_outside_limit']+=1
                fills[key]+=v
        for key,v in fills.items():
            if v>orders[key][2]:err['auction_overconsumption']+=1
        levels={'B':defaultdict(int),'S':defaultdict(int)}
        for (side,k),z in orders.items():
            if z[1] is not None:levels[side][z[1]]+=z[2]
        d=sum(v for p,v in levels['B'].items() if p>=P)
        s=sum(v for p,v in levels['S'].items() if p<=P)
        # At each price level compute executable buy and sell quantity; maximum possible volume.
        bd=sum(levels['B'].values());sd=0;maxv=0
        for p in sorted(set(levels['B'])|set(levels['S'])|{P}):
            sd+=levels['S'].get(p,0)
            maxv=max(maxv,min(bd,sd));bd-=levels['B'].get(p,0)
        bid_left=d-volume;ask_left=s-volume
        if d+s>0:imbalance=(d-s)/(d+s)
        price_priority=all(fills.get(key,0)==z[2] for key,z in orders.items() if z[1] is not None and ((key[0]=='B' and z[1]>P) or (key[0]=='S' and z[1]<P)))
        # First observed quote strictly after final auction trade and before continuous start.
        # No equal timestamp, no selecting a later matching quote or live-receive claim.
        last=max(tt[j] for j in ix);cand=np.flatnonzero(qok&(qt>last)&(qt<CONT))
        if len(cand):
            t=min(qt[j] for j in cand);same=np.flatnonzero(qok&(qt==t))
            if len(same)==1:
                k=int(same[0]);quote_found=True
                qm=bool(px(qo[k]) and int(qo[k])==P)
                qty_match=bool(iv(qv[k]) and int(qv[k])==volume)
                expected=P*volume/10000.
                amount_match=bool(np.isfinite(qa[k]) and qa[k]>0 and abs(qa[k]-expected)/expected<=.01)
            else:c['first_post_uncross_quote_duplicate']=1
    g={'positive_single_price_auction':P is not None and volume>0,'all_precontinuous_exec_in_window':len(allix)==len(ix),
       'no_preauction_or_auction_link_errors':not sum(err.values()),'no_unknown_outstanding_at_cut':unknown==0,
       'actual_volume_equals_min_eligible_and_max_feasible':d is not None and s is not None and volume==min(d,s)==maxv,
       'better_priced_orders_fully_filled':price_priority,'post_uncross_quote_available':quote_found,
       'quote_open_price_match':qm,'quote_cum_volume_match':qty_match,'quote_amount_within1pct':amount_match}
    # Aggregate QA only; don't export actual per-stock price/volume or implied signal.
    return {'events':dict(c),'error_counts':dict(err),'original_reference_count':len(orders),
      'unknown_outstanding_present':unknown>0,'residual_imbalance_computable':imbalance is not None,
      'gates':g,'qualified':all(g.values()),'raw_persisted':False}
def selftest():
    # Pre-auction 120 buy @101; 80 sell @99, 40 sell @100. Both eligible at clearing 100, V=120.
    ot=np.array([CUT-1000]*3);ook=np.ones(3,dtype=bool);os=np.array(['B','S','S']);otp=np.array(['0','0','2'])
    oid=[1,2,3];op=np.array([10100.,9900.,10000.]);ov=np.array([120.,80.,40.])
    tt=np.array([CUT+1,CUT+2]);tok=np.ones(2,dtype=bool);tc=np.array(['0','0']);bid=[1,1];ask=[2,3]
    tp=np.array([10000.,10000.]);tv=np.array([80.,40.])
    qt=np.array([CUT+3]);qok=np.ones(1,dtype=bool);qo=np.array([10000.]);qv=np.array([120.]);qa=np.array([120.])
    z=audit(ot,ook,os,otp,oid,op,ov,tt,tok,tc,bid,ask,tp,tv,qt,qok,qo,qv,qa)
    assert z['qualified'] and json.loads(json.dumps(z,allow_nan=False))==z
    qv[0]=119;z=audit(ot,ook,os,otp,oid,op,ov,tt,tok,tc,bid,ask,tp,tv,qt,qok,qo,qv,qa);assert not z['qualified']
    qv[0]=120;ot[0]=CUT;z=audit(ot,ook,os,otp,oid,op,ov,tt,tok,tc,bid,ask,tp,tv,qt,qok,qo,qv,qa);assert not z['qualified']
if __name__=='__main__':selftest();print('FDT_AUCQA_CORE_SELFTEST_PASS')
