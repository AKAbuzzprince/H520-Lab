"""FDT-ORD-01: decompose next-minute flow by prior observation of execution-reference IDs."""
import numpy as np
from flow_core_matched import CLOCK,minute_flow
from persistence_core import contrast,imbalance

def decompose(flow,ts,price,vol,good,bs,bid,ask):
    # Memory starts at day's first continuous session; no identity/entry-time inference.
    if any(bid[i] is None or ask[i] is None or bid[i]<=0 or ask[i]<=0 for i in np.flatnonzero(good)):
        return None
    seen=set();out=np.full((len(CLOCK),3),np.nan)
    for i,start in enumerate(CLOCK):
        ix=np.flatnonzero(good&(ts>=start)&(ts<start+60000))
        if not len(ix):continue
        # Every execution reference observed before this minute counts as old, even passive / unknown-sign executions.
        # No within-minute ordering assumption: all trades referencing an unseen ID during this first minute count as first-observed.
        if np.isfinite(flow[i]).all():
            signs=np.where(bs[ix]=='B',1.,-1.)
            if not np.isin(bs[ix],['B','S']).all():raise ValueError('SIDE_QA_INCONSISTENT')
            n=price[ix]*vol[ix]/10000
            new=np.array([( ('B',int(bid[j])) if bs[j]=='B' else ('S',int(ask[j]))) not in seen for j in ix])
            gross=float(n.sum());sg=float(np.dot(signs,n));ng=float(n[new].sum());ns=float(np.dot(signs[new],n[new]));os=float(np.dot(signs[~new],n[~new]))
            if not np.allclose([gross,sg,ns+os],[flow[i,0],flow[i,1],flow[i,1]],rtol=1e-9,atol=.01):raise ValueError('DECOMPOSITION_RECON_FAIL')
            out[i]=[ns/gross,os/gross,ng/gross]
        for j in ix:
            seen.add(('B',int(bid[j])));seen.add(('S',int(ask[j])))
    return out

def day_metrics(flow,parts):
    a=[];b=[];c=[];shares=[]
    for i in range(len(CLOCK)-1):
        if CLOCK[i+1]-CLOCK[i]!=60000:continue
        x=imbalance(*flow[i]);y=imbalance(*flow[i+1])
        if x is None or y is None or x==0 or not np.isfinite(parts[i+1]).all():continue
        u,v,g=parts[i+1]
        if not np.isclose(u+v,y,rtol=1e-9,atol=1e-10):raise ValueError('IMBALANCE_RECON')
        a.append((x,y));b.append((x,u));c.append((x,v));shares.append(g)
    return {'total':contrast(a),'novel':contrast(b),'prior_observed':contrast(c),'n':len(a),'novel_gross_share_sum':float(sum(shares))}

def block_metrics(days):
    # All channels evaluated over the same transitions; day-balanced block contrast.
    eligible=[d for d in days if d['total']['delta'] is not None]
    result={'eligible_days':len(eligible),'valid_days':len(days),'n':sum(d['n'] for d in eligible),
          'buy_n':sum(d['total']['buy_n'] for d in eligible),'sell_n':sum(d['total']['sell_n'] for d in eligible)}
    for kind in ('total','novel','prior_observed'):
        result[kind]={k:float(np.mean([d[kind][k] for d in eligible])) if eligible else None for k in ('delta','buy_mean','sell_mean')}
    n=result['n']
    result['novel_gross_share']=sum(d['novel_gross_share_sum'] for d in eligible)/n if n else None
    return result

def gate(rows):
    b=[r for r in rows if r['status']=='BLOCK_COMPLETE' and r['metrics']['eligible_days']>=2 and r['metrics']['buy_n']>=100 and r['metrics']['sell_n']>=100]
    n=sum(r['metrics']['n'] for r in b)
    def summarize(k):
        v=[r['metrics'][k]['delta'] for r in b]
        return {'positive_blocks':sum(x>0 for x in v),
            'equal_block_delta':float(np.mean(v)) if v else None,
            'weighted_block_delta':float(np.average(v,weights=[r['metrics']['n'] for r in b])) if n else None,
            'worst_loo_delta':min(float(np.mean(v[:i]+v[i+1:])) for i in range(len(v))) if len(v)>1 else None,
            'equal_block_buy_mean':float(np.mean([r['metrics'][k]['buy_mean'] for r in b])) if b else None,
            'equal_block_sell_mean':float(np.mean([r['metrics'][k]['sell_mean'] for r in b])) if b else None}
    total=summarize('total');novel=summarize('novel');old=summarize('prior_observed')
    support={'all12_complete':len(rows)==12 and all(r['status']=='BLOCK_COMPLETE' for r in rows),
        'admitted_ge8':len(b)>=8,'years_ge3':len({r['period'][:4] for r in b})>=3,'transitions_ge8000':n>=8000}
    def positive(d):
        return bool(b and d['positive_blocks']/len(b)>=.75 and all(d[k] is not None and d[k]>0 for k in ('equal_block_delta','weighted_block_delta','worst_loo_delta','equal_block_buy_mean')) and d['equal_block_sell_mean'] is not None and d['equal_block_sell_mean']<0)
    effect={'total_replication':positive(total),'first_observed_contribution':positive(novel)}
    return {'status':'SUPPORT_INSUFFICIENT' if not all(support.values()) else 'PASS_ID_LEVEL_MECHANISM_ONLY' if all(effect.values()) else 'NOT_QUALIFIED_DIRECTION',
        'support_gates':support,'direction_gates':effect,'admitted_blocks':len(b),'admitted_transitions':n,
        'total':total,'first_observed':novel,'prior_observed':old,'block_results':rows,'investor_identity_established':False,'alpha_validated':False,'raw_persisted':False}
def selftest():
    start=34200000
    t=np.array([start+1,start+60001,start+60002,start+120001,start+120002])
    p=np.full(5,10000.);v=np.ones(5);g=np.ones(5,dtype=bool)
    bs=np.array(['B','B','B','S','S'])
    bid=[1,1,2,3,4];ask=[100,101,102,102,103]
    flow=minute_flow(t,p,v,g,bs)
    parts=decompose(flow,t,p,v,g,bs,bid,ask)
    assert np.allclose(parts[0],[1,0,1]) and np.allclose(parts[1],[.5,.5,.5]) and np.allclose(parts[2],[-.5,-.5,.5])
    assert decompose(flow,t,p,v,g,bs,[0,1,2,3,4],ask) is None
    # Lunch must not be a continuation transition.
    t2=np.array([41400000-1,46800001]);p2=np.full(2,10000.);v2=np.ones(2);g2=np.ones(2,dtype=bool);b2=np.array(['B','B'])
    f2=minute_flow(t2,p2,v2,g2,b2);z2=decompose(f2,t2,p2,v2,g2,b2,[1,1],[2,3])
    assert np.allclose(z2[120],[0,1,0]) and day_metrics(f2,z2)['n']==0
    d={'total':contrast([(1,.5),(-1,-.5)]*100),'novel':contrast([(1,.2),(-1,-.2)]*100),'prior_observed':contrast([(1,.3),(-1,-.3)]*100),'n':200,'novel_gross_share_sum':80}
    rows=[{'period':f'{y}-{m}','status':'BLOCK_COMPLETE','metrics':block_metrics([d]*5)} for y in range(2023,2027) for m in ('JAN','APR','JUL')]
    assert gate(rows)['status']=='PASS_ID_LEVEL_MECHANISM_ONLY'
    assert gate(rows[:4])['status']=='SUPPORT_INSUFFICIENT'
    negative=dict(d,novel=contrast([(1,-.2),(-1,.2)]*100))
    neg=[dict(r,metrics=block_metrics([negative]*5)) for r in rows]
    assert gate(neg)['status']=='NOT_QUALIFIED_DIRECTION'
if __name__=='__main__':selftest(); print('FDT_ORD_CORE_SELFTEST_PASS')
