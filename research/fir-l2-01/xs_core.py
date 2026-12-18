"""FIR-XS-01: fixed within-date partial rank correlation; research only."""
import numpy as np
from math import comb

def ranks(v):
    a=np.asarray(v,dtype=float)
    if not np.isfinite(a).all(): raise ValueError('NONFINITE')
    o=np.argsort(a,kind='stable');r=np.zeros(len(a))
    i=0
    while i<len(a):
        j=i+1
        while j<len(a) and a[o[j]]==a[o[i]]:j+=1
        r[o[i:j]]=(i+j-1)/2+1
        i=j
    return r

def corr(a,b):
    v=np.asarray(a)-np.mean(a);w=np.asarray(b)-np.mean(b)
    den=np.linalg.norm(v)*np.linalg.norm(w)
    if den<=1e-9:return None
    return float(np.clip(v@w/den,-1,1))

def block_metrics(rows):
    # x true signed fraction, r contemporaneous close/previous close, adv historical rank, y future open-to-open bps
    n=len(rows)
    if n<8:return {'n':n,'status':'INSUFFICIENT_STOCKS'}
    z=np.array(rows,dtype=float)
    if z.shape!=(n,4) or not np.isfinite(z).all():raise ValueError('INVALID_ROWS')
    x,r,a,y=[ranks(z[:,i]) for i in range(4)]
    M=np.column_stack((np.ones(n),r,a))
    if np.linalg.matrix_rank(M)!=3:return {'n':n,'status':'DEGENERATE_CONTROLS'}
    xr=x-M@np.linalg.lstsq(M,x,rcond=None)[0]
    yr=y-M@np.linalg.lstsq(M,y,rcond=None)[0]
    rho=corr(xr,yr)
    if rho is None:return {'n':n,'status':'DEGENERATE_RESIDUAL'}
    # Diagnostics. No trading claim, no optimization.
    return {'n':n,'status':'ADMITTED','rho':rho,'unadjusted_rho':corr(x,y),
      'momentum_rho':corr(r,y),'flow_momentum_rho':corr(x,r),
      'positive_flow_n':int((z[:,0]>0).sum()),'negative_flow_n':int((z[:,0]<0).sum()),
      'positive_flow_mean_future_bps':float(np.mean(z[z[:,0]>0,3])) if (z[:,0]>0).any() else None,
      'negative_flow_mean_future_bps':float(np.mean(z[z[:,0]<0,3])) if (z[:,0]<0).any() else None}

def evaluate(rows):
    b=[r for r in rows if r['status']=='BLOCK_COMPLETE' and r['metrics']['status']=='ADMITTED']
    v=[r['metrics']['rho'] for r in b];n=sum(r['metrics']['n'] for r in b)
    mean=float(np.mean(v)) if v else None
    loo=min(float(np.mean(v[:i]+v[i+1:])) for i in range(len(v))) if len(v)>1 else None
    pos=sum(x>0 for x in v);weighted=float(np.average(v,weights=[r['metrics']['n'] for r in b])) if n else None
    support={'all_12_complete':len(rows)==12 and all(r['status']=='BLOCK_COMPLETE' for r in rows),'admitted_ge8':len(b)>=8,
       'years_ge3':len({r['period'][:4] for r in b})>=3,'sample_ge72':n>=72}
    effect={'positive_blocks_ge75pct':bool(v and pos/len(v)>=.75),'equal_block_positive':mean is not None and mean>0,
       'weighted_positive':weighted is not None and weighted>0,'worst_loo_positive':loo is not None and loo>0}
    return {'status':'SUPPORT_INSUFFICIENT' if not all(support.values()) else 'PASS_XS_ASSOCIATION_ONLY' if all(effect.values()) else 'NOT_QUALIFIED_DIRECTION',
        'support_gates':support,'direction_gates':effect,'admitted_blocks':len(b),'admitted_stock_days':n,'positive_blocks':pos,
        'equal_block_partial_rank_rho':mean,'weighted_partial_rank_rho':weighted,'worst_leave_one_out_rho':loo,
        'one_sided_binomial_sign_diagnostic':sum(comb(len(v),i) for i in range(pos,len(v)+1))/2**len(v) if v else None,
        'alpha_validated':False,'production_or_real_money':False,'raw_persisted':False,
        'block_results':rows}
def selftest():
    assert np.allclose(ranks([2,1,2,5]),[2.5,1.,2.5,4.])
    x=[.1,.3,-.2,.6,-.05,-.6,.4,-.4]
    r=[.2,-.1,.6,.1,-.4,-.3,.3,-.2];a=list(range(8))
    z=list(zip(x,r,a,x))
    assert block_metrics(z)['rho']>.999
    assert block_metrics(list(zip(x,r,a,[-v for v in x])))['rho']<-.999
    assert block_metrics(z[:7])['status']=='INSUFFICIENT_STOCKS'
    rows=[{'period':f'{y}-{m}','status':'BLOCK_COMPLETE','metrics':block_metrics(z)} for y in range(2023,2027) for m in ('MAR','JUN','SEP')]
    assert evaluate(rows)['status']=='PASS_XS_ASSOCIATION_ONLY'
    assert evaluate(rows[:6])['status']=='SUPPORT_INSUFFICIENT'
if __name__=='__main__':selftest();print('FIR_XS_CORE_SELFTEST_PASS')
