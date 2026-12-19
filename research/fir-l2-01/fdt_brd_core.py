"""FDT-BRD-01: signed execution count breadth, conditional future signed notional."""
import numpy as np
from collections import defaultdict
from math import log
from flow_core_matched import CLOCK
from persistence_core import imbalance

def breadth(flow,ts,good,flag,bid,ask):
    out=np.full((len(CLOCK),2),np.nan)
    for i,start in enumerate(CLOCK):
        if not np.isfinite(flow[i]).all():continue
        ix=np.flatnonzero(good&(ts>=start)&(ts<start+60000))
        if not len(ix) or not np.isin(flag[ix],['B','S']).all():return None
        b=set();s=set()
        for j in ix:
            k=bid[j] if flag[j]=='B' else ask[j]
            if k is None or int(k)<=0:return None
            (b if flag[j]=='B' else s).add(int(k))
        out[i]=[len(b),len(s)]
    return out

def match(flow,counts):
    groups=defaultdict(lambda:[[],[]])
    for i in range(len(CLOCK)-1):
        if CLOCK[i+1]-CLOCK[i]!=60000:continue
        x=imbalance(*flow[i])
        if x is None or x==0 or not np.isfinite(counts[i]).all():continue
        b,s=counts[i];n=float(b+s)
        if n<=0 or b==s:continue
        direction=1 if x>0 else -1;c=(b-s)/n
        # Fixed current notional-imbalance bin, calendar half-hour, side.
        key=(i//30,direction,min(3,int(abs(x)*4)))
        groups[key][0 if direction*c>0 else 1].append((i,abs(x),float(flow[i,0]),n))
    pairs=[]
    for (_,direction,_),(concord,discord) in groups.items():
        candidates=[]
        for i,a,g,n in concord:
            for j,b,h,m in discord:
                if abs(a-b)>.10 or not .8<=g/h<=1.25 or not .8<=n/m<=1.25:continue
                score=abs(a-b)+abs(log(g/h))+abs(log(n/m))
                candidates.append((score,i,j))
        used=set()
        for _,i,j in sorted(candidates):
            if i in used or j in used:continue
            used.update((i,j));pairs.append((direction,i,j))
    return pairs

def day_metrics(flow,counts):
    pairs=match(flow,counts)
    res={k:{'pre_pairs':0,'n':0,'delta_sum':0.,'concordant_sum':0.,'discordant_sum':0.} for k in ('buy','sell')}
    for direction,i,j in pairs:
        r=res['buy' if direction>0 else 'sell'];r['pre_pairs']+=1
        a=imbalance(*flow[i+1]);b=imbalance(*flow[j+1])
        # Pairing performed without subsequent labels; never rematch.
        if a is None or b is None:continue
        u=direction*a;v=direction*b
        r['n']+=1;r['delta_sum']+=u-v;r['concordant_sum']+=u;r['discordant_sum']+=v
    return res

def block_metrics(days):
    out={}
    for side in ('buy','sell'):
        dd=[r[side] for r in days];n=sum(r['n'] for r in dd)
        out[side]={'eligible_days':sum(r['n']>0 for r in dd),'pair_n':n,'pre_pairs':sum(r['pre_pairs'] for r in dd),
          'delta':sum(r['delta_sum'] for r in dd)/n if n else None,
          'concordant_mean':sum(r['concordant_sum'] for r in dd)/n if n else None,
          'discordant_mean':sum(r['discordant_sum'] for r in dd)/n if n else None}
    return out

def evaluate(rows):
    support={'all12_complete':len(rows)==12 and all(r['status']=='BLOCK_COMPLETE' for r in rows)};directions={};summ={}
    for side in ('buy','sell'):
        a=[r for r in rows if r['status']=='BLOCK_COMPLETE' and r['metrics'][side]['eligible_days']>=2 and r['metrics'][side]['pair_n']>=5]
        b=[r['metrics'][side] for r in a];n=sum(r['pair_n'] for r in b);v=[r['delta'] for r in b];positive=sum(x>0 for x in v)
        eq=float(np.mean(v)) if v else None;weighted=float(np.average(v,weights=[r['pair_n'] for r in b])) if n else None
        loo=min(float(np.mean(v[:i]+v[i+1:])) for i in range(len(v))) if len(v)>1 else None
        absmean=float(np.mean([r['concordant_mean'] for r in b])) if b else None
        support.update({side+'_blocks_ge8':len(b)>=8,side+'_years_ge3':len({r['period'][:4] for r in a})>=3,side+'_pairs_ge100':n>=100})
        directions.update({side+'_blocks_ge75pct':bool(b and positive/len(b)>=.75),side+'_positive_delta':all(x is not None and x>0 for x in (eq,weighted,loo)),side+'_positive_aligned_concordant':absmean is not None and absmean>0})
        summ[side]={'eligible_blocks':len(b),'eligible_pairs':n,'positive_blocks':positive,'equal_delta':eq,'weighted_delta':weighted,'worst_loo_delta':loo,
          'equal_concordant_mean':absmean,'equal_discordant_mean':float(np.mean([r['discordant_mean'] for r in b])) if b else None}
    return {'status':'SUPPORT_INSUFFICIENT' if not all(support.values()) else 'PASS_BREADTH_MECHANISM_ONLY' if all(directions.values()) else 'NOT_QUALIFIED_DIRECTION',
        'support_gates':support,'direction_gates':directions,'summary':summ,'block_results':rows,'investor_identity_established':False,'alpha_validated':False,'raw_persisted':False}

def selftest():
    f=np.full((len(CLOCK),2),np.nan);c=np.full_like(f,np.nan)
    f[0]=[100,40];f[3]=[100,40];f[1]=[100,50];f[4]=[100,-20];c[0]=[7,3];c[3]=[3,7]
    f[10]=[100,-40];f[13]=[100,-40];f[11]=[100,-50];f[14]=[100,20];c[10]=[3,7];c[13]=[7,3]
    d=day_metrics(f,c)
    assert d['buy']['n']==1 and abs(d['buy']['delta_sum']-.7)<1e-10
    assert d['sell']['n']==1 and abs(d['sell']['delta_sum']-.7)<1e-10
    f[1]=np.nan;assert day_metrics(f,c)['buy']['n']==0 and day_metrics(f,c)['buy']['pre_pairs']==1
    # The same active order split across two prints counts once.
    tt=np.array([34200001,34200002,34200003]);ff=np.full_like(f,np.nan);ff[0]=[100,30]
    z=breadth(ff,tt,np.ones(3,dtype=bool),np.array(['B','B','S']),[1,1,2],[4,5,6])
    assert np.allclose(z[0],[1,1])
    z=block_metrics([d]*10)
    rows=[{'period':f'{y}-{m}','status':'BLOCK_COMPLETE','metrics':z} for y in range(2023,2027) for m in ('FEB','MAY','AUG')]
    import json
    g=evaluate(rows);assert g['status']=='PASS_BREADTH_MECHANISM_ONLY' and json.loads(json.dumps(g,allow_nan=False))==g
    assert evaluate(rows[:4])['status']=='SUPPORT_INSUFFICIENT'
if __name__=='__main__':selftest();print('FDT_BRD_CORE_SELFTEST_PASS')
