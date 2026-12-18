"""Frozen cross-block gate. Only day-to-day signed pressure is confirmatory."""
import json
from pathlib import Path
import numpy as np
from persistence_core import selftest
selftest()
blocks=[f'{y}-{m}' for y in range(2023,2027) for m in ('FEB','MAY','AUG')]
allrows=[]
for b in blocks:
    p=Path('evidence')/b/'summary.json'
    if p.exists():
        r=json.loads(p.read_text());assert r['period']==b;allrows.append(r)
eligible=[r for r in allrows if r['status']=='BLOCK_COMPLETE' and r['daily']['buy_n']>=2 and r['daily']['sell_n']>=2 and r['daily']['buy_n']+r['daily']['sell_n']>=6]
def mean(x):return float(np.mean(x)) if len(x) else None
d=[r['daily']['delta'] for r in eligible]
n=[r['daily']['buy_n']+r['daily']['sell_n'] for r in eligible]
buy=[r['daily']['buy_mean'] for r in eligible]
total=sum(n);positive=sum(x>0 for x in d)
weighted=float(np.average(d,weights=n)) if total else None
equal=mean(d)
loo=min(mean(d[:i]+d[i+1:]) for i in range(len(d))) if len(d)>1 else None
buy_mean=mean(buy)
support={'all_blocks_complete':len(allrows)==12 and all(r['status']=='BLOCK_COMPLETE' for r in allrows),
         'eligible_ge8':len(eligible)>=8,'years_ge3':len({r['period'][:4] for r in eligible})>=3,'pairs_ge72':total>=72}
direction={'positive_blocks_ge75pct':bool(d and positive/len(d)>=.75),'positive_weighted':weighted is not None and weighted>0,
           'positive_equal_block':equal is not None and equal>0,'positive_worst_loo':loo is not None and loo>0,
           'buy_follow_mean_positive':buy_mean is not None and buy_mean>0}
status='SUPPORT_INSUFFICIENT' if not all(support.values()) else 'PASS_MECHANISM_ONLY' if all(direction.values()) else 'NOT_QUALIFIED_DIRECTION'
def diagnostics(key,metric):
    v=[r[key][metric] for r in allrows if r[key][metric] is not None]
    return {'blocks':len(v),'equal_block':mean(v),'positive_blocks':sum(x>0 for x in v)}
intraday={}
for k in ('minute','half_hour'):
    v=[r['intraday'][k]['equal_day_delta'] for r in allrows if r['intraday'][k]['equal_day_delta'] is not None]
    intraday[k]={'blocks':len(v),'equal_block_delta':mean(v),'positive_blocks':sum(x>0 for x in v)}
strata={}
for s in ('-1','1'):
    v=[r['price_same_intraday_direction'][s]['delta'] for r in allrows if r['price_same_intraday_direction'][s]['delta'] is not None]
    strata[s]={'blocks':len(v),'equal_block_delta_bps':mean(v)}
res={'status':status,'support_gates':support,'direction_gates':direction,
     'completed_blocks':len(allrows),'qa_pass_days':sum(r['qa_pass_days'] for r in allrows),
     'eligible_blocks':len(eligible),'total_eligible_adjacent_days':total,'positive_blocks':positive,
     'weighted_delta':weighted,'equal_block_delta':equal,'worst_loo_delta':loo,'buy_follow_mean':buy_mean,
     'intraday_diagnostic':intraday,'price_diagnostic':{'gross_buy_minus_sell_bps':diagnostics('price_gross_bps','delta'),
        'gross_buy_mean_bps':diagnostics('price_gross_bps','buy_mean'),'gross_price_momentum_delta_bps':diagnostics('price_momentum_gross_bps','delta'),'same_intraday_return_sign':strata},
     'eligible_periods':[r['period'] for r in eligible],'block_results':allrows,'alpha_validated':False,
     'price_fill_validated':False,'raw_persisted':False}
Path('evidence').mkdir(exist_ok=True)
Path('evidence/gate.json').write_text(json.dumps(res,indent=2,allow_nan=False))
print('FIR_PERSIST_01_GATE',json.dumps({k:v for k,v in res.items() if k!='block_results'},allow_nan=False),flush=True)
