import json
from pathlib import Path
from collections import Counter
periods=[f'{y}-{m}' for y in range(2023,2027) for m in ['JAN','APR','JUL']]
rows=[]
for b in periods:
    p=Path('evidence')/b/'summary.json'
    if p.exists():
        r=json.loads(p.read_text());assert r['period']==b and not r['raw_persisted']
        rows.append(r)
eligible=[r for r in rows if r['days_with_pairs']>=2 and r['pairs']['n']>=10]
def summary(rs,side=None):
    d=Counter()
    for r in rs:d.update(r['pairs'] if side is None else r['by_side'][str(side)])
    n=d['n']
    return {'n':n,'delta_bps':d['sum_delta_bps']/n if n else None,'maintained_bps':d['sum_maintained_bps']/n if n else None,'depleted_bps':d['sum_depleted_bps']/n if n else None,'strict_win_rate':d['strict_wins']/n if n else None,'prior_flow_ratio':d['sum_prior_flow_ratio']/n if n else None,'depth_ratio':d['sum_depth_ratio']/n if n else None,'follow_flow_ratio':d['sum_follow_flow_ratio']/n if n else None}
def mean(r):return r['pairs']['sum_delta_bps']/r['pairs']['n']
s=summary(eligible);eq=sum(map(mean,eligible))/len(eligible) if eligible else None
pos=sum(mean(r)>0 for r in eligible)
loo=min((sum(mean(x) for x in eligible if x is not r)/(len(eligible)-1) for r in eligible),default=None) if len(eligible)>1 else None
sides={str(side):summary(eligible,side) for side in [-1,1]}
gates={'all_blocks_complete':len(rows)==12,'eligible_ge8':len(eligible)>=8,'years_ge3':len({r['period'][:4] for r in eligible})>=3,'pairs_ge200':s['n']>=200,'positive_blocks_ge75pct':bool(eligible) and pos/len(eligible)>=.75,'positive_pooled':s['delta_bps'] is not None and s['delta_bps']>0,'positive_equal_block':eq is not None and eq>0,'positive_loo':loo is not None and loo>0,'both_sides':all(v['n']>=50 and v['delta_bps']>0 for v in sides.values())}
o={'status':'PASS_PRESSURE_MATCHED_ABSORPTION_PILOT_ONLY' if all(gates.values()) else 'NOT_QUALIFIED','gates':gates,'completed_blocks':len(rows),'qa_pass_days':sum(r['qa_pass_days'] for r in rows),'eligible_blocks':len(eligible),'positive_blocks':pos,'pooled_eligible':s,'all_blocks_diagnostic':summary(rows),'equal_block_delta_bps':eq,'worst_leave_one_block_out_bps':loo,'by_side':sides,'block_results':[{'period':r['period'],'admitted':r in eligible,'days':r['days_with_pairs'],'counts':r['counts'],**r['pairs']} for r in rows],'actual_order_replenishment_identified':False,'alpha_validated':False,'raw_persisted':False}
Path('evidence/gate.json').write_text(json.dumps(o,indent=2));print('FIR_RES_02_GATE',json.dumps(o),flush=True)
