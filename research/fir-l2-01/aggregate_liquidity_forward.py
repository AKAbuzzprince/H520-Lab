import json
from pathlib import Path
periods=[f'{y}-{m}' for y in range(2023,2027) for m in ['FEB','MAY','AUG']]
rows=[]
for b in periods:
    p=Path('evidence')/b/'summary.json'
    if p.exists():
        r=json.loads(p.read_text());assert r['period']==b and not r['raw_persisted']
        rows.append(r)
eligible=[r for r in rows if r['days_with_pairs']>=2 and r['pairs']['n']>=10]
def mean(r):return r['pairs']['sum_delta_bps']/r['pairs']['n']
def summary(rs):
    n=sum(r['pairs']['n'] for r in rs)
    return {'n':n,'days':sum(r['days_with_pairs'] for r in rs),'delta_bps':sum(r['pairs']['sum_delta_bps'] for r in rs)/n if n else None,'thin_bps':sum(r['pairs']['sum_thin_bps'] for r in rs)/n if n else None,'thick_bps':sum(r['pairs']['sum_thick_bps'] for r in rs)/n if n else None,'win_rate':sum(r['pairs']['wins'] for r in rs)/n if n else None,'flow_ratio':sum(r['pairs']['sum_flow_ratio'] for r in rs)/n if n else None,'depth_ratio':sum(r['pairs']['sum_depth_ratio'] for r in rs)/n if n else None}
s=summary(eligible)
eq=sum(map(mean,eligible))/len(eligible) if eligible else None
pos=sum(mean(r)>0 for r in eligible)
loo=min((sum(mean(x) for x in eligible if x is not r)/(len(eligible)-1) for r in eligible),default=None) if len(eligible)>1 else None
sides={}
for side in ['-1','1']:
    v=[r['by_side'][side] for r in eligible];n=sum(x['n'] for x in v)
    sides[side]={'n':n,'delta_bps':sum(x['sum_delta_bps'] for x in v)/n if n else None,'thin_bps':sum(x['sum_thin_bps'] for x in v)/n if n else None}
gates={'all_blocks_complete':len(rows)==12,'eligible_ge8':len(eligible)>=8,'years_ge3':len({r['period'][:4] for r in eligible})>=3,'pairs_ge200':s['n']>=200,'positive_blocks_ge75pct':bool(eligible) and pos/len(eligible)>=.75,'positive_pooled':s['delta_bps'] is not None and s['delta_bps']>0,'positive_equal_block':eq is not None and eq>0,'positive_loo':loo is not None and loo>0,'positive_absolute_thin':s['thin_bps'] is not None and s['thin_bps']>0,'both_sides':all(x['n']>=50 and x['delta_bps']>0 and x['thin_bps']>0 for x in sides.values())}
o={'status':'PASS_FORWARD_RESPONSE_RESEARCH_ONLY' if all(gates.values()) else 'NOT_QUALIFIED','gates':gates,'completed_blocks':len(rows),'qa_pass_days':sum(r['qa_pass_days'] for r in rows),'eligible_blocks':len(eligible),'positive_blocks':pos,'pooled_eligible':s,'all_blocks_diagnostic':summary(rows),'equal_block_delta_bps':eq,'worst_leave_one_block_out_bps':loo,'by_side':sides,'block_results':[{'period':r['period'],'admitted':r in eligible,'days':r['days_with_pairs'],**r['pairs']} for r in rows],'original_pairs_all_blocks':sum(r['counts'].get('original_pairs',0) for r in rows),'missing_forward_pairs_all_blocks':sum(r['counts'].get('missing_forward_pairs',0) for r in rows),'current_delta_sum_bps_all_pairs':sum(r['counts'].get('current_delta_sum_bps_all_pairs',0) for r in rows),'alpha_validated':False,'raw_persisted':False}
Path('evidence/gate.json').write_text(json.dumps(o,indent=2));print('FIR_LIQ_03_GATE',json.dumps(o),flush=True)
