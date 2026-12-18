import json
from pathlib import Path
from collections import Counter
periods=[f'{y}-{m}' for y in range(2023,2027) for m in ['MAR','JUN','SEP']]
rows=[]
for b in periods:
    p=Path('evidence')/b/'summary.json'
    if p.exists():
        r=json.loads(p.read_text());assert r['period']==b and not r['raw_persisted']
        rows.append(r)
counts=Counter();sides={s:Counter() for s in ('B','S')}
for r in rows:
    counts.update(r['counts'])
    for s in sides:sides[s].update(r['by_side'][s])
blocks=[r for r in rows if all(r['by_side'][s].get('executed_intervals',0)>=10 for s in sides)]
sideout={}
for s,d in sides.items():
    n=d['executed_intervals']
    assert d['maintained_or_increased']+d['decreased']==n
    assert d['increased']+d['unchanged']==d['maintained_or_increased']
    sideout[s]={**d,'maintenance_rate':d['maintained_or_increased']/n if n else None,'mean_log_depth_ratio':d['sum_log_depth_ratio']/n if n else None}
gates={'all_blocks_complete':len(rows)==12,'qa_pass_days_ge18':sum(r['qa_pass_days'] for r in rows)>=18,'eligible_blocks_ge8':len(blocks)>=8,'years_ge3':len({r['period'][:4] for r in blocks})>=3,'total_executed_intervals_ge500':sum(d['executed_intervals'] for d in sides.values())>=500,'both_sides_ge100':all(d['executed_intervals']>=100 for d in sides.values())}
o={'status':'PASS_VISIBLE_DEPTH_DATA_GATE_ONLY' if all(gates.values()) else 'INSUFFICIENT_DATA_SUPPORT','gates':gates,'completed_blocks':len(rows),'qa_pass_days':sum(r['qa_pass_days'] for r in rows),'eligible_blocks':len(blocks),'counts':dict(counts),'by_side':sideout,'block_diagnostics':[{'period':r['period'],'qa_pass_days':r['qa_pass_days'],'counts':r['counts'],'by_side':r['by_side']} for r in rows],'actual_order_replenishment_identified':False,'price_prediction_tested':False,'alpha_validated':False,'raw_persisted':False}
Path('evidence/gate.json').write_text(json.dumps(o,indent=2));print('FIR_RES_GATE',json.dumps(o),flush=True)
