import json
from pathlib import Path
from collections import Counter
import numpy as np
rows=[]
for y in range(2023,2027):
    for m in ('JAN','APR','JUL'):
        b=f'{y}-{m}';p=Path('evidence')/b/'summary.json'
        if p.exists():
            r=json.loads(p.read_text());assert r['period']==b;rows.append(r)
v=[r for r in rows if r['status']=='AUDIT_COMPLETE']
counts=Counter(r['venue'] for r in v)
out={}
for ex in ('SH','SZ'):
    a=[r for r in v if r['venue']==ex]
    for s in ('B','S'):
        for type in ('active','passive'):
            z=[r['metrics'][s][type] for r in a if r['metrics'][s][type] is not None]
            out[f'{ex}_{s}_{type}']={'n_days':len(z),'mean_prior_reference_notional_share':float(np.mean([x['prior_minute_reference_notional_share'] for x in z])) if z else None,
                'days_with_prior_reference':sum(x['prior_minute_reference_notional_share']>0 for x in z),
                'mean_equal_trade_id_notional_share':float(np.mean([x['equal_trade_id_notional_share'] for x in z])) if z else None,
                'mean_order_id_match':float(np.mean([x['order_id']['match'] for x in z])) if z else None,
                'mean_ex_order_id_match':float(np.mean([x['ex_order_id']['match'] for x in z])) if z else None}
g={'status':'AUDIT_COMPLETE_INTERPRETATION_SUSPENDED' if len(rows)==12 and len(v)>=8 and counts['SH']>=2 and counts['SZ']>=2 else 'AUDIT_SUPPORT_INSUFFICIENT',
   'completed_rows':len(rows),'valid_days':len(v),'venue_counts':dict(counts),'summary':out,'block_results':rows,'alpha_validated':False,'investor_identity_established':False,'raw_persisted':False}
Path('evidence').mkdir(exist_ok=True)
Path('evidence/gate.json').write_text(json.dumps(g,indent=2,allow_nan=False))
print('FDT_IDQA_01_GATE',json.dumps(g,allow_nan=False),flush=True)
