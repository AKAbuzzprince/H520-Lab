import csv,json
from pathlib import Path
rows=[]
m=Path('plan/manifest.csv')
periods=[r['period'] for r in csv.DictReader(m.open())] if m.exists() else []
for b in periods:
    p=Path('evidence')/b/'summary.json'
    if p.exists():
        r=json.loads(p.read_text());assert r['period']==b;rows.append(r)
v=[r for r in rows if r['status']=='AUDIT_COMPLETE']
n=sum(r['metrics']['qualified'] for r in v)
g={'status':'AUDIT_SUPPORT_INSUFFICIENT' if len(periods)!=4 or len(rows)!=4 or len(v)<3 else 'PASS_LIFECYCLE_FEASIBILITY_ONLY' if n>=3 else 'NOT_QUALIFIED_LIFECYCLE',
  'planned_days':len(periods),'completed_rows':len(rows),'valid_audit_days':len(v),'qualified_days':n,'block_results':rows,
  'snapshot_reconstruction_validated':False,'alpha_validated':False,'raw_persisted':False}
Path('evidence').mkdir(exist_ok=True);Path('evidence/gate.json').write_text(json.dumps(g,indent=2,allow_nan=False))
print('FDT_BOOKQA_01_GATE',json.dumps(g,allow_nan=False),flush=True)
