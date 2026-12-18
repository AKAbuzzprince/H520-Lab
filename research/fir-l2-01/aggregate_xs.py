import json
from pathlib import Path
from xs_core import selftest,evaluate
selftest();rows=[]
for y in range(2023,2027):
    for m in ('MAR','JUN','SEP'):
        b=f'{y}-{m}';p=Path('evidence')/b/'summary.json'
        if p.exists():
            r=json.loads(p.read_text());assert r['period']==b;rows.append(r)
gate=evaluate(rows)
Path('evidence').mkdir(exist_ok=True)
Path('evidence/gate.json').write_text(json.dumps(gate,indent=2,allow_nan=False))
print('FIR_XS_01_GATE',json.dumps(gate,allow_nan=False),flush=True)
