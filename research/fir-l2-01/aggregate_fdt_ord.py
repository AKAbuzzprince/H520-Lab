import json
from pathlib import Path
from fdt_ord_core import selftest,gate
selftest();rows=[]
for y in range(2023,2027):
    for m in ('JAN','APR','JUL'):
        b=f'{y}-{m}';p=Path('evidence')/b/'summary.json'
        if p.exists():
            r=json.loads(p.read_text());assert r['period']==b;rows.append(r)
g=gate(rows)
Path('evidence').mkdir(exist_ok=True)
Path('evidence/gate.json').write_text(json.dumps(g,indent=2,allow_nan=False))
print('FDT_ORD_01_GATE',json.dumps(g,allow_nan=False),flush=True)
