import hashlib,json
from pathlib import Path
import pandas as pd
p=Path('prioridqa');receipt=(p/'SHA256SUMS.txt').read_text().splitlines()
for fn in ('manifest.csv','gate.json'):
    h=[x.split()[0] for x in receipt if x.split()[-1] in ('./'+fn,fn)]
    assert len(h)==1 and hashlib.sha256((p/fn).read_bytes()).hexdigest()==h[0]
g=json.loads((p/'gate.json').read_text())
assert g['status']=='AUDIT_COMPLETE_INTERPRETATION_SUSPENDED' and g['venue_counts']=={'SH':8,'SZ':4}
d=pd.read_csv(p/'manifest.csv',dtype=str);assert len(d)==12 and d.code.nunique()==12
s=d[d.code.str.startswith('sz.')].copy()
assert len(s)==4 and set(s.period)=={'2023-APR','2024-JAN','2025-JAN','2026-APR'} and s.date.max()<='2026-09-24'
p=Path('plan');p.mkdir(exist_ok=True);s.to_csv(p/'manifest.csv',index=False)
