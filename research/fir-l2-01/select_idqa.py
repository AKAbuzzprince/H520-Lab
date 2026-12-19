import hashlib,json
from pathlib import Path
import pandas as pd
p=Path('priorord');receipt=(p/'SHA256SUMS.txt').read_text().splitlines()
for fn in ('manifest.csv','gate.json'):
    s=[x.split()[0] for x in receipt if x.split()[-1] in ('./'+fn,fn)]
    assert len(s)==1 and hashlib.sha256((p/fn).read_bytes()).hexdigest()==s[0]
gate=json.loads((p/'gate.json').read_text());assert gate['status']=='PASS_ID_LEVEL_MECHANISM_ONLY'
assert len(gate['block_results'])==12 and all(r['metrics']['novel_gross_share']==1.0 for r in gate['block_results'])
d=pd.read_csv(p/'manifest.csv',dtype=str)
assert len(d)==60 and d.code.nunique()==12 and d.period.nunique()==12
sel=d.sort_values(['period','date']).groupby('period',sort=True).head(1)
assert len(sel)==12 and sel.date.max()<='2026-09-24'
p=Path('plan');p.mkdir(exist_ok=True)
sel.to_csv(p/'manifest.csv',index=False)
