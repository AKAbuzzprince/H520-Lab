"""FIR-TICK-02: deterministic, outcome-blind selection, past-only ADV selection; three target dates."""
import datetime as dt, hashlib,json
from pathlib import Path
import duckdb,numpy as np,pandas as pd
MA=Path('MA/dev.parquet')
with MA.open('rb') as f:assert hashlib.file_digest(f,'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
con=duckdb.connect()
dates=[str(x[0])[:10] for x in con.execute("select distinct d from read_parquet(?) where d between '2022-10-01' and '2026-09-24' order by d",[str(MA)]).fetchall()]
old=pd.read_csv('prior/manifest.csv',dtype=str)
assert len(old)==300 and old.code.nunique()==12
receipt=Path('prior/SHA256SUMS.txt').read_text().splitlines()
expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./manifest.csv','manifest.csv')]
assert len(expected)==1
assert hashlib.sha256(Path('prior/manifest.csv').read_bytes()).hexdigest()==expected[0]
new=pd.read_csv('prior05/manifest.csv',dtype=str)
assert len(new)==300 and new.code.nunique()==12
receipt=Path('prior05/SHA256SUMS.txt').read_text().splitlines()
expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./manifest.csv','manifest.csv')]
assert len(expected)==1 and hashlib.sha256(Path('prior05/manifest.csv').read_bytes()).hexdigest()==expected[0]
liq01=pd.read_csv('priorliq01/manifest.csv',dtype=str)
assert len(liq01)==60 and liq01.code.nunique()==12
receipt=Path('priorliq01/SHA256SUMS.txt').read_text().splitlines()
expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./manifest.csv','manifest.csv')]
assert len(expected)==1 and hashlib.sha256(Path('priorliq01/manifest.csv').read_bytes()).hexdigest()==expected[0]
liq02=pd.read_csv('priorliq02/manifest.csv',dtype=str)
assert len(liq02)==60 and liq02.code.nunique()==12
receipt=Path('priorliq02/SHA256SUMS.txt').read_text().splitlines()
expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./manifest.csv','manifest.csv')]
assert len(expected)==1 and hashlib.sha256(Path('priorliq02/manifest.csv').read_bytes()).hexdigest()==expected[0]
liq03=pd.read_csv('priorliq03/manifest.csv',dtype=str)
assert len(liq03)==60 and liq03.code.nunique()==12
receipt=Path('priorliq03/SHA256SUMS.txt').read_text().splitlines()
expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./manifest.csv','manifest.csv')]
assert len(expected)==1 and hashlib.sha256(Path('priorliq03/manifest.csv').read_bytes()).hexdigest()==expected[0]
res01=pd.read_csv('priorres01/manifest.csv',dtype=str)
assert len(res01)==24 and res01.code.nunique()==12
receipt=Path('priorres01/SHA256SUMS.txt').read_text().splitlines()
expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./manifest.csv','manifest.csv')]
assert len(expected)==1 and hashlib.sha256(Path('priorres01/manifest.csv').read_bytes()).hexdigest()==expected[0]
res02=pd.read_csv('priorres02/manifest.csv',dtype=str)
assert len(res02)==120 and res02.code.nunique()==12
receipt=Path('priorres02/SHA256SUMS.txt').read_text().splitlines()
expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./manifest.csv','manifest.csv')]
assert len(expected)==1 and hashlib.sha256(Path('priorres02/manifest.csv').read_bytes()).hexdigest()==expected[0]
p01=pd.read_csv('priorpersist01/manifest.csv',dtype=str)
assert len(p01)==120 and p01.code.nunique()==12
receipt=Path('priorpersist01/SHA256SUMS.txt').read_text().splitlines()
expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./manifest.csv','manifest.csv')]
assert len(expected)==1 and hashlib.sha256(Path('priorpersist01/manifest.csv').read_bytes()).hexdigest()==expected[0]
p02path=Path('priorpersist02')
receipt=(p02path/'SHA256SUMS.txt').read_text().splitlines()
for fn in ('manifest.csv','gate.json'):
    expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./'+fn,fn)]
    assert len(expected)==1 and hashlib.sha256((p02path/fn).read_bytes()).hexdigest()==expected[0]
assert json.loads((p02path/'gate.json').read_text())['status']=='PASS_MECHANISM_ONLY', 'STAGE1_NOT_QUALIFIED'
p02=pd.read_csv(p02path/'manifest.csv',dtype=str)
assert len(p02)==60 and p02.code.nunique()==12
turnpath=Path('priorturn01')
receipt=(turnpath/'SHA256SUMS.txt').read_text().splitlines()
for fn in ('manifest.csv','gate.json'):
    expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./'+fn,fn)]
    assert len(expected)==1 and hashlib.sha256((turnpath/fn).read_bytes()).hexdigest()==expected[0]
assert json.loads((turnpath/'gate.json').read_text())['status']=='NOT_QUALIFIED_DIRECTION'
turn01=pd.read_csv(turnpath/'manifest.csv',dtype=str)
assert len(turn01)==60 and turn01.code.nunique()==12
leadpath=Path('priorlead01')
receipt=(leadpath/'SHA256SUMS.txt').read_text().splitlines()
for fn in ('manifest.csv','gate.json'):
    expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./'+fn,fn)]
    assert len(expected)==1 and hashlib.sha256((leadpath/fn).read_bytes()).hexdigest()==expected[0]
assert json.loads((leadpath/'gate.json').read_text())['status']=='SUPPORT_INSUFFICIENT'
lead01=pd.read_csv(leadpath/'manifest.csv',dtype=str)
assert len(lead01)==60 and lead01.code.nunique()==12
obspath=Path('priorobs01')
receipt=(obspath/'SHA256SUMS.txt').read_text().splitlines()
for fn in ('manifest.csv','gate.json'):
    expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./'+fn,fn)]
    assert len(expected)==1 and hashlib.sha256((obspath/fn).read_bytes()).hexdigest()==expected[0]
assert json.loads((obspath/'gate.json').read_text())['status']=='NOT_QUALIFIED_MEASUREMENT'
obs01=pd.read_csv(obspath/'manifest.csv',dtype=str)
assert len(obs01)==36 and obs01.code.nunique()==12
tickpath=Path('priortick01')
receipt=(tickpath/'SHA256SUMS.txt').read_text().splitlines()
for fn in ('manifest.csv','gate.json'):
    expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./'+fn,fn)]
    assert len(expected)==1 and hashlib.sha256((tickpath/fn).read_bytes()).hexdigest()==expected[0]
assert json.loads((tickpath/'gate.json').read_text())['status']=='PASS_MEASUREMENT_ONLY'
tick01=pd.read_csv(tickpath/'manifest.csv',dtype=str)
assert len(tick01)==36 and tick01.code.nunique()==12
planned=[];chosen=set(tick01.code)|set(obs01.code)|set(lead01.code)|set(turn01.code)|set(p02.code)|set(p01.code)|set(res02.code)|set(old.code)|set(new.code)|set(liq01.code)|set(liq02.code)|set(liq03.code)|set(res01.code)|{'sz.002233','sh.603790','sh.600970','sh.601616','sh.603005','sh.605399','sz.001306','sz.002131','sz.002267','sz.002773','sh.600326','sh.600327','sh.600826','sh.601600','sh.601606','sh.603506','sz.002004','sz.002507'}
assert len(chosen)==174

# Verify the failed replication artifact; do not re-use its securities or tune it.
tick2path=Path('priortick02')
receipt=(tick2path/'SHA256SUMS.txt').read_text().splitlines()
for fn in ('manifest.csv','gate.json'):
    expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./'+fn,fn)]
    assert len(expected)==1 and hashlib.sha256((tick2path/fn).read_bytes()).hexdigest()==expected[0]
assert json.loads((tick2path/'gate.json').read_text())['status']=='NOT_QUALIFIED_MEASUREMENT'
tick02=pd.read_csv(tick2path/'manifest.csv',dtype=str)
assert len(tick02)==36 and tick02.code.nunique()==12
chosen.update(tick02.code)
assert len(chosen)==186

# Reserve the full XS-01 selection, irrespective of its outcome; no inspected XS measurements.
xspath=Path('priorxs')
receipt=(xspath/'SHA256SUMS.txt').read_text().splitlines()
expected=[x.split()[0] for x in receipt if x.split()[-1] in ('./manifest.csv','manifest.csv')]
assert len(expected)==1 and hashlib.sha256((xspath/'manifest.csv').read_bytes()).hexdigest()==expected[0]
xs=pd.read_csv(xspath/'manifest.csv',dtype=str)
assert len(xs)==144 and xs.code.nunique()==144 and not (set(xs.code)&chosen)
chosen.update(xs.code)
assert len(chosen)==330

# Verify provenance and diagnostic qualifier, not use effect sizes to select.
p=Path('priorord');receipt=(p/'SHA256SUMS.txt').read_text().splitlines()
for fn in ('manifest.csv','gate.json'):
    s=[x.split()[0] for x in receipt if x.split()[-1] in ('./'+fn,fn)]
    assert len(s)==1 and hashlib.sha256((p/fn).read_bytes()).hexdigest()==s[0]
assert json.loads((p/'gate.json').read_text())['status']=='PASS_ID_LEVEL_MECHANISM_ONLY'
ord1=pd.read_csv(p/'manifest.csv',dtype=str);assert len(ord1)==60 and ord1.code.nunique()==12 and not set(ord1.code)&chosen
chosen.update(ord1.code);assert len(chosen)==342
p=Path('prioridqa');receipt=(p/'SHA256SUMS.txt').read_text().splitlines()
for fn in ('manifest.csv','gate.json'):
    s=[x.split()[0] for x in receipt if x.split()[-1] in ('./'+fn,fn)]
    assert len(s)==1 and hashlib.sha256((p/fn).read_bytes()).hexdigest()==s[0]
assert json.loads((p/'gate.json').read_text())['status']=='AUDIT_COMPLETE_INTERPRETATION_SUSPENDED'
idqa=pd.read_csv(p/'manifest.csv',dtype=str);assert len(idqa)==12 and set(idqa.code)==set(ord1.code)
for y in range(2023,2027):
 for m,tag in [(2,'FEB'),(5,'MAY'),(8,'AUG')]:
    anchor=f'{y}-{m:02d}-01';j=int(np.searchsorted(dates,anchor))
    assert j>=20 and j+10<=len(dates) and dates[j][:7]==anchor[:7] and dates[j+9]<='2026-09-24'
    hist=dates[j-20:j];target=dates[j:j+10];block=f'{y}-{tag}'
    p=con.execute("""select code,avg(amt) adv from read_parquet(?) where d between ? and ?
    and ts=1 and st=0 and op>0 and cl>0 and pc>0 and hi>=greatest(op,cl) and lo<=least(op,cl) and lo>0 and vol>0 and amt>0 and tr>=0 and tr<=100 and fac>0
    and regexp_full_match(code,'(sz[.]00[0-3]|sh[.]60[0135])[0-9]{3}') group by code having count(*)=20 order by adv,code""",[str(MA),hist[0],hist[-1]]).df()
    assert len(p)>1000 and p.code.is_unique
    q=((y-2023)*3+{2:0,5:1,8:2}[m])%4+1
    g=p.iloc[np.array_split(np.arange(len(p)),4)[q-1]]
    eligible=[c for c in g.code if c not in chosen]
    code=min(eligible,key=lambda c:hashlib.sha256(('FDT_BRD_01:'+block+':'+c).encode()).hexdigest());chosen.add(code)
    for d in target:planned.append({'period':block,'quartile':q,'code':code,'date':d,'role':'TARGET'})
assert len(planned)==120 and len(chosen)==354
p=Path('plan');p.mkdir(exist_ok=True)
pd.DataFrame(planned).to_csv(p/'manifest.csv',index=False)
