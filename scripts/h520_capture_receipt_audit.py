"""Offline inspection of new-data-only local capture receipts.
No provider calls, strategy scoring, raw-data upload, or prospective admission.
Prints aggregate capture QA only; caller's local archive remains unchanged.
"""
import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path
import re
import tempfile
import unittest

START=dt.date(2026,12,10)
END=dt.date(2027,6,30)
PAT=re.compile(r'(sz[.]00[0-3]|sh[.]60[0135])[0-9]{3}')
CST=dt.timezone(dt.timedelta(hours=8))
BENCH=('sh.000852','sh.000905')
def digest(data): return hashlib.sha256(data).hexdigest()
def local_stamp(s):
    t=dt.datetime.fromisoformat(s)
    if t.tzinfo is None or t.utcoffset() is None: raise ValueError('naive timestamp')
    return t.astimezone(CST)
def rows(p,key):
    v=p[key]
    if not isinstance(v['fields'],list) or not isinstance(v['rows'],list):raise ValueError('payload schema')
    if len(set(v['fields']))!=len(v['fields']):raise ValueError('duplicate fields')
    if any(set(row)!=set(v['fields']) for row in v['rows']):raise ValueError('row fields')
    return v['rows']
def inspect_file(path):
    raw=path.read_bytes()
    b=json.loads(raw)
    day=dt.date.fromisoformat(b['target_date'])
    if path.name!=day.isoformat()+'.json' or not START<=day<=END:raise ValueError('date boundary')
    if b['source']!='BaoStock 0.9.4' or b['status']!='raw_captured_not_admitted':raise ValueError('capture status')
    if b['prospective_credit'] is not False or b['sample_role']!='unclassified_pending_admission':raise ValueError('unexpected role')
    a=local_stamp(b['started_at']);z=local_stamp(b['observed_at'])
    if a.date()!=day or z.date()!=day or a.hour<20 or z<a:raise ValueError('capture timestamp')
    p=b['payloads'];d=day.isoformat()
    c=rows(p,'calendar')
    if len(c)!=1 or c[0]['calendar_date']!=d or c[0]['is_trading_day']!='1':raise ValueError('calendar row')
    roster=rows(p,'roster')
    ids=[v['code'] for v in roster if PAT.fullmatch(v['code'])]
    bars=rows(p,'daily_bars')
    bar_ids=[v['code'] for v in bars if PAT.fullmatch(v['code'])]
    if len(ids)<2500 or len(ids)!=len(set(ids)) or len(bar_ids)!=len(set(bar_ids)) or set(ids)!=set(bar_ids):raise ValueError('roster mismatch')
    if not bars or any(v['date']!=d or str(v['adjustflag'])!='3' for v in bars):raise ValueError('bar scope')
    if any(v['dividOperateDate']!=d for v in rows(p,'daily_factors')):raise ValueError('factor scope')
    for code in BENCH:
        q=rows(p,code)
        if len(q)!=1 or q[0]['date']!=d or q[0]['code']!=code:raise ValueError('benchmark scope')
    return {'date':d,'capture_sha256':digest(raw),'mainboard_rows':len(ids),'status':'RAW_QA_ONLY','prospective_credit':False}
def audit(root):
    p=Path(root).expanduser().resolve()
    if not p.is_dir():raise ValueError('archive directory not found')
    if any((q/'.git').exists() for q in (p,*p.parents)):raise ValueError('not a private archive location')
    good=[];bad=[];failures=0;unclassified=0
    for f in sorted(p.glob('*.json')):
        if f.is_symlink():
            bad.append({'file':f.name,'reason':'symlink refused'});continue
        if '.failed.' in f.name:
            failures+=1;continue
        if not re.fullmatch(r'\d{4}-\d{2}-\d{2}\.json',f.name):
            unclassified+=1;continue
        try:good.append(inspect_file(f))
        except Exception as e:bad.append({'file':f.name,'reason':type(e).__name__})
    return {'status':'OFFLINE_RAW_QA_ONLY','raw_qa_pass_days':len(good),'failed_capture_files':failures,'invalid_files':bad,'unclassified_files':unclassified,'receipts':good,'admitted_warmup_sessions':0,'prospective_scoring':False,'market_requests':0,'limitations':['same-provider roster only','no external timestamp attestation or identity/factor continuity certification','no official missing-session reconciliation','no strategy execution parity','hash is a current digest, not proof of capture-time immutability']}
def fixture():
    d='2026-12-10'
    ids=['sz.%06d'%i for i in range(1,2501)]
    def pack(fields,rs):return {'fields':fields,'rows':[dict(zip(fields,v)) for v in rs]}
    p={'calendar':pack(['calendar_date','is_trading_day'],[[d,'1']]),
       'roster':pack(['code'],[[x] for x in ids]),
       'daily_bars':pack(['date','code','adjustflag'],[[d,x,'3'] for x in ids]),
       'daily_factors':pack(['dividOperateDate'],[])}
    for x in BENCH:p[x]=pack(['date','code'],[[d,x]])
    return {'target_date':d,'source':'BaoStock 0.9.4','started_at':d+'T20:00:00+08:00','observed_at':d+'T12:01:00+00:00','status':'raw_captured_not_admitted','payloads':p,'sample_role':'unclassified_pending_admission','prospective_credit':False}
class Tests(unittest.TestCase):
    def test_valid_and_nonadmission(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'2026-12-10.json';p.write_text(json.dumps(fixture()))
            a=audit(tmp)
            self.assertEqual(a['raw_qa_pass_days'],1)
            self.assertEqual(a['admitted_warmup_sessions'],0)
    def test_reject_changed_date_and_role(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'2026-12-10.json';b=fixture()
            for key,val in [('observed_at','2026-12-11T12:01:00+00:00'),('prospective_credit',True)]:
                z=dict(b);z[key]=val;p.write_text(json.dumps(z))
                self.assertEqual(audit(tmp)['raw_qa_pass_days'],0)
    def test_reject_duplicate_and_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'2026-12-10.json';b=fixture()
            for change in ('duplicate','missing'):
                b=fixture();rs=b['payloads']['daily_bars']['rows']
                if change=='duplicate':rs.append(dict(rs[0]))
                else:rs.pop()
                p.write_text(json.dumps(b))
                self.assertEqual(audit(tmp)['raw_qa_pass_days'],0)
    def test_failed_receipts_not_credit(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp)/'2026-12-10.failed.x.json').write_text('{}')
            a=audit(tmp);self.assertEqual(a['failed_capture_files'],1)
            self.assertEqual(a['admitted_warmup_sessions'],0)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--archive');p.add_argument('--self-test',action='store_true')
    a=p.parse_args()
    if a.self_test:unittest.main(argv=['audit'],verbosity=2)
    elif a.archive:print(json.dumps(audit(a.archive),ensure_ascii=False,indent=2))
    else:p.error('--archive or --self-test required')
