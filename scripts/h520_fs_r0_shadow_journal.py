"""FS-R0 local operational journal; no provider, broker or scoring calls.
Records contemporaneous observations only. Not formal B02 prospective data.
An append-only hash chain detects accidental edits, not trusted timestamp proof.
No retroactive records, historical fetch, live orders or account activation.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from decimal import Decimal, ROUND_HALF_UP

CST=dt.timezone(dt.timedelta(hours=8))
START=dt.date(2026,12,10)
END=dt.date(2027,6,30)
CODE=re.compile(r'(sh[.]60[0135]|sz[.]00[0-3])[0-9]{3}')
KINDS={'CLOSE_HOLD','CLOSE_PLAN','PREOPEN_CHECK','OPEN_OBSERVATION','CLOSE_OBSERVATION'}
SLEEVES=('F60','SHALLOW')
ZERO='0'*64

def canonical(obj):
    return json.dumps(obj,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()
def digest(obj):
    return hashlib.sha256(canonical(obj)).hexdigest()
def D(x):
    v=Decimal(str(x))
    if not v.is_finite():raise ValueError('nonfinite value')
    return v
def limit_price(close):
    x=D(close)
    if x<=0:raise ValueError('invalid raw close')
    return (x*D('1.10')).quantize(D('.01'),rounding=ROUND_HALF_UP)
def fee(value,side):
    v=D(value)
    if v<0 or side not in ('buy','sell'):raise ValueError('fee input')
    return max(max(D(5),v*D('.0003'))+v*(D('.00001')+D('.0005')+(D('.0005') if side=='sell' else D(0))),v*D('.005'))
def quantity(cash,cap):
    b,p=D(cash),D(cap)
    if b<0 or p<=0:raise ValueError('invalid budget')
    lots=int(b//(p*100))
    while lots and p*lots*100+fee(p*lots*100,'buy')>b:lots-=1
    return lots*100
def balance(cf,cs,pf,ps,held_f,held_s):
    cf,cs,pf,ps=map(D,(cf,cs,pf,ps))
    if min(cf,cs,pf,ps)<0:raise ValueError('negative book value')
    d=D(0)
    if not (held_f and held_s):
        d=max(-cf,min(cs,(cs+ps-cf-pf)/2))
    assert cf+d>=0 and cs-d>=0
    assert cf+cs==(cf+d)+(cs-d)
    return d

def validate_payload(p,now):
    if now.tzinfo is None:raise ValueError('timezone required')
    now=now.astimezone(CST)
    if not START<=now.date()<=END:raise ValueError('outside observation window')
    if p.get('date')!=now.date().isoformat():raise ValueError('only same-day observation; no backfill')
    if p.get('kind') not in KINDS:raise ValueError('unknown event')
    if p.get('source') not in ('MANUAL_OBSERVATION','SYNTHETIC_TEST'):raise ValueError('source')
    if p.get('formal_prospective_credit') is not False or p.get('live_order') is not False:
        raise ValueError('must explicitly disable formal admission and live orders')
    if p.get('source')=='SYNTHETIC_TEST':raise ValueError('synthetic records cannot enter private operational ledger')
    kind=p['kind']
    if kind.startswith('CLOSE_') and now.hour<15:raise ValueError('close not yet known')
    if kind=='PREOPEN_CHECK' and not (dt.time(9,15)<=now.time()<dt.time(9,20)):
        raise ValueError('preopen observation clock')
    if kind=='OPEN_OBSERVATION' and now.time()<dt.time(9,30):
        raise ValueError('opening observation clock')
    if kind=='CLOSE_HOLD':
        if p.get('reason') not in ('DATA_NOT_READY','ARCHIVE_NOT_ADMITTED','WARMUP_INCOMPLETE','MISSING_CANDIDATES','NO_VERIFIABLE_PLAN','NON_TRADING_DAY'):
            raise ValueError('hold reason')
        if any(k in p for k in ('orders','fills','return','nav','pnl')):raise ValueError('hold cannot imply a trade or return')
    elif kind=='CLOSE_PLAN':
        # Planning is deliberately separate from automatic selection/admission.
        # Only supplied contemporary intent may be recorded; no lookback requested.
        if p.get('basis')!='MANUAL_UNVERIFIED_INTENT':raise ValueError('manual intent only')
        if not isinstance(p.get('orders'),list) or len(p['orders'])>2:raise ValueError('orders')
        seen=set()
        for o in p['orders']:
            if o['sleeve'] not in SLEEVES or o['sleeve'] in seen or not CODE.fullmatch(o['code']):raise ValueError('sleeve/code')
            seen.add(o['sleeve'])
            if o.get('side')!='BUY':raise ValueError('new entry plan only')
            if not isinstance(o['qty'],int) or isinstance(o['qty'],bool) or o['qty']<=0 or o['qty']%100:raise ValueError('lot')
            if D(o['limit'])!=limit_price(o['raw_close']) or o['qty']!=quantity(o['budget'],o['limit']):raise ValueError('frozen sizing mismatch')
        if not p['orders']:raise ValueError('use CLOSE_HOLD for no verifiable plan')
    else:
        if p.get('status') not in ('OBSERVED_ONLY','UNKNOWN','BLOCKED','NOT_SUBMITTED','QUOTE_ONLY'):
            raise ValueError('no simulated fill claim from a quote')
        if not isinstance(p.get('note'),str) or not p['note'].strip():raise ValueError('observation note')
        if any(k in p for k in ('fills','return','nav','pnl')):raise ValueError('no unverified fills or returns')
    return True

def root(path):
    p=Path(path).expanduser().resolve()
    if any((q/'.git').exists() for q in (p,*p.parents)):raise ValueError('outside Git only')
    p.mkdir(parents=True,mode=0o700,exist_ok=True)
    if os.name=='posix' and p.stat().st_mode&0o077:raise ValueError('chmod 700 required')
    return p
def audit(p):
    prev=ZERO;count=0;seen=set();last=None
    for f in sorted(p.glob('*.json')):
        if f.is_symlink() or not re.fullmatch(r'\d{8}\.json',f.name):raise ValueError('unexpected ledger file')
        r=json.loads(f.read_bytes())
        if r['seq']!=count+1 or f.name!=f"{r['seq']:08d}.json" or r['previous_sha256']!=prev:raise ValueError('broken sequence')
        data={k:v for k,v in r.items() if k!='sha256'}
        if r['sha256']!=digest(data):raise ValueError('hash mismatch')
        now=dt.datetime.fromisoformat(r['recorded_at'])
        validate_payload(r['payload'],now)
        if last is not None and now<last:raise ValueError('timestamp reversal')
        key=(r['payload']['date'],r['payload']['kind'])
        if key in seen:raise ValueError('duplicate session event')
        seen.add(key);last=now;prev=r['sha256'];count+=1
    return {'records':count,'head_sha256':prev,'seen':seen,'last_timestamp':last}
def append(p,payload,now):
    validate_payload(payload,now)
    # Exclusive lock; process crash leaves lock requiring manual audit before removal.
    lock=p/'.append.lock'
    fd=os.open(lock,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
    os.close(fd)
    try:
        a=audit(p)
        key=(payload['date'],payload['kind'])
        if key in a['seen']:raise ValueError('duplicate session event')
        if a['last_timestamp'] is not None and now<a['last_timestamp']:raise ValueError('timestamp reversal')
        rec={'seq':a['records']+1,'previous_sha256':a['head_sha256'],'recorded_at':now.isoformat(),'payload':payload}
        rec['sha256']=digest(rec)
        fd,name=tempfile.mkstemp(prefix='.record-',dir=p)
        try:
            with os.fdopen(fd,'wb') as f:
                f.write(canonical(rec));f.flush();os.fsync(f.fileno())
            os.link(name,p/f"{rec['seq']:08d}.json")
        finally:os.unlink(name)
        return rec['sha256']
    finally:lock.unlink()
def summary(p):
    a=audit(p)
    return {'status':'OPERATIONAL_JOURNAL_ONLY','records':a['records'],'head_sha256':a['head_sha256'],'formal_prospective_credit':False,'admitted_warmup_sessions':0,'strategy_scoring':False,'live_orders':False,'performance_available':False}

class Tests(unittest.TestCase):
    def setUp(self):
        self.now=dt.datetime(2026,12,15,16,tzinfo=CST)
        self.hold={'date':'2026-12-15','kind':'CLOSE_HOLD','source':'MANUAL_OBSERVATION','formal_prospective_credit':False,'live_order':False,'reason':'WARMUP_INCOMPLETE'}
    def test_lots(self):
        self.assertEqual(limit_price('10'),D('11.00'))
        self.assertEqual(quantity(10000,11),900)
        self.assertEqual(quantity(1000,10),0)
    def test_balance(self):
        self.assertEqual(balance(12000,1000,0,7000,False,True),D(-2000))
        self.assertEqual(balance(12000,1000,1,7000,True,True),D(0))
        self.assertEqual(balance(0,1000,15000,0,True,False),D(0))
    def test_backfill(self):
        with self.assertRaises(ValueError):validate_payload(self.hold,self.now+dt.timedelta(days=1))
    def test_no_fake_returns(self):
        with self.assertRaises(ValueError):validate_payload(dict(self.hold,nav=20000),self.now)
    def test_manual_intent(self):
        p=dict(self.hold,kind='CLOSE_PLAN',basis='MANUAL_UNVERIFIED_INTENT',orders=[dict(sleeve='F60',code='sh.600001',side='BUY',qty=900,raw_close='10',limit='11',budget='10000')])
        self.assertTrue(validate_payload(p,self.now))
        p['orders'][0]['qty']=1000
        with self.assertRaises(ValueError):validate_payload(p,self.now)
    def test_chain(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)
            append(p,self.hold,self.now)
            self.assertEqual(summary(p)['records'],1)
            with self.assertRaises(ValueError):append(p,self.hold,self.now)
            append(p,dict(self.hold,date='2026-12-16'),self.now+dt.timedelta(days=1))
            self.assertEqual(summary(p)['records'],2)
            f=p/'00000001.json'
            r=json.loads(f.read_bytes());r['payload']['reason']='DATA_NOT_READY';f.write_bytes(canonical(r))
            with self.assertRaises(ValueError):audit(p)
    def test_synthetic_rejected(self):
        with self.assertRaises(ValueError):validate_payload(dict(self.hold,source='SYNTHETIC_TEST'),self.now)

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--self-test',action='store_true')
    ap.add_argument('--archive')
    ap.add_argument('--record',type=Path,help='same-day observation JSON')
    a=ap.parse_args()
    if a.self_test:
        result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Tests))
        raise SystemExit(0 if result.wasSuccessful() else 1)
    if not a.archive:ap.error('--archive required')
    p=root(a.archive)
    if a.record:append(p,json.loads(a.record.read_bytes()),dt.datetime.now(CST))
    print(json.dumps(summary(p),ensure_ascii=False,indent=2))
if __name__=='__main__':main()
