"""Fail-closed local scheduler adapter for H520 raw capture, NOT admission.
Invoke --tick periodically on a private persistent machine. No backfill or upload.
Clock is Beijing time regardless of host timezone. --self-test uses synthetic fixtures only.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from importlib.metadata import version, PackageNotFoundError
from h520_capture_receipt_audit import START, END, CST, inspect_file
from h520_capture_local import local_dir, save_once

MAX_ATTEMPTS = 3
TIMEOUT_SECONDS = 240
def eligible(now):
    now = now.astimezone(CST)
    return START <= now.date() <= END and now.weekday() < 5 and (now.hour, now.minute) >= (20, 15)

def emit(d):
    print(json.dumps(d, ensure_ascii=False, sort_keys=True, allow_nan=False), flush=True)

def private_state(root):
    p = root / '.scheduler'
    if p.is_symlink():
        raise ValueError('scheduler path is symlink')
    p.mkdir(mode=0o700, exist_ok=True)
    if os.name == 'posix' and p.stat().st_mode & 0o077:
        raise ValueError('scheduler directory must be private')
    return p

def receipt_once(state, key, payload):
    # Same atomic no-overwrite primitive as raw captures; only aggregate local receipts.
    return save_once(state, key, payload)

def existing(root, day):
    p = root / (day + '.json')
    if p.is_symlink():
        return {'status':'HOLD_SYMLINK'}
    if not p.exists():
        return None
    try:
        q = inspect_file(p)
        return {'status':'ALREADY_CAPTURED_RAW_QA_ONLY', 'sha256':q['capture_sha256'], 'mainboard_rows':q['mainboard_rows']}
    except Exception as e:
        return {'status':'HOLD_EXISTING_INVALID', 'error_type':type(e).__name__}

def run_tick(root, now, runner=subprocess.run, clock=lambda:dt.datetime.now(CST)):
    day = now.astimezone(CST).date().isoformat()
    result = {'date':day, 'admitted_warmup_sessions':0, 'prospective_scoring':False, 'raw_upload':False}
    if not eligible(now):
        return dict(result, status='SKIP_TIME_GATE')
    state = private_state(root)
    lock = state / 'capture.lock'
    try:
        fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        return dict(result, status='HOLD_LOCKED')
    try:
        with os.fdopen(fd,'w') as f:
            f.write(day)
        # Do not try to overwrite a corrupt or already captured day.
        current = existing(root, day)
        if current:
            return dict(result, **current)
        if (state / (day + '.nontrading.json')).exists():
            return dict(result, status='SKIP_PROVIDER_NON_TRADING_DAY')
        # Reserved attempt files survive crashes; conservative limit, no infinite retries.
        # Count only reservation files, never the corresponding .result.json files.
        # Fail closed on gaps, unexpected attempt indices, symlinks or results without reservations.
        reservations=set()
        results=set()
        for path in state.glob(day + '.attempt.*.json'):
            match=re.fullmatch(re.escape(day)+r'\.attempt\.([1-9][0-9]*)(\.result)?\.json',path.name)
            if match is None or path.is_symlink() or not path.is_file():
                return dict(result,status='HOLD_ATTEMPT_STATE_INVALID')
            idx=int(match.group(1))
            if not 1<=idx<=MAX_ATTEMPTS:
                return dict(result,status='HOLD_ATTEMPT_STATE_INVALID')
            (results if match.group(2) else reservations).add(idx)
        if reservations!=set(range(1,len(reservations)+1)) or not results<=reservations:
            return dict(result,status='HOLD_ATTEMPT_STATE_INVALID')
        if len(reservations) >= MAX_ATTEMPTS:
            return dict(result, status='HOLD_RETRY_BUDGET')
        attempt = len(reservations) + 1
        key = day + '.attempt.' + str(attempt)
        receipt_once(state, key, {'date':day, 'started_at':now.isoformat(), 'attempt':attempt, 'status':'RESERVED'})
        # Recheck actual clock after acquiring lock; no previous-day query.
        current_time = clock().astimezone(CST)
        if current_time.date().isoformat() != day or not eligible(current_time):
            return dict(result, status='HOLD_CLOCK_CHANGED')
        # Leave enough time to finish before midnight; local capture itself also checks date.
        midnight = dt.datetime.combine(current_time.date()+dt.timedelta(days=1), dt.time(), tzinfo=CST)
        timeout = min(TIMEOUT_SECONDS, int((midnight-current_time).total_seconds())-5)
        if timeout <= 0:
            return dict(result, status='HOLD_NEAR_MIDNIGHT')
        script = Path(__file__).resolve().with_name('h520_capture_local.py')
        try:
            z = runner([sys.executable,str(script),'--archive',str(root)],capture_output=True,text=True,timeout=timeout,check=False)
            # Never echo provider messages or raw payloads. Verify local raw file directly.
            current = existing(root,day)
            if current:
                result.update(current)
            else:
                result.update(status='HOLD_NO_RAW_CAPTURE',exit_code=z.returncode)
                for line in reversed(z.stdout.splitlines()):
                    try:
                        x=json.loads(line)
                        if isinstance(x,dict) and x.get('date')==day and x.get('status')=='non_trading_day' and z.returncode==0:
                            receipt_once(state, day+'.nontrading', {'date':day,'status':'PROVIDER_NON_TRADING_DAY','not_independently_certified':True})
                            result['status']='PROVIDER_NON_TRADING_DAY';break
                    except (ValueError,TypeError):pass
        except subprocess.TimeoutExpired:
            result['status']='HOLD_TIMEOUT'
        except Exception as e:
            result.update(status='HOLD_PROCESS_ERROR',error_type=type(e).__name__)
        receipt_once(state, key+'.result', result)
        return result
    finally:
        lock.unlink(missing_ok=True)

def preflight(root):
    state=private_state(root)
    try: client=version('baostock')
    except PackageNotFoundError: client=None
    # Check atomic exclusive publish and readback in private filesystem without market records.
    with tempfile.TemporaryDirectory(dir=state) as tmp:
        p=Path(tmp);h=save_once(p,'fixture',{'synthetic':True})
        assert hashlib.sha256((p/'fixture.json').read_bytes()).hexdigest()==h
        try:save_once(p,'fixture',{'synthetic':False})
        except FileExistsError:pass
        else:raise ValueError('exclusive write failed')
    return {'status':'LOCAL_PREFLIGHT_ONLY','client_version':client,'pinned_client_ok':client=='0.9.4','atomic_write_ok':True,'market_requests':0,'admitted_warmup_sessions':0,'prospective_scoring':False,'windows_acl_independently_verified':False}

class Tests(unittest.TestCase):
    def now(self,h=20,m=15,day=10):return dt.datetime(2026,12,day,h,m,tzinfo=CST)
    def test_gate(self):
        self.assertFalse(eligible(self.now(20,14)))
        self.assertTrue(eligible(self.now()))
        self.assertTrue(eligible(self.now().astimezone(dt.timezone.utc)))
        self.assertFalse(eligible(self.now(day=12))) # Saturday
        self.assertFalse(eligible(dt.datetime(2026,12,9,21,tzinfo=CST)))
        self.assertFalse(eligible(dt.datetime(2027,7,1,21,tzinfo=CST)))
    def test_outside_no_network(self):
        with tempfile.TemporaryDirectory() as t:
            q=run_tick(Path(t),self.now(10),lambda *a,**k:self.fail('unexpected capture'))
            self.assertEqual(q['status'],'SKIP_TIME_GATE')
    def test_retry_budget(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t);n=self.now();calls=[]
            def fail(*a,**k):
                calls.append(1);return subprocess.CompletedProcess([],2,stdout='',stderr='')
            for i in range(3):self.assertEqual(run_tick(p,n,fail,lambda:n)['status'],'HOLD_NO_RAW_CAPTURE')
            self.assertEqual(run_tick(p,n,fail,lambda:n)['status'],'HOLD_RETRY_BUDGET')
            self.assertEqual(len(calls),3)
    def test_crash_reservation_consumes_budget(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t);n=self.now();state=private_state(p)
            receipt_once(state,'2026-12-10.attempt.1',{'status':'RESERVED'})
            calls=[]
            def fail(*a,**k):
                calls.append(1);return subprocess.CompletedProcess([],2,stdout='',stderr='')
            for i in range(2):
                self.assertEqual(run_tick(p,n,fail,lambda:n)['status'],'HOLD_NO_RAW_CAPTURE')
            self.assertEqual(run_tick(p,n,fail,lambda:n)['status'],'HOLD_RETRY_BUDGET')
            self.assertEqual(len(calls),2)
    def test_orphan_result_and_gap_refused(self):
        for key in ('2026-12-10.attempt.1.result','2026-12-10.attempt.2','2026-12-10.attempt.4','2026-12-10.attempt.foo'):
            with tempfile.TemporaryDirectory() as t:
                p=Path(t);n=self.now();receipt_once(private_state(p),key,{'status':'SYNTHETIC'})
                self.assertEqual(run_tick(p,n,lambda *a,**k:self.fail('unexpected capture'),lambda:n)['status'],'HOLD_ATTEMPT_STATE_INVALID')
    def test_locked(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t);(private_state(p)/'capture.lock').write_text('synthetic')
            self.assertEqual(run_tick(p,self.now(),lambda *a,**k:self.fail('unexpected capture'))['status'],'HOLD_LOCKED')
    def test_valid_raw_not_overwritten(self):
        from h520_capture_receipt_audit import fixture
        with tempfile.TemporaryDirectory() as t:
            p=Path(t);save_once(p,'2026-12-10',fixture())
            q=run_tick(p,self.now(),lambda *a,**k:self.fail('unexpected capture'))
            self.assertEqual(q['status'],'ALREADY_CAPTURED_RAW_QA_ONLY')
            self.assertEqual(q['admitted_warmup_sessions'],0)
    def test_corrupt_raw_not_overwritten(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t);(p/'2026-12-10.json').write_text('{}')
            self.assertEqual(run_tick(p,self.now(),lambda *a,**k:self.fail('unexpected capture'))['status'],'HOLD_EXISTING_INVALID')
    def test_clock_rollover(self):
        with tempfile.TemporaryDirectory() as t:
            n=self.now();q=run_tick(Path(t),n,lambda *a,**k:self.fail('unexpected capture'),lambda:self.now(day=11))
            self.assertEqual(q['status'],'HOLD_CLOCK_CHANGED')
    def test_provider_nontrading(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t);n=self.now()
            def no(*a,**k):return subprocess.CompletedProcess([],0,stdout='{"date":"2026-12-10","status":"non_trading_day"}',stderr='')
            self.assertEqual(run_tick(p,n,no,lambda:n)['status'],'PROVIDER_NON_TRADING_DAY')
            self.assertEqual(run_tick(p,n,lambda *a,**k:self.fail('unexpected capture'),lambda:n)['status'],'SKIP_PROVIDER_NON_TRADING_DAY')

def main():
    p=argparse.ArgumentParser()
    g=p.add_mutually_exclusive_group(required=True)
    g.add_argument('--self-test',action='store_true')
    g.add_argument('--preflight',action='store_true')
    g.add_argument('--tick',action='store_true')
    p.add_argument('--archive')
    a=p.parse_args()
    if a.self_test:
        unittest.main(argv=['scheduler'],verbosity=2)
        return
    if not a.archive:p.error('--archive required')
    # No implicit date override. Refuse to invoke provider outside same-day window.
    root=local_dir(a.archive)
    if a.preflight:emit(preflight(root))
    else:emit(run_tick(root,dt.datetime.now(CST)))

if __name__=='__main__':main()
