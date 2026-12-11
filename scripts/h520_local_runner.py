"""Local H520 capture + offline receipt QA entry point.
Explicit --capture only; no backfill, uploads, scoring, or warmup admission.
Run from the user's own computer with a private archive outside Git.
"""
import argparse
import datetime as dt
import json
from pathlib import Path
import subprocess
import sys
from h520_capture_receipt_audit import audit, START, END, CST

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--archive',required=True)
    p.add_argument('--capture',action='store_true',help='request only today's data after 20:00 China time')
    a=p.parse_args()
    archive=Path(a.archive).expanduser().resolve()
    now=dt.datetime.now(CST)
    capture={'status':'NOT_REQUESTED'}
    rc=0
    if a.capture:
        if not START<=now.date()<=END or now.hour<20:
            capture={'status':'SKIP_OUTSIDE_AUTHORIZED_GATE'}
        else:
            script=Path(__file__).resolve().with_name('h520_capture_local.py')
            try:
                z=subprocess.run([sys.executable,str(script),'--archive',str(archive)],capture_output=True,text=True,timeout=240,check=False)
                capture={'status':'CAPTURE_PROCESS_EXIT','exit_code':z.returncode}
                # Capture script output is aggregate only; never echo provider stderr.
                for line in reversed(z.stdout.splitlines()):
                    try:
                        v=json.loads(line)
                        if isinstance(v,dict) and v.get('date')==now.date().isoformat() and isinstance(v.get('status'),str):
                            capture['receipt']={k:v[k] for k in ('date','status','rows','mainboard','sha256','error_type') if k in v}
                            break
                    except (ValueError,TypeError):pass
                rc=z.returncode
            except subprocess.TimeoutExpired:
                capture={'status':'HOLD_TIMEOUT'};rc=2
    if archive.is_dir():
        result=audit(archive)
    else:
        result={'status':'ARCHIVE_NOT_FOUND','raw_qa_pass_days':0,'admitted_warmup_sessions':0,'prospective_scoring':False}
        if not a.capture:rc=2
    result['capture']=capture
    result['prospective_scoring']=False
    result['admitted_warmup_sessions']=0
    result['activation']=False
    print(json.dumps(result,ensure_ascii=False,indent=2))
    if result.get('invalid_files'):rc=2
    return rc

if __name__=='__main__':raise SystemExit(main())
