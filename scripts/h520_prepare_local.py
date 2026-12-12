"""Prepare H520 on a user's private persistent computer.
Explicit local invocation only. No market request, scheduler registration, warmup
admission, trading, paid service or upload. Use Python 3.12.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import venv
from h520_capture_local import local_dir

WHEEL = 'baostock-0.9.4-py3-none-any.whl'
WHEEL_SHA = '0bf71c6069ab5890ff3596632f9c3f8f1fbc6bfcac582c2f9d6a5c11ab2cfaf8'
FILES = ('h520_capture_local.py', 'h520_capture_receipt_audit.py',
         'h520_scheduled_capture.py', 'h520_local_runner.py')

def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()

def checked_dir(p):
    if p.is_symlink():
        raise ValueError('symlink refused')
    p.mkdir(mode=0o700, exist_ok=True)
    if not p.is_dir() or (os.name == 'posix' and p.stat().st_mode & 0o077):
        raise ValueError('directory must be private')
    return p

def prepare(root):
    if sys.version_info[:2] != (3,12):
        raise ValueError('Python 3.12 required for tested dependency set')
    root=local_dir(str(root))
    engine=checked_dir(root/'engine')
    archive=checked_dir(root/'archive')
    env=root/'venv'
    if env.is_symlink():
        raise ValueError('venv symlink refused')
    # Preserve existing deployed source; refuse silent replacement.
    for name in FILES:
        src=Path(__file__).resolve().with_name(name)
        dst=engine/name
        data=src.read_bytes()
        if dst.is_symlink():
            raise ValueError('engine symlink refused')
        if dst.exists():
            if dst.read_bytes()!=data:
                raise ValueError('deployed source differs; explicit version migration required')
        else:
            fd,tmp=tempfile.mkstemp(dir=engine,prefix='.deploy-')
            try:
                with os.fdopen(fd,'wb') as f:
                    f.write(data);f.flush();os.fsync(f.fileno())
                os.link(tmp,dst)
            finally:
                os.unlink(tmp)
    if not env.exists():
        venv.EnvBuilder(with_pip=True).create(env)
    py=env/('Scripts/python.exe' if os.name=='nt' else 'bin/python')
    if not py.is_file():
        raise ValueError('incomplete venv; inspect before retry')
    def run(args,timeout=300):
        z=subprocess.run([str(py),*args],capture_output=True,text=True,timeout=timeout,check=False)
        if z.returncode:
            raise RuntimeError('local subprocess failed: '+str(z.returncode))
        return z.stdout
    assert run(['-c','import sys;print(sys.version_info[:2])']).strip()=='(3, 12)'
    # Download only the approved client wheel; validate before installation.
    with tempfile.TemporaryDirectory(dir=root,prefix='.wheel-') as tmp:
        run(['-m','pip','download','--no-deps','--only-binary=:all:','-d',tmp,'baostock==0.9.4'])
        wheel=Path(tmp)/WHEEL
        if not wheel.is_file() or sha(wheel)!=WHEEL_SHA:
            raise ValueError('client wheel hash mismatch')
        run(['-m','pip','install','--disable-pip-version-check','--only-binary=:all:',
             'numpy==2.2.6','pandas==2.2.3','tzdata==2025.2',str(wheel)])
    run(['-m','pip','check'])
    run(['-c','from zoneinfo import ZoneInfo; import baostock; ZoneInfo("Asia/Shanghai")'])
    pre=json.loads(run([str(engine/'h520_scheduled_capture.py'),'--preflight','--archive',str(archive)]))
    if pre.get('pinned_client_ok') is not True or pre.get('atomic_write_ok') is not True:
        raise ValueError('local preflight failed')
    return {'status':'LOCAL_PREFLIGHT_PASS_NOT_DEPLOYED_SCHEDULE',
            'source_sha256':{name:sha(engine/name) for name in FILES},
            'client_sha256':WHEEL_SHA,'preflight':pre,
            'tick_command':[str(py),str(engine/'h520_scheduled_capture.py'),'--tick','--archive',str(archive)],
            'offline_qa_command':[str(py),str(engine/'h520_local_runner.py'),'--archive',str(archive)],
            'scheduler_installed':False,'market_requests':0,'admitted_warmup_sessions':0,
            'prospective_scoring':False,'raw_upload':False,
            'limitations':['Windows ACL requires local confirmation; do not use shared/cloud-synced directory',
                           'calendar, identity, adjustment basis and observation-time proof not independently certified',
                           'private computer must be on and online at capture time']}

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--root',required=True,help='private persistent directory outside Git and cloud sync')
    a=p.parse_args()
    print(json.dumps(prepare(Path(a.root).expanduser()),ensure_ascii=False,indent=2,allow_nan=False))

if __name__=='__main__':main()
