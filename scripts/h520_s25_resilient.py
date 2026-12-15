"""Bounded whole-cohort failover for S25 operational scanner. No formal scoring.
Both hosts must serve the same pinned BaoStock protocol and schema.
Alternative hostname is enabled only after an independent parity receipt.
Never retry explicit access denial or invalid input, and never mix cohort rows.
"""
import os, sys, json, pathlib, subprocess, time, shutil
from datetime import datetime, timezone
ROOT=pathlib.Path("parity")
OUT=ROOT/"report.json"
PRIMARY="public-api.baostock.com"
BACKUP="www.baostock.com"
PINNED="0.9.4"

def classify(report, timedout=False):
    if timedout:return "TRANSPORT"
    msg=(str(report.get("reason",""))+" "+json.dumps(report.get("data_failures",[]))).lower()
    if any(x in msg for x in ("403","429","forbidden","access denied","blacklist","black list","rate limit","限流","封禁","黑名单","拒绝访问")):return "DENIED"
    if report.get("status")=="BLOCKED_INPUT":return "INPUT"
    if any(x in msg for x in ("timeout","timed out","connection reset","connection refused","connection aborted","network","socket","eof","remote disconnected","provider login","network receive","网络","连接","超时")):return "TRANSPORT"
    return "DATA"

def load_report():
    try:return json.loads(OUT.read_text())
    except Exception:return {}

def allowed_backup(receipt):
    return (receipt.get("version")==PINNED and receipt.get("primary")==PRIMARY
        and receipt.get("backup")==BACKUP and receipt.get("parity") is True
        and receipt.get("independent_routes") is True)

def run_attempt(host, number, seconds):
    if OUT.exists():OUT.unlink()
    start=time.monotonic()
    env={**os.environ,"H520_BS_HOST":host}
    timedout=False
    try:
        rc=subprocess.run([sys.executable,"-u","parity/daily_screen.py"],env=env,timeout=seconds).returncode
    except subprocess.TimeoutExpired:
        rc=124;timedout=True
    report=load_report()
    good=rc==0 and report.get("evaluated") is True and report.get("ranking_available") is True
    outcome="OK" if good else classify(report,timedout)
    entry={"attempt":number,"host":host,"seconds":round(time.monotonic()-start,2),"outcome":outcome,"rc":rc}
    print("PROVIDER_ATTEMPT "+json.dumps(entry),flush=True)
    return report,entry

def main():
    ROOT.mkdir(exist_ok=True)
    try:receipt=json.loads(pathlib.Path("provider-admission.json").read_text())
    except Exception:receipt={}
    attempts=[]
    hosts=[PRIMARY]
    if allowed_backup(receipt):hosts.append(BACKUP)
    # At most one retry; only transient transport, never denial/quality errors.
    # No unverified endpoint accepted. Retry main once if second route unadmitted.
    else:hosts.append(PRIMARY)
    report={}
    for i,host in enumerate(hosts,1):
        report,entry=run_attempt(host,i,240)
        attempts.append(entry)
        if entry["outcome"]=="OK":break
        if entry["outcome"]!="TRANSPORT":break
        if i<len(hosts):time.sleep(5)
    ok=bool(attempts and attempts[-1]["outcome"]=="OK")
    if not ok:
        report.update({"status":"BLOCKED_PROVIDER","evaluated":False,"ranking_available":False,
            "consensus_code":None,"ranked_shadow_candidates":[],"shallow_ranked_shadow_candidates":[],
            "request_id":os.environ.get("REQUEST_ID"),"date":os.environ.get("SIGNAL_DATE"),
            "reason":report.get("reason","provider unavailable; no new signal")})
    report["provider_attempts"]=attempts
    report["provider_route"]=attempts[-1]["host"] if ok else None
    report["backup_admitted"]=allowed_backup(receipt)
    report["provider_mode"]=("PRIMARY" if attempts[-1]["host"]==PRIMARY and len(attempts)==1 else
        "RETRY" if attempts[-1]["host"]==PRIMARY else "BACKUP") if ok else "BLOCKED"
    report["data_freshness"]="REQUESTED_SESSION" if ok else "UNVERIFIED"
    OUT.write_text(json.dumps(report,ensure_ascii=False,allow_nan=False,indent=2))
    print("PROVIDER_FINAL "+json.dumps({"ok":ok,"mode":report["provider_mode"],"attempts":attempts,"backup_admitted":report["backup_admitted"]}),flush=True)
    return 0 if ok else 2

def selftest():
    assert classify({},True)=="TRANSPORT"
    assert classify({"status":"BLOCKED_DATA","reason":"HTTP 429 timeout"})=="DENIED"
    assert classify({"status":"BLOCKED_INPUT","reason":"bad date"})=="INPUT"
    assert classify({"status":"BLOCKED_DATA","reason":"missing exchange-session rows"})=="DATA"
    assert classify({"status":"BLOCKED_DATA","data_failures":[{"error":"socket timed out"}]})=="TRANSPORT"
    assert not allowed_backup({})
    assert not allowed_backup({"version":PINNED,"primary":PRIMARY,"backup":BACKUP,"parity":True,"independent_routes":False})
    assert allowed_backup({"version":PINNED,"primary":PRIMARY,"backup":BACKUP,"parity":True,"independent_routes":True})
    print("provider policy 8 tests passed")

if __name__=="__main__":
    if "--selftest" in sys.argv:selftest()
    else:sys.exit(main())
