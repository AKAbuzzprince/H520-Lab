"""Prospective decision recorder; no broker, no historical data access."""
import argparse, datetime as dt, hashlib, json, math, re, tempfile
from pathlib import Path
from zoneinfo import ZoneInfo
TZ=ZoneInfo("Asia/Shanghai")
START=dt.date(2026,12,18)
MODELS=("STRICT","GLOBAL_GATE")
def require(ok,message):
    if not ok: raise ValueError(message)
def canon(obj):
    return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
def digest(obj):
    return hashlib.sha256(canon(obj)).hexdigest()
def number(obj,key,optional=False):
    val=obj.get(key)
    if optional and val is None:return None
    require(type(val) in (int,float) and math.isfinite(val),"invalid "+key)
    return float(val)
def validate(snapshot,now):
    date=dt.date.fromisoformat(snapshot["date"])
    require(date>=START and date==now.date() and now.hour>=15,"only current Beijing decision date after 15:00; no backfill")
    require(date.weekday()<5,"weekend rejected; exchange calendar not independently validated")
    require(snapshot.get("coverage_complete") is True,"incomplete data: no decision")
    require(isinstance(snapshot.get("source"),str) and bool(snapshot["source"].strip()),"source required")
    require(bool(re.fullmatch(r"[0-9a-f]{64}",snapshot.get("source_sha256",""))),"source SHA256 required")
    require(type(snapshot.get("raw_candidates")) is list,"raw_candidates required")
    candidates=snapshot["raw_candidates"];seen=set()
    for row in candidates:
        code=row["code"]
        require(bool(re.fullmatch(r"(sz[.]00[0-3]|sh[.]60[0135])[0-9]{3}",code)) and code not in seen,"invalid/duplicate code")
        seen.add(code)
        require(row.get("quality_ok") is True,"point-in-time quality assertion required")
        for key in ("close","ma5","ma20","gain5_pct","turn20_pct","volume_ratio","adv20","atr14_ratio"):
            number(row,key)
        require(0<row["ma5"]<row["ma20"] and row["close"]>row["ma5"] and 0<row["gain5_pct"]<3 and row["turn20_pct"]>=4 and row["volume_ratio"]>=.8 and row["adv20"]>0 and row["atr14_ratio"]>=0,"candidate outside frozen raw pool")
        room=number(row,"room60",True);depth=number(row,"shallow_depth",True)
        require(depth is None or -1e-12<=depth<1,"invalid depth")
    return date
def median(vals):
    vals=sorted(vals);n=len(vals)
    return (vals[(n-1)//2]+vals[n//2])/2
def choose(rows):
    if not rows:return None,None
    tm=median([r["turn20_pct"] for r in rows])
    q=[r for r in rows if r["turn20_pct"]>=tm and r["room60"] is not None]
    if q:
        rm=median([r["room60"] for r in q]);q=[r for r in q if r["room60"]<rm]
    tie=lambda r:(-r["turn20_pct"],-r["adv20"],r["code"])
    f=min(q,key=lambda r:(-r["atr14_ratio"],*tie(r))) if q else None
    s=min(rows,key=lambda r:(math.inf if r["shallow_depth"] is None else r["shallow_depth"],*tie(r)))
    strict=s if f and f["code"]==s["code"] else None
    gate=s if s["shallow_depth"] is not None and any(r["code"]==s["code"] for r in q) else None
    return strict,gate
def load(root):
    records=[];previous=None
    for path in sorted(root.glob("*.json")):
        rec=json.loads(path.read_text())
        claimed=rec.pop("record_sha256")
        require(digest(rec)==claimed and rec["previous_sha256"]==previous,"ledger integrity failure")
        require(rec["session_index"]==len(records),"session index gap")
        require(path.stem==rec["date"],"filename mismatch")
        require(not records or rec["date"]>records[-1]["date"],"date order")
        rec["record_sha256"]=claimed;records.append(rec);previous=claimed
    return records
def record(snapshot,root,now):
    date=validate(snapshot,now)
    past=load(root);idx=len(past)
    require(not past or date.isoformat()>past[-1]["date"],"duplicate or out-of-order date")
    require(snapshot.get("previous_session")== (past[-1]["date"] if past else None),"previous session mismatch; no silent backfill")
    require(snapshot.get("session_continuity_confirmed") is True,"upstream trading-calendar continuity assertion required")
    last={}
    for rec in past[-20:]:
        for code in rec["cooled_codes"]:last[code]=rec["session_index"]
    cooled=[r for r in snapshot["raw_candidates"] if idx-last.get(r["code"],-100)>=20]
    chosen=choose(cooled);results={}
    for model,row in zip(MODELS,chosen):
        hist=[(rec["session_index"],rec["models"][model]["adv20"]) for rec in past if rec["models"][model]["status"]=="SIGNAL"]
        if row is None:
            results[model]={"status":"NO_SIGNAL"};continue
        adv=row["adv20"];prior=[v for _,v in hist[-60:]]
        p=(sum(v<adv for v in prior)+.5*sum(v==adv for v in prior))/len(prior) if len(prior)>=20 else .5
        gap=idx-hist[-1][0] if hist else None
        mult=1 if gap is None or gap>=5 else .5 if gap>=3 else .25
        weight=(.125+.25*p)*mult
        results[model]=dict(status="SIGNAL",code=row["code"],adv20=adv,close=row["close"],prior_signals=len(prior),adv_percentile=p,gap_sessions=gap,target_weight=weight,fixed_weight=.25,indicative_seed_budget=20000*weight,feature=row)
    rec=dict(protocol="H520_PROSPECTIVE_DUEL_V1",date=date.isoformat(),captured_at=now.isoformat(),session_index=idx,startup=idx<20,previous_sha256=past[-1]["record_sha256"] if past else None,snapshot_sha256=digest(snapshot),snapshot=snapshot,raw_count=len(snapshot["raw_candidates"]),cooled_codes=sorted(r["code"] for r in cooled),models=results,limitations="source completeness and exchange calendar asserted upstream; no fills/NAV; cold-start shadow only")
    rec["record_sha256"]=digest(rec)
    root.mkdir(parents=True,exist_ok=True)
    with (root/(rec["date"]+".json")).open("x") as f:json.dump(rec,f,ensure_ascii=False,indent=2,allow_nan=False)
    print("PROSPECTIVE_RECORDED "+json.dumps({k:rec[k] for k in ("date","session_index","startup","raw_count","models","record_sha256")},ensure_ascii=False),flush=True)
    return rec
def selftest():
    def row(code,turn,room,atr,depth):
        return dict(code=code,quality_ok=True,close=10.,ma5=9.9,ma20=10.2,gain5_pct=1.,turn20_pct=turn,volume_ratio=1.,adv20=1e8,atr14_ratio=atr,room60=room,shallow_depth=depth)
    rows=[row("sz.000001",4,.5,.04,.1),row("sz.000002",5,.4,.03,.02),row("sz.000003",6,.3,.02,.04),row("sz.000004",7,.2,.05,.08)]
    strict,gate=choose(rows)
    require(strict is None and gate is None,"negative fixture")
    rows[3]["shallow_depth"]=.01
    strict,gate=choose(rows);require(strict["code"]==gate["code"]=="sz.000004","positive fixture")
    now=dt.datetime(2026,12,18,16,tzinfo=TZ)
    snap=dict(date="2026-12-18",source="SYNTHETIC_TEST_ONLY",source_sha256="0"*64,coverage_complete=True,session_continuity_confirmed=True,previous_session=None,raw_candidates=rows)
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);rec=record(snap,root,now)
        require(rec["models"]["STRICT"]["target_weight"]==.25,"neutral sizing")
        require(len(load(root))==1,"load")
        try:record(snap,root,now)
        except ValueError:pass
        else:raise AssertionError("duplicate not rejected")
        snap2=dict(snap,date="2026-12-21",previous_session="2026-12-18")
        rec2=record(snap2,root,dt.datetime(2026,12,21,16,tzinfo=TZ))
        require(rec2["models"]["STRICT"]["status"]=="NO_SIGNAL" and len(rec2["cooled_codes"])==0,"cooldown")
        require(len(load(root))==2,"chain")
        try:validate(snap,dt.datetime(2026,12,21,16,tzinfo=TZ))
        except ValueError:pass
        else:raise AssertionError("backfill not rejected")
    print("SELFTEST_COMPLETE synthetic only; no live data or orders",flush=True)
if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--selftest",action="store_true")
    p.add_argument("--input",type=Path);p.add_argument("--root",type=Path,default=Path("prospective/duel_v1"))
    args=p.parse_args()
    if args.selftest:selftest()
    else:
        require(args.input is not None,"input required")
        record(json.loads(args.input.read_text()),args.root,dt.datetime.now(TZ))
