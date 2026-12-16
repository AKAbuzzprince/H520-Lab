"""Point-in-time BaoStock feed; no historical strategy replay."""
import datetime as dt, gzip, hashlib, json, math, re, time
from pathlib import Path
import numpy as np
import pandas as pd
CODE=re.compile(r"(sz[.]00[0-3]|sh[.]60[0135])[0-9]{3}")
FIELDS="date,code,open,high,low,close,preclose,volume,amount,turn,tradestatus,isST"
ADJFIELDS="date,code,close"
def require(ok,msg):
    if not ok: raise RuntimeError(msg)
def clean_num(x):
    try:
        v=float(x)
        return v if math.isfinite(v) else None
    except (ValueError,TypeError): return None
def fetch(rs):
    require(rs.error_code=="0",f"BaoStock {rs.error_code}: {rs.error_msg}")
    rows=[]
    while rs.next():
        rows.append(dict(zip(rs.fields,rs.get_row_data())))
    require(rs.error_code=="0",f"BaoStock pagination {rs.error_code}: {rs.error_msg}")
    return rows
def login(bs):
    rs=bs.login()
    require(rs.error_code=="0",f"BaoStock login {rs.error_code}: {rs.error_msg}")
def cal(bs,date):
    start=date-dt.timedelta(days=210)
    rows=fetch(bs.query_trade_dates(start_date=start.isoformat(),end_date=date.isoformat()))
    require(any(r["calendar_date"]==date.isoformat() for r in rows),"calendar date missing")
    sessions=[r["calendar_date"] for r in rows if r["is_trading_day"]=="1"]
    require(sessions==sorted(set(sessions)) and len(sessions)>=80,"calendar insufficient")
    return sessions
def list_codes(bs,date):
    rows=fetch(bs.query_all_stock(day=date))
    codes={}
    for r in rows:
        c=r["code"]
        if CODE.fullmatch(c):
            require(c not in codes,f"duplicate listing {c}")
            require(r["tradeStatus"] in ("0","1"),f"unknown listing status {c}")
            codes[c]=r["tradeStatus"]
    require(len(codes)>=2500,f"listing coverage implausible: {len(codes)}")
    return codes
def bars(bs,code,sessions):
    start,end=sessions[0],sessions[-1]
    raw=fetch(bs.query_history_k_data_plus(code,FIELDS,start_date=start,end_date=end,frequency="d",adjustflag="3"))
    adj=fetch(bs.query_history_k_data_plus(code,ADJFIELDS,start_date=start,end_date=end,frequency="d",adjustflag="1"))
    def indexed(rows):
        out={}
        for r in rows:
            require(r["code"]==code and r["date"] in sessions,f"invalid row {code}")
            require(r["date"] not in out,f"duplicate row {code}")
            out[r["date"]]=r
        return out
    R,A=indexed(raw),indexed(adj)
    require(set(R)==set(A),f"raw/adjusted dates disagree {code}")
    # Preserve explicit absence in older sessions (e.g. new listings); an
    # active stock with an unexplained historical gap fails the completeness gate.
    if R:
        first=min(R)
        require(all(d in R for d in sessions if d>=first),f"interior missing bar {code}")
    require(end in R,f"current session missing {code}")
    return R,A
def features(code,sessions,R,A,status):
    n=len(sessions)
    fields=("open","high","low","close","preclose","volume","amount","turn","tradestatus","isST")
    vals={f:np.array([clean_num(R.get(d,{}).get(f)) if clean_num(R.get(d,{}).get(f)) is not None else np.nan for d in sessions],dtype=float) for f in fields}
    o,h,l,c,p,v,u,t,z,s=(vals[f] for f in fields)
    adj=np.array([clean_num(A.get(d,{}).get("close")) or np.nan for d in sessions],float)
    with np.errstate(all="ignore"):
        fac=adj/c
        good=(z==1)&(o>0)&(c>0)&(p>0)&(h>=np.maximum(o,c))&(l<=np.minimum(o,c))&(l>0)&(v>0)&(u>0)&(t>=0)&(t<=100)&(fac>0)&np.isfinite(fac)
        x=np.where(good,c*fac,np.nan)
        prev=np.r_[np.nan,x[:-1]]
        br=(np.abs(p*fac/prev-1)>.005)&good&(np.r_[np.nan,z[:-1]]==1)
        ok=good&(s==0)
        clean=ok&~br&np.isfinite(prev)&(t>0)
        quality=bool(ok[-1] and np.all((good&~br)[-21:]))
        bar={f:clean_num(vals[f][-1]) for f in fields}
        bar.update(factor=clean_num(fac[-1]),adj_close=clean_num(x[-1]),good=bool(good[-1]),status=status)
        require(z[-1] in (0,1) and int(z[-1])==int(status),f"listing/trading status mismatch {code}")
        if z[-1]==1:
            require(good[-1] and s[-1] in (0,1),f"active stock bad current bar {code}")
        if not quality:return bar,None
        ma5=float(np.mean(x[-5:]));ma20=float(np.mean(x[-20:]));g=100*(x[-1]/x[-6]-1)
        turn=float(np.mean(t[-20:]));adv=float(np.mean(u[-20:]));vr=float(np.mean(v[-5:])/np.mean(v[-20:]))
        if not (ma5<ma20 and 0<g<3 and x[-1]>ma5 and turn>=4 and vr>=.8):return bar,None
        tr=np.maximum((h-l)*fac,np.maximum(np.abs(h*fac-prev),np.abs(l*fac-prev)))
        atr=float(np.mean(tr[-14:])/x[-1])
        hi=np.where(good&np.isfinite(prev)&~br&(t>0),h*fac,np.nan)
        room=clean_num(np.max(hi[-61:-1])/x[-1]-1)
        depth=None
        if np.all(clean[-61:]):
            # t-35..t-10 inclusive; minimum after peak through t-5 inclusive.
            k=n-1
            peak=k-35+int(np.argmax(x[k-35:k-9]))
            depth=clean_num(1-np.min(x[peak+1:k-4])/x[peak])
        require(np.isfinite(atr) and adv>0,f"candidate feature invalid {code}")
        candidate=dict(code=code,quality_ok=True,close=float(x[-1]),raw_close=float(c[-1]),ma5=ma5,ma20=ma20,gain5_pct=float(g),turn20_pct=turn,volume_ratio=vr,adv20=adv,atr14_ratio=atr,room60=room,shallow_depth=depth)
        return bar,candidate
def scan(bs,date,sessions,codes,held,output):
    # Only current decision date gets evaluated. Older observations serve as
    # causal indicator warmup, never scored as trading signals or returns.
    sessions=sessions[-80:]
    output.mkdir(parents=True,exist_ok=True)
    artifact=output/"source_bars.jsonl.gz"
    all_codes=sorted(set(codes)|set(held))
    candidates=[];quotes={};failures=[];count=0;suspended=0
    with gzip.open(artifact,"wt",encoding="utf-8") as fp:
        for i,code in enumerate(all_codes):
            if i%100==0:print(f"PROGRESS source scan {i}/{len(all_codes)} valid={count} failed={len(failures)}",flush=True)
            try:
                require(code in codes,f"held/due security missing from listing {code}")
                # Bounded retry, no alternate unverified source or stale cache.
                for attempt in range(3):
                    try:
                        R,A=bars(bs,code,sessions)
                        bar,cand=features(code,sessions,R,A,codes[code])
                        break
                    except Exception:
                        if attempt==2:raise
                        time.sleep(1+attempt)
                fp.write(json.dumps(dict(code=code,raw=R,adjusted=A),ensure_ascii=False,allow_nan=False,separators=(",",":"))+"\n")
                quotes[code]=bar
                if code in held:
                    # Frozen historical adjusted reference for held-position
                    # rebasing detection. Old dates are only position checks.
                    for entry in held[code]:
                        if entry:
                            quotes[code].setdefault("entry_adj",{})[entry]=clean_num(A.get(entry,{}).get("close"))
                if cand:candidates.append(cand)
                count+=1;suspended+=codes[code]=="0"
            except Exception as e:
                failures.append(dict(code=code,error=str(e)[:300]))
                if len(failures)>=20:
                    print("PROGRESS source failure cap reached; fail closed",flush=True)
                    break
    digest=hashlib.file_digest(open(artifact,"rb"),"sha256").hexdigest()
    report=dict(date=date.isoformat(),source="BaoStock raw + backward-adjusted daily bars",expected=len(all_codes),received=count,suspended=suspended,failed=failures,coverage_complete=count==len(all_codes) and not failures,source_sha256=digest,calendar=sessions,raw_count=len(candidates))
    (output/"coverage.json").write_text(json.dumps(report,ensure_ascii=False,indent=2))
    print("FEED_COVERAGE "+json.dumps({k:v for k,v in report.items() if k!="calendar"},ensure_ascii=False),flush=True)
    require(report["coverage_complete"],"full coverage gate failed: no ledger or fills")
    return report,candidates,quotes
def smoke(bs,today):
    sessions=cal(bs,today)
    prior=[d for d in sessions if d<today.isoformat()][-1]
    codes=list_codes(bs,prior)
    code="sh.600000" if "sh.600000" in codes else sorted(codes)[0]
    # Connectivity only: no feature/strategy calculations or historical replay.
    R,A=bars(bs,code,[d for d in sessions if d<=prior][-3:])
    print("LIVE_FEED_SMOKE "+json.dumps(dict(date=prior,listing_count=len(codes),sample=code,raw_rows=len(R),adjusted_rows=len(A),current_bar_present=prior in R)),flush=True)
