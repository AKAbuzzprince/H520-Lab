import datetime as dt, time, json, hashlib, signal, re
from pathlib import Path
from collections import Counter
import pandas as pd
import numpy as np
import duckdb
import zzshare
import baostock as bs
import importlib.metadata as md
OUT=Path("fir_d01_output");OUT.mkdir(exist_ok=True)
MA=Path("MA/dev.parquet")
F=["open","high","low","close","volume","amount"]
EXPECTED=[(dt.datetime(2000,1,1,9,30)+dt.timedelta(minutes=5*i)).strftime("%H%M%S") for i in range(1,25)]+[(dt.datetime(2000,1,1,13,0)+dt.timedelta(minutes=5*i)).strftime("%H%M%S") for i in range(1,25)]
TOL=dict(open=.0001,high=.0001,low=.0001,close=.0001,volume=1,amount=5)
def sha(p):
    with p.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()
def dump(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str))
class Timeout(Exception):pass
def alarm(sig,frame):raise Timeout("request timed out")
signal.signal(signal.SIGALRM,alarm)
def bounded(fn,sec=30):
    signal.alarm(sec)
    try:return fn()
    finally:signal.alarm(0)
def normalize(z,t):
    z=z.copy();z["clock"]=t
    if sorted(z.clock.tolist())!=EXPECTED:raise ValueError("not exact 48 end timestamps")
    z=z.sort_values("clock").set_index("clock")
    for f in F:z[f]=pd.to_numeric(z[f],errors="coerce")
    if not np.isfinite(z[F].to_numpy()).all():raise ValueError("nonfinite values")
    if not ((z.low>0)&(z.low<=z[["open","close"]].min(axis=1))&(z.high>=z[["open","close"]].max(axis=1))&(z.low<=z.high)&(z.volume>=0)&(z.amount>=0)).all():raise ValueError("invalid OHLCVA")
    if not ((z.volume==0)==(z.amount==0)).all():raise ValueError("inconsistent zero turnover")
    return z[F]
def zz5(api,code,day):
    sym=code.split(".")[1]+"."+code.split(".")[0].upper()
    z=api.stk_mins(ts_code=sym,trade_time=day.replace("-",""),freq="5min")
    if not isinstance(z,pd.DataFrame) or z.empty:raise ValueError("empty response")
    if not set(["ts_code","trade_time","open","high","low","close","vol","amount"])<=set(z):raise ValueError("schema mismatch")
    if not z.ts_code.astype(str).str.upper().eq(sym).all():raise ValueError("identity mismatch")
    tt=z.trade_time.astype(str)
    if tt.str.fullmatch(r"[0-9]{12}").all():t=pd.to_datetime(tt,format="%Y%m%d%H%M",errors="raise")
    elif tt.str.fullmatch(r"[0-9]{14}").all():t=pd.to_datetime(tt,format="%Y%m%d%H%M%S",errors="raise")
    else:t=pd.to_datetime(tt,errors="raise")
    if not t.dt.strftime("%Y-%m-%d").eq(day).all():raise ValueError("date mismatch")
    return normalize(z.rename(columns={"vol":"volume"}),t.dt.strftime("%H%M%S"))
def b5(code,day):
    fields="date,time,code,open,high,low,close,volume,amount,adjustflag"
    rs=bs.query_history_k_data_plus(code,fields,start_date=day,end_date=day,frequency="5",adjustflag="3")
    if rs.error_code!="0":raise RuntimeError(str(rs.error_code)+":"+str(rs.error_msg))
    rows=[]
    while rs.next():
        rows.append(rs.get_row_data())
        if len(rows)>60:raise ValueError("unexpected row count")
    if rs.error_code!="0" or list(rs.fields)!=fields.split(","):raise ValueError("provider error/schema")
    z=pd.DataFrame(rows,columns=fields.split(","))
    if not (z.date.eq(day).all() and z.code.eq(code).all() and z.adjustflag.eq("3").all()):raise ValueError("identity mismatch")
    if not z.time.str.fullmatch(day.replace("-","")+r"[0-9]{6}(?:0{3})?").all():raise ValueError("timestamp")
    return normalize(z,z.time.str.slice(8,14))
def ag(z):
    return dict(open=float(z.open.iloc[0]),high=float(z.high.max()),low=float(z.low.min()),close=float(z.close.iloc[-1]),volume=float(z.volume.sum()),amount=float(z.amount.sum()))
def denied(e):
    return bool(re.search("403|429|forbidden|access denied|rate limit|限流|拒绝访问|封禁",str(e),re.I))
def main():
    assert sha(MA)=="46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0"
    con=duckdb.connect()
    dates=[str(x[0])[:10] for x in con.execute("select distinct d from read_parquet(?) where d between '2025-01-01' and '2026-09-24' order by d",[str(MA)]).fetchall()]
    planned=[];stocks=[]
    for anchor in ("2025-05-12","2026-05-11"):
        j=int(np.searchsorted(dates,anchor));assert dates[j]==anchor
        # 20 prior sessions strictly before the 20-session baseline. Selection does not read baseline or test data.
        hist=dates[j-40:j-20];base=dates[j-20:j];target=dates[j:j+5]
        assert len(hist)==len(base)==20 and len(target)==5
        p=con.execute("""select code,avg(amt) adv from read_parquet(?) where d between ? and ?
        and ts=1 and st=0 and op>0 and cl>0 and pc>0 and hi>=greatest(op,cl) and lo<=least(op,cl) and lo>0 and vol>0 and amt>0 and tr>=0 and tr<=100 and fac>0
        and regexp_full_match(code,'(sz[.]00[0-3]|sh[.]60[0135])[0-9]{3}') group by code having count(*)=20 order by adv,code""",[str(MA),hist[0],hist[-1]]).df()
        assert len(p)>1000 and p.code.is_unique
        for quartile,ids in enumerate(np.array_split(np.arange(len(p)),4),1):
            g=p.iloc[ids]
            code=min(g.code,key=lambda c:hashlib.sha256(("FIR_D01_20261218:"+anchor+":"+c).encode()).hexdigest())
            stocks.append({"period":anchor[:4],"code":code,"quartile":quartile,"pre_window":hist,"baseline":base,"targets":target})
            for d in base+target:planned.append({"period":anchor[:4],"quartile":quartile,"code":code,"date":d,"role":"BASELINE" if d in base else "TARGET","cross":d==target[0]})
    assert len(planned)==200 and len(stocks)==8
    m=pd.DataFrame(planned);m.to_csv(OUT/"manifest.csv",index=False);dump("stocks.json",stocks)
    print("MANIFEST",json.dumps({"requests":len(m),"sha256":sha(OUT/"manifest.csv"),"stocks":stocks},ensure_ascii=False),flush=True)
    con.register("keys",m[["code","date"]])
    d=con.execute("""select p.code,cast(p.d as varchar) as date,op as open,hi as high,lo as low,cl as close,vol as volume,amt as amount,ts,st
    from read_parquet(?) p join keys k on p.code=k.code and cast(p.d as varchar)=k.date""",[str(MA)]).df()
    assert not d.duplicated(["code","date"]).any()
    ref=d.set_index(["code","date"])
    api=zzshare.pro_api(timeout=(5,15),max_retries=0,total_timeout=25)
    rows=[];cross_data={};start=time.monotonic();stopped=None
    try:
        for x in planned:
            if stopped or time.monotonic()-start>1500:
                rows.append({**x,"status":"NOT_ATTEMPTED","error":stopped or "time budget"});continue
            tic=time.monotonic();code=x["code"];day=x["date"];r={**x,"status":"FAILED"}
            try:
                z=bounded(lambda:zz5(api,code,day),30)
                r["bars"]=len(z);r["sha256"]=hashlib.sha256(z.to_csv().encode()).hexdigest()
                r["zero_bars"]=int(z.amount.eq(0).sum())
                if (code,day) not in ref.index:raise ValueError("missing pinned daily reference")
                q=ref.loc[(code,day)]
                if int(q.ts)!=1 or int(q.st)!=0:raise ValueError("target date not normal trading")
                diff={f:ag(z)[f]-float(q[f]) for f in F}
                r["diff"]=diff;r["status"]="ADMITTED_DAILY" if all(abs(diff[f])<=TOL[f]+1e-8 for f in F) else "DAILY_MISMATCH"
                if x["cross"] and r["status"]=="ADMITTED_DAILY":cross_data[(code,day)]=z
            except Exception as e:
                r["error"]=type(e).__name__+":"+str(e)[:200]
                if denied(e):stopped="explicit access/rate denial; no retry"
            rows.append(r);print("DAY",json.dumps(r,ensure_ascii=False),flush=True)
            time.sleep(max(0,2.5-(time.monotonic()-tic)))
    finally:
        try:api.close()
        except Exception:pass
    dump("day_receipts.json",rows)
    # Fixed, small alternate-provider check, not a fallback or substitute for the primary manifest.
    cross=[];logged=False
    try:
        if stopped:raise RuntimeError("primary access denied; no alternate route")
        def login():
            q=bs.login()
            if q.error_code!="0":raise RuntimeError(q.error_msg)
        bounded(login,20);logged=True
        for x in [z for z in planned if z["cross"]]:
            k=(x["code"],x["date"]);r={**x,"status":"CROSS_UNAVAILABLE"}
            if k in cross_data:
                try:
                    b=bounded(lambda:b5(*k),25);a=cross_data[k];dd=(b-a).abs()
                    r["max_diff"]={f:float(dd[f].max()) for f in F}
                    r["within_tol"]={f:int((dd[f]<=TOL[f]+1e-8).sum()) for f in F}
                    r["status"]="CROSS_MATCH" if all(v==48 for v in r["within_tol"].values()) else "CROSS_MISMATCH"
                except Exception as e:
                    r["error"]=type(e).__name__+":"+str(e)[:160]
                    if denied(e):
                        cross.append(r);break
            cross.append(r)
    except Exception as e:print("CROSS_BLOCKED",str(e)[:180],flush=True)
    finally:
        if logged:
            try:bounded(bs.logout,10)
            except Exception:pass
    dump("cross_receipts.json",cross)
    daily=Counter(x["status"] for x in rows)
    year={p:dict(Counter(x["status"] for x in rows if x["period"]==p)) for p in ("2025","2026")}
    series=[]
    for x in stocks:
        z=[r for r in rows if r["code"]==x["code"] and r["period"]==x["period"]]
        series.append({"code":x["code"],"period":x["period"],"quartile":x["quartile"],"admitted_baseline":sum(r["status"]=="ADMITTED_DAILY" and r["role"]=="BASELINE" for r in z),"admitted_target":sum(r["status"]=="ADMITTED_DAILY" and r["role"]=="TARGET" for r in z)})
    daily_gate=daily["ADMITTED_DAILY"]>=196 and all(year[p].get("ADMITTED_DAILY",0)>=98 for p in year)
    baseline_gate=all(x["admitted_baseline"]==20 and x["admitted_target"]==5 for x in series)
    cross_gate=len(cross)==8 and all(x["status"]=="CROSS_MATCH" for x in cross)
    result={"status":"QA_COMPLETE","planned":200,"primary":dict(daily),"by_year":year,"series":series,"cross":dict(Counter(x["status"] for x in cross)),"gate":{"daily":daily_gate,"continuous_baseline":baseline_gate,"cross_provider":cross_gate},"qualification":"DATA_PILOT_ADMITTED_ONLY" if daily_gate and baseline_gate and cross_gate else "DATA_GATE_HOLD","versions":{"zzshare":md.version("zzshare"),"baostock":md.version("baostock")},"notes":"Data QA only. No raw minute redistribution or persistence; output receipts, manifests and fingerprints. 5m OHLCVA cannot observe true order imbalance or fund identity. Same upstream not excluded. No alpha, no trading."}
    dump("summary.json",result);print("FINAL",json.dumps(result,ensure_ascii=False),flush=True)
if __name__=="__main__":
    try:main()
    except Exception as e:dump("error.json",{"status":"GATE_FAILED","error":str(e)});raise
    finally:(OUT/"SHA256SUMS.txt").write_text("\n".join(sha(p)+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
