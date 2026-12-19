# FDT-SM04 / same-source 30-minute aggregation QA, NOT an intraday signal.
import json
import pandas as pd
import numpy as np
from mindgo_api import get_money_flow_step, get_price

S=["000001.SZ","000089.SZ","000858.SZ","600000.SH","600237.SH","600519.SH"]
D=pd.date_range("2026-09-14","2026-09-18")
G=[[f"{p}_{s}_{k}" for k in ("xl","l","m")]
   for p,s in (("act","buy"),("act","sell"),("pas","buy"),("pas","sell"))]
F=sum(G,[])
GRID1=["09:30","10:00","10:30","11:00","13:00","13:30","14:00","14:30"]
GRID2=["10:00","10:30","11:00","11:30","13:30","14:00","14:30","15:00"]

def frame(x, cols):
    if not isinstance(x,pd.DataFrame) or x.columns.has_duplicates or not set(cols)<=set(x.columns):
        raise ValueError("BAD_FRAME")
    f=x.loc[:,cols].copy()
    f.index=pd.DatetimeIndex(pd.to_datetime(f.index))
    if f.index.tz is not None:
        f.index=f.index.tz_convert("Asia/Shanghai").tz_localize(None)
    if f.index.has_duplicates or not f.index.normalize().isin(D).all():
        raise ValueError("BAD_TIMESTAMP")
    f=f.apply(pd.to_numeric,errors="coerce").sort_index()
    if not np.isfinite(f.to_numpy(dtype=float)).all() or (f<0).any().any():
        raise ValueError("BAD_VALUE")
    return f

def min_sides(f):
    ab,a_s,pb,ps=[f[g].sum(axis=1).to_numpy(dtype=float) for g in G]
    return float(np.maximum(ab,ps).sum()),float(np.maximum(a_s,pb).sum())

def interval(b,s,t,tol):
    if t<=0 or b+s>t+tol:
        raise ValueError("CONSERVATION")
    return 2*max(0,b-tol)/t-1,1-2*max(0,s-tol)/t

def sign(lo,hi):
    if lo>hi:
        raise ValueError("EMPTY_INTERVAL")
    return "buy" if lo>0 else "sell" if hi<0 else "unknown"

def run(money=get_money_flow_step,price=get_price):
    out={"probe":"FDT-SM04","status":"BLOCK_MEASUREMENT","calls":0,
         "expected_days":30,"valid_days":0,"daily_determined":0,
         "combined_determined":0,"newly_determined":0,"unresolved":0,
         "mean_interval_shrink":None,"grid":None,"raw_exported":False,
         "alpha_tested":False,"independent_truth_validated":False,
         "cutoff":"2026-09-24"}
    shrink=[]
    try:
        out["calls"]+=1
        daily=money(security_list=S,start_date="20260914",end_date="20260918",
                    fre_step="1d",fields=F,count=None,is_panel=False)
        if not isinstance(daily,dict) or set(daily)!=set(S):
            raise ValueError("MISSING_DAILY")
        out["calls"]+=1
        intraday=money(security_list=S,start_date="20260914 09:30",
                       end_date="20260918 15:00",fre_step="30m",
                       fields=F,count=None,is_panel=False)
        if not isinstance(intraday,dict) or set(intraday)!=set(S):
            raise ValueError("MISSING_INTRADAY")
        out["calls"]+=1
        quote=price(securities=S,start_date="20260914",end_date="20260918",
                    fre_step="1d",fields=["turnover"],skip_paused=False,
                    fq=None,bar_count=0,is_panel=False)
        if not isinstance(quote,dict) or set(quote)!=set(S):
            raise ValueError("MISSING_TURNOVER")
        for symbol in S:
            a=frame(daily[symbol],F)
            a.index=a.index.normalize()
            b=frame(intraday[symbol],F)
            q=frame(quote[symbol],["turnover"])
            q.index=q.index.normalize()
            if list(a.index)!=list(D) or list(q.index)!=list(D) or len(b)!=8*len(D):
                raise ValueError("INCOMPLETE_GRID")
            for day in D:
                v=b[b.index.normalize()==day]
                g=v.index.strftime("%H:%M").tolist()
                mode="START_LABEL" if g==GRID1 else "END_LABEL" if g==GRID2 else None
                if mode is None or (out["grid"] is not None and out["grid"]!=mode):
                    raise ValueError("INVALID_GRID")
                out["grid"]=mode
                t=float(q.at[day,"turnover"])
                if t<=0:
                    raise ValueError("ZERO_TURNOVER")
                tol=max(1.0,.005*t)
                # All 12 component totals must reconcile jointly, not just gross turnover.
                if float((v.sum(axis=0)-a.loc[day,F]).abs().sum())>tol:
                    raise ValueError("DAILY_INTRADAY_MISMATCH")
                dl,dh=interval(*min_sides(a.loc[[day],F]),t,tol)
                il,ih=interval(*min_sides(v),t,tol)
                lo,hi=max(dl,il),min(dh,ih)
                x,y=sign(dl,dh),sign(lo,hi)
                out["valid_days"]+=1
                out["daily_determined"]+=int(x!="unknown")
                out["combined_determined"]+=int(y!="unknown")
                out["newly_determined"]+=int(x=="unknown" and y!="unknown")
                out["unresolved"]+=int(y=="unknown")
                shrink.append((dh-dl)-(hi-lo))
        if out["valid_days"]==out["expected_days"]:
            out["status"]="PASS_AGGREGATION_QA_ONLY"
            out["mean_interval_shrink"]=float(np.mean(shrink))
            out["useful_increment"]=out["newly_determined"]>0
            out["daily_baseline_matches_sm02"]=out["daily_determined"]==6
    except Exception as e:
        out["error_type"]=type(e).__name__
        if isinstance(e,ValueError) and str(e) in {
            "BAD_FRAME","BAD_TIMESTAMP","BAD_VALUE","CONSERVATION","EMPTY_INTERVAL",
            "MISSING_DAILY","MISSING_INTRADAY","MISSING_TURNOVER","INCOMPLETE_GRID",
            "INVALID_GRID","ZERO_TURNOVER","DAILY_INTRADAY_MISMATCH"}:
            out["reason"]=str(e)
    print("FDT_SM04_GATE "+json.dumps(out,ensure_ascii=False,sort_keys=True))
    return out

if __name__=="__main__":
    run()
