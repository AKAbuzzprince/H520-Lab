# FDT-SM02: sample conservation and conditional pressure bounds only.
import json
import pandas as pd
import numpy as np
from mindgo_api import get_trade_days, get_money_flow_step, get_price

CUTOFF = pd.Timestamp("2026-09-24")
S = ["000001.SZ","000089.SZ","000858.SZ","600000.SH","600237.SH","600519.SH"]
W = [("20190617","20190621"),("20220620","20220624"),
     ("20240617","20240621"),("20260914","20260918")]
G = [[f"{p}_{s}_{k}" for k in ("xl","l","m")]
     for p,s in (("act","buy"),("act","sell"),("pas","buy"),("pas","sell"))]
F = sum(G, [])

def bounds(ab, a_s, pb, ps, t):
    # Conditional on common execution scope, units and disjoint size categories.
    if not np.isfinite([ab,a_s,pb,ps,t]).all() or min(ab,a_s,pb,ps)<0 or t<=0:
        raise ValueError("INVALID_AMOUNTS")
    tol = max(1.0, .005*t)
    b, s = max(ab,ps), max(a_s,pb)
    if b+s > t+tol:
        raise ValueError("CONSERVATION_VIOLATION")
    lo = 2*max(0.0,b-tol)/t-1
    hi = 1-2*max(0.0,s-tol)/t
    if lo>hi:
        raise ValueError("EMPTY_INTERVAL")
    return lo,hi

def dates_of(index):
    d = pd.DatetimeIndex(pd.to_datetime(index))
    if d.tz is not None:
        d = d.tz_convert("Asia/Shanghai").tz_localize(None)
    return d.normalize()

def check_frame(f, fields, days):
    if not isinstance(f,pd.DataFrame) or f.columns.has_duplicates:
        raise ValueError("INVALID_FRAME")
    if not set(fields).issubset(f.columns):
        raise ValueError("MISSING_FIELDS")
    f=f.loc[:,fields].copy()
    f.index=dates_of(f.index)
    if f.index.has_duplicates or not f.index.isin(days).all():
        raise ValueError("UNEXPECTED_DATE")
    return f.apply(pd.to_numeric,errors="coerce").reindex(days)

def run(cal=get_trade_days, money=get_money_flow_step, price=get_price):
    report={"probe":"FDT-SM02","status":"BLOCK_SAMPLE","calls":0,"blocks":[],
            "raw_exported":False,"identity_validated":False,
            "full_active_flow_measured":False,"alpha_tested":False,
            "independent_truth_validated":False,
            "cutoff":"2026-09-24"}
    for start,end in W:
        b={"start":start,"end":end,"expected":0,"positive_bound":0,
           "negative_bound":0,"ambiguous_bound":0,"zero_turnover":0}
        try:
            assert pd.Timestamp(end)<=CUTOFF
            report["calls"]+=1
            days=dates_of(cal(start_date=start,end_date=end))
            if len(days)==0 or days.has_duplicates or not days.isin(pd.date_range(start,end)).all():
                raise ValueError("INVALID_CALENDAR")
            b["expected"]=len(days)*len(S)
            report["calls"]+=1
            # Query documented six active and six passive medium/large categories only.
            flow=money(security_list=S,start_date=start,end_date=end,
                       fre_step="1d",fields=F,count=None,is_panel=False)
            if not isinstance(flow,dict) or set(flow)!=set(S):
                raise ValueError("MISSING_FLOW_SECURITY")
            report["calls"]+=1
            quote=price(securities=S,start_date=start,end_date=end,
                        fre_step="1d",fields=["turnover"],skip_paused=False,
                        fq=None,bar_count=0,is_panel=False)
            if not isinstance(quote,dict) or set(quote)!=set(S):
                raise ValueError("MISSING_QUOTE_SECURITY")
            for symbol in S:
                f=check_frame(flow[symbol],F,days)
                q=check_frame(quote[symbol],["turnover"],days)
                for day in days:
                    t=float(q.at[day,"turnover"])
                    if not np.isfinite(t) or t<0:
                        raise ValueError("INVALID_TURNOVER")
                    if t==0:
                        b["zero_turnover"]+=1
                        continue
                    v=f.loc[day,F].to_numpy(dtype=float)
                    if not np.isfinite(v).all() or (v<0).any():
                        raise ValueError("INVALID_FLOW_COMPONENT")
                    lo,hi=bounds(*(float(f.loc[day,g].sum()) for g in G),t)
                    key="positive_bound" if lo>0 else "negative_bound" if hi<0 else "ambiguous_bound"
                    b[key]+=1
            b["status"]="PASS_CONDITIONAL_BOUNDS_ONLY"
            report["blocks"].append(b)
        except Exception as e:
            b["status"]="BLOCK"
            b["error_type"]=type(e).__name__
            if isinstance(e,ValueError) and str(e) in {
                "INVALID_AMOUNTS","CONSERVATION_VIOLATION","EMPTY_INTERVAL",
                "INVALID_FRAME","MISSING_FIELDS","UNEXPECTED_DATE","INVALID_CALENDAR",
                "MISSING_FLOW_SECURITY","MISSING_QUOTE_SECURITY",
                "INVALID_TURNOVER","INVALID_FLOW_COMPONENT"}:
                b["reason"]=str(e)
            report["blocks"].append(b)
            break
    if len(report["blocks"])==len(W) and all(b["status"]=="PASS_CONDITIONAL_BOUNDS_ONLY" for b in report["blocks"]):
        report["status"]="PASS_CONDITIONAL_BOUNDS_ONLY"
    print("FDT_SM02_GATE "+json.dumps(report,ensure_ascii=False,sort_keys=True))
    return report

if __name__=="__main__":
    run()
