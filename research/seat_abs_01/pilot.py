import json, math, pathlib, re, hashlib, traceback
import numpy as np
import pandas as pd
import akshare as ak
import baostock as bs

OUT=pathlib.Path("seat_abs_01_output")
OUT.mkdir(exist_ok=True)
WINDOWS=[("A","20250501","20250630"),("B","20250901","20251031")]
CODE=re.compile(r"^(?:00[0-3]|60[0135])\d{3}$")
REQ=["代码","名称","上榜日","涨跌幅","龙虎榜净买额","龙虎榜买入额","龙虎榜卖出额","市场总成交额","上榜原因"]
def dump(name,obj):
    p=OUT/name
    p.write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str))
def query(code, start,end,adj):
    f="date,code,open,high,low,close,preclose,tradestatus,isST"
    r=bs.query_history_k_data_plus(code,f,start_date=start,end_date=end,frequency="d",adjustflag=str(adj))
    if r.error_code!="0": raise RuntimeError(r.error_msg)
    rows=[]
    while r.next(): rows.append(r.get_row_data())
    df=pd.DataFrame(rows,columns=f.split(",")).set_index("date")
    return df.apply(pd.to_numeric,errors="coerce").drop(columns="code")
def fetch_events(tag,a,b):
    raw=ak.stock_lhb_detail_em(start_date=a,end_date=b)
    raw.to_csv(OUT/f"{tag}_lhb_raw.csv",index=False,encoding="utf-8-sig")
    print("SOURCE_SCHEMA",tag,len(raw),list(raw.columns),flush=True)
    missing=set(REQ)-set(raw.columns)
    if missing: raise RuntimeError(f"Missing fields {missing}")
    d=raw[REQ].copy()
    d["代码"]=d["代码"].astype(str).str.zfill(6)
    d["上榜日"]=pd.to_datetime(d["上榜日"],errors="coerce").dt.strftime("%Y-%m-%d")
    for k in REQ[3:8]: d[k]=pd.to_numeric(d[k],errors="coerce")
    # one-day downside listing, exclude 3-day/cumulative reasons
    reason=d["上榜原因"].astype(str)
    keep=(d["代码"].str.match(CODE)&~d["名称"].astype(str).str.contains("ST|退",case=False)&
          reason.str.contains("跌幅|跌幅偏离",na=False)&~reason.str.contains("连续|累计|三日|3个交易日|三天",na=False)&
          (d["涨跌幅"]<0)&(d["市场总成交额"]>0))
    d=d[keep].dropna()
    valid=np.isclose(d["龙虎榜买入额"]-d["龙虎榜卖出额"],d["龙虎榜净买额"],rtol=1e-5,atol=2.)
    invalid=int((~valid).sum()); d=d[valid]
    rows=[]; conflicts=0
    for (date,code),g in d.groupby(["上榜日","代码"]):
        nums=g[REQ[3:8]].to_numpy()
        if not np.allclose(nums,nums[0],rtol=1e-6,atol=.01):
            conflicts+=1;continue
        x=g.iloc[0]
        score=x["龙虎榜净买额"]/x["市场总成交额"]
        if not -1<=score<=1 or score==0:continue
        rows.append(dict(date=date,code=code,name=x["名称"],reason=x["上榜原因"],drop=float(x["涨跌幅"]),amount=float(x["市场总成交额"]),score=float(score)))
    print("GATE",tag,dict(raw=len(raw),eligible=len(rows),invalid=invalid,conflicts=conflicts),flush=True)
    if not rows:raise RuntimeError("No eligible events; check reason and source units")
    return pd.DataFrame(rows),dict(raw=len(raw),eligible=len(rows),invalid=invalid,conflicts=conflicts)
def outcome(tag,e):
    start=(pd.Timestamp(e.date.min())-pd.Timedelta(days=7)).strftime("%Y-%m-%d")
    end=(pd.Timestamp(e.date.max())+pd.Timedelta(days=25)).strftime("%Y-%m-%d")
    cal=bs.query_trade_dates(start_date=start,end_date=end)
    if cal.error_code!="0":raise RuntimeError(cal.error_msg)
    dates=[]
    while cal.next():
        d,t=cal.get_row_data()
        if t=="1":dates.append(d)
    rs=[]; errs=[]
    for code,g in e.groupby("code"):
        try:
            sym=("sh." if code.startswith("6") else "sz.")+code
            adj=query(sym,start,end,2);raw=query(sym,start,end,3)
            for x in g.to_dict("records"):
                d=x["date"]
                if d not in dates:raise ValueError("nontrading date")
                i=dates.index(d); horizon=dates[i+1:i+6]
                row=dict(x,entry=horizon[0] if horizon else None,exit=horizon[-1] if len(horizon)==5 else None,net=None,excluded_reason="")
                try:
                    if len(horizon)!=5:raise ValueError("calendar insufficient")
                    a=adj.loc[horizon];r=raw.loc[horizon]
                    if raw.loc[d,"isST"]!=0 or ((r["isST"]!=0)|(r["tradestatus"]!=1)).any():raise ValueError("ST or suspended")
                    if not np.isclose((raw.loc[d,"close"]/raw.loc[d,"preclose"]-1)*100,x["drop"],atol=.15):
                        raise ValueError("daily return mismatch")
                    op=r.iloc[0].open;pc=r.iloc[0].preclose
                    if pc<=0 or op<=0 or op/pc>=1.098 or op/pc<=.902:raise ValueError("conservative limit-open exclusion")
                    if a.iloc[0].open<=0 or a.iloc[-1].close<=0:raise ValueError("bad adjusted price")
                    y=a.iloc[-1].close/a.iloc[0].open-1-.003
                    if not math.isfinite(y):raise ValueError("nonfinite return")
                    row["net"]=float(y)
                except Exception as ex:row["excluded_reason"]=str(ex)
                rs.append(row)
        except Exception as ex:
            errs.append({"code":code,"error":str(ex)})
            for x in g.to_dict("records"):rs.append(dict(x,net=None,excluded_reason="quote failure"))
    dump(f"{tag}_quote_errors.json",errs)
    r=pd.DataFrame(rs)
    r.to_csv(OUT/f"{tag}_events.csv",index=False,encoding="utf-8-sig")
    return r
def stats(tag,r,g):
    q=r.dropna(subset=["net"]).copy()
    q["positive"]=q.score>0
    # Match using pre-entry fields only; outcome availability is separately disclosed.
    pairs=[]
    for d,day in r.groupby("date"):
        p=day[day.score>0].sort_values("code")
        n=day[day.score<0].sort_values("code")
        used=set()
        for _,a in p.iterrows():
            candidates=[]
            for _,b in n.iterrows():
                if b.code in used:continue
                dd=abs(a["drop"]-b["drop"]); da=abs(math.log(a.amount/b.amount))
                if dd<=1.5 and da<=math.log(2):
                    candidates.append((dd/1.5+da/math.log(2),b.code,b))
            if not candidates:continue
            _,_,b=min(candidates,key=lambda x:(x[0],x[1]))
            used.add(b.code)
            pairs.append(dict(date=d,pos=a.code,neg=b.code,pos_ret=a.net,neg_ret=b.net,diff=a.net-b.net))
    p=pd.DataFrame(pairs,columns=["date","pos","neg","pos_ret","neg_ret","diff"])
    p.to_csv(OUT/f"{tag}_matches.csv",index=False)
    good=p.dropna(subset=["diff"])
    daily=good.groupby("date")["diff"].mean().to_numpy()
    ci=None
    if len(daily):
        rng=np.random.default_rng(20251217)
        ci=np.quantile(rng.choice(daily,size=(4000,len(daily)),replace=True).mean(axis=1),[.025,.975]).tolist()
    z=dict(**g,usable=len(q),usable_ratio=len(q)/len(r),matched_total=len(p),matched_usable=len(good),match_dates=len(daily),
           day_mean_diff=float(daily.mean()) if len(daily) else None,day_ci=ci,
           positive_day_fraction=float((daily>0).mean()) if len(daily) else None,
           group={str(k):{"n":len(v),"mean":float(v.net.mean()),"median":float(v.net.median()),"win":float((v.net>0).mean())} for k,v in q.groupby("positive")})
    print("RESULT",tag,json.dumps(z,ensure_ascii=False),flush=True)
    return z
def main():
    summary={"status":"DATA_GATE_PENDING","windows":{}}
    try:
        e=[]
        for tag,a,b in WINDOWS:
            df,g=fetch_events(tag,a,b)
            e.append((tag,df,g))
        login=bs.login()
        if login.error_code!="0":raise RuntimeError(login.error_msg)
        try:
            for tag,df,g in e:summary["windows"][tag]=stats(tag,outcome(tag,df),g)
        finally:bs.logout()
        values=list(summary["windows"].values())
        enough=all(z["matched_usable"]>=30 and z["match_dates"]>=15 and z["usable_ratio"]>=.9 for z in values)
        if not enough:summary["status"]="INCONCLUSIVE"
        elif all(z["day_ci"][0]>0 and z["day_mean_diff"]>0 for z in values):summary["status"]="CANDIDATE_ONLY"
        elif any(z["day_mean_diff"]<=0 for z in values):summary["status"]="NOT_SUPPORTED"
        else:summary["status"]="INCONCLUSIVE"
    except Exception as ex:
        summary["status"]="DATA_GATE_FAILED"
        summary["error"]=str(ex)
        traceback.print_exc()
    finally:
        dump("summary.json",summary)
        print("FINAL",json.dumps(summary,ensure_ascii=False),flush=True)
        (OUT/"SHA256SUMS.txt").write_text("\n".join(hashlib.sha256(p.read_bytes()).hexdigest()+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
    if summary["status"]=="DATA_GATE_FAILED":raise SystemExit(1)
if __name__=="__main__":main()
