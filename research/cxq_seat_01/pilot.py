import hashlib,json,math,re,time,traceback
from pathlib import Path
import akshare as ak
import numpy as np
import pandas as pd
import requests
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import roc_auc_score,average_precision_score

OUT=Path("cxq_seat_01_output");OUT.mkdir(exist_ok=True)
NAME="中国银河证券股份有限公司大连黄河路证券营业部"
URL="https://datacenter-web.eastmoney.com/api/data/v1/get"
START="2023-01-01";END="2026-09-24";SPLIT="2025-07-01"
CODE=re.compile(r"^(?:00[0-3]|60[0135])\d{3}$")
LAG=["lhb5","lhb20","seat5","seat20"]
NOW=["ret","price","turnover","logamount","logcap"]
def dump(n,x): (OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str))
def pages(report,filter,sort,types,size=500):
    rows=[]; p=1; expected=None;total=None
    sess=requests.Session()
    sess.headers.update({"User-Agent":"Mozilla/5.0","Referer":"https://data.eastmoney.com/"})
    while True:
        for attempt in range(3):
            try:
                j=sess.get(URL,params={"reportName":report,"columns":"ALL","source":"WEB","client":"WEB","filter":filter,"sortColumns":sort,"sortTypes":types,"pageSize":size,"pageNumber":p},timeout=35).json()
                r=j.get("result")
                if not r or r.get("data") is None:raise RuntimeError(str(j)[:500])
                break
            except Exception:
                if attempt==2:raise
                time.sleep(2**attempt)
        if expected is None: expected=int(r["pages"]);total=int(r["count"])
        if int(r["pages"])!=expected or int(r["count"])!=total:raise RuntimeError("unstable pagination")
        rows.extend(r["data"])
        if p>=expected:break
        p+=1;time.sleep(.1)
        if p>150:raise RuntimeError("excess page count")
    if len(rows)!=total:raise RuntimeError(f"page count mismatch {len(rows)} vs {total}")
    print("PAGINATION",report,len(rows),expected,flush=True)
    return pd.DataFrame(rows)
def one(r):
    s=r.astype(str)
    return s.str.contains("日",na=False)&~s.str.contains("连续|累计|三日|两日|多日|3个交易日|三天|无价格涨跌幅限制|无涨跌幅限制|首次公开发行",na=False)
def clean_code(s):return s.astype(str).str.replace(r"\.0$","",regex=True).str.zfill(6)
def mainboard(df,c,n):
    return df[c].str.match(CODE)&~df[n].astype(str).str.contains("ST|退",case=False)
def seats():
    a=pages("RPT_OPERATEDEPT_ACTIVE","(ONLIST_DATE>='2025-08-15')(ONLIST_DATE<='2025-08-15')","TOTAL_NETAMT,ONLIST_DATE,OPERATEDEPT_CODE","-1,-1,1")
    hit=a[a.OPERATEDEPT_NAME.eq(NAME)].copy()
    ids=hit.OPERATEDEPT_CODE.astype(str).unique()
    if len(ids)!=1:raise RuntimeError(f"seat identity code not unique: {ids.tolist()}")
    ident=ids[0];hit.to_csv(OUT/"seat_identity.csv",index=False)
    print("SEAT_ID",ident,flush=True)
    raw=pages("RPT_OPERATEDEPT_TRADE_DETAILSNEW",f'(OPERATEDEPT_CODE="{ident}")(TRADE_DATE>=\'{START}\')(TRADE_DATE<=\'{END}\')',"TRADE_DATE,SECURITY_CODE","-1,1",100)
    raw.to_csv(OUT/"seat_raw.csv",index=False)
    if not raw.OPERATEDEPT_CODE.astype(str).eq(ident).all() or not raw.OPERATEDEPT_NAME.eq(NAME).all():raise RuntimeError("seat identifier/name mismatch")
    req=["TRADE_DATE","SECURITY_CODE","SECURITY_NAME_ABBR","ACT_BUY","ACT_SELL","NET_AMT","EXPLANATION"]
    d=raw[req].copy();d.columns=["date","code","name","buy","sell","net","reason"]
    d["code"]=clean_code(d.code);d["date"]=pd.to_datetime(d.date,errors="raise").dt.strftime("%Y-%m-%d")
    if not d.date.between(START,END).all():raise RuntimeError("date filter ignored")
    for c in ["buy","sell","net"]:d[c]=pd.to_numeric(d[c],errors="coerce")
    z=d[mainboard(d,"code","name")].copy()
    # All known disclosures, including multi-day, exclude from unknown controls.
    known=set(zip(z.date,z.code))
    z=z[one(z.reason)].dropna()
    consistent=np.isclose(z.buy-z.sell,z.net,rtol=1e-5,atol=2)
    if not consistent.all():raise RuntimeError("seat amount identity failed")
    rows=[];conflicts=0
    for (day,code),g in z.groupby(["date","code"]):
        v=g[["buy","sell","net"]].to_numpy()
        if not np.allclose(v,v[0],rtol=1e-5,atol=2):
            conflicts+=1;continue
        x=g.iloc[0];rows.append(dict(date=day,code=code,buy=x.buy,sell=x.sell,net=x.net))
    t=pd.DataFrame(rows)
    if t.empty:raise RuntimeError("no valid seat events")
    t.to_csv(OUT/"seat_clean.csv",index=False)
    print("SEAT_COUNTS",dict(raw=len(raw),clean=len(t),net_buy=int((t.net>0).sum()),conflicts=conflicts),flush=True)
    return t,known,dict(seat_id=ident,raw_seat_rows=len(raw),clean_seat_events=len(t),seat_conflicts=conflicts)
def market():
    chunks=[(max(pd.Timestamp(START),p.start_time).strftime("%Y%m%d"),min(pd.Timestamp(END),p.end_time).strftime("%Y%m%d")) for p in pd.period_range(START,END,freq="Q")]
    parts=[]
    for a,b in chunks:
        for attempt in range(2):
            try:
                r=ak.stock_lhb_detail_em(start_date=a,end_date=b)
                if r.empty:raise RuntimeError("empty market chunk")
                break
            except Exception:
                if attempt==1:raise
                time.sleep(5)
        r.to_csv(OUT/f"market_{a}_{b}.csv",index=False)
        parts.append(r);print("MARKET_CHUNK",a,b,len(r),flush=True)
    raw=pd.concat(parts,ignore_index=True)
    cols=["上榜日","代码","名称","上榜原因","涨跌幅","收盘价","换手率","市场总成交额","流通市值"]
    d=raw[cols].copy();d.columns=["date","code","name","reason","ret","price","turnover","amount","cap"]
    d["date"]=pd.to_datetime(d.date,errors="raise").dt.strftime("%Y-%m-%d")
    d["code"]=clean_code(d.code)
    if not d.date.between(START,END).all():raise RuntimeError("market date mismatch")
    dates=sorted(d.date.unique());months=sorted(set(x[:7] for x in dates))
    expect=[str(x) for x in pd.period_range(START,END,freq="M")]
    if months!=expect:raise RuntimeError(f"missing monthly market coverage {months}")
    for c in ["ret","price","turnover","amount","cap"]:d[c]=pd.to_numeric(d[c],errors="coerce")
    d=d[mainboard(d,"code","name")&one(d.reason)].dropna()
    d=d[(d.price>0)&(d.amount>0)&(d.cap>0)&(d.turnover>=0)]
    rows=[];conflicts=0
    for (day,code),g in d.groupby(["date","code"]):
        v=g[["ret","price","turnover","amount","cap"]].to_numpy()
        if not np.allclose(v,v[0],rtol=1e-5,atol=.01):conflicts+=1;continue
        r=g.iloc[0]
        rows.append(dict(date=day,code=code,ret=r.ret,price=r.price,turnover=r.turnover,amount=r.amount,cap=r.cap))
    m=pd.DataFrame(rows);m["logamount"]=np.log(m.amount);m["logcap"]=np.log(m.cap)
    return m,dates,dict(raw_market_rows=len(raw),market_events=len(m),market_conflicts=conflicts,market_dates=len(dates),months=months)
def features(m,t,known,dates):
    pos=t[t.net>0].copy()
    keys=set(zip(pos.date,pos.code))
    marketkeys=set(zip(m.date,m.code))
    hit=keys&marketkeys
    cover=len(hit)/len(keys)
    print("JOIN",len(hit),len(keys),cover,flush=True)
    if cover<.90:raise RuntimeError(f"seat candidate match rate too low: {cover}")
    q=m.copy()
    # Lagged counts over prior market-wide listing dates, strictly before date.
    idx={d:i for i,d in enumerate(dates)}
    def histories(frame):
        return {code:np.sort([idx[d] for d in g.date if d in idx]) for code,g in frame.groupby("code")}
    mh=histories(m);sh=histories(pos)
    nums=[]
    for date,code in zip(q.date,q.code):
        i=idx[date];xs=mh.get(code,np.array([],dtype=int));ys=sh.get(code,np.array([],dtype=int))
        def n(v,k):return int(np.searchsorted(v,i)-np.searchsorted(v,i-k))
        nums.append([n(xs,5),n(xs,20),n(ys,5),n(ys,20)])
    q[LAG]=pd.DataFrame(nums,index=q.index)
    q["label"]=[int((d,c) in hit) for d,c in zip(q.date,q.code)]
    q=q[[y==1 or (d,c) not in known for d,c,y in zip(q.date,q.code,q.label)]]
    q=q[q.date.map(idx).ge(20)]
    q=q[q.groupby("date").label.transform("nunique").eq(2)].copy()
    q.sort_values(["date","code"],inplace=True)
    q.to_csv(OUT/"features.csv",index=False)
    return q,dict(seat_positive_events=len(keys),seat_positive_joined=len(hit),seat_join_ratio=cover)
def calc(df,score):
    d=df.copy();d["score"]=score
    rows=[]
    for date,g in d.groupby("date"):
        # average rank top 20%; fractional rank handles exact ties
        rank=g.score.rank(ascending=False,method="average")
        y=g.label
        rows.append(dict(date=date,n=len(g),pos=int(y.sum()),auc=roc_auc_score(y,g.score),ap=average_precision_score(y,g.score),baseline=float(y.mean()),top20=float((rank[y.eq(1)]<=math.ceil(.2*len(g))).mean())))
    return pd.DataFrame(rows)
def ci(v):
    a=np.asarray(v,dtype=float);rng=np.random.default_rng(20261217)
    return np.quantile(rng.choice(a,size=(4000,len(a)),replace=True).mean(axis=1),[.025,.975]).tolist()
def evaluate(q):
    tr=q[q.date.lt(SPLIT)];te=q[q.date.ge(SPLIT)]
    out={}
    for typ,d in [("train",tr),("test",te)]:
        out[typ]={"rows":len(d),"positive":int(d.label.sum()),"dates":d.date.nunique(),"prevalence":float(d.label.mean())}
        print("WINDOW_SAMPLE",typ,out[typ],flush=True)
        if d.label.sum()<30 or d.date.nunique()<15:raise RuntimeError(f"sample gate {typ}: {out[typ]}")
        # same-day average differences, avoid pooling day composition
        differences=[]
        for day,g in d.groupby("date"):
            differences.append((g[g.label.eq(1)][NOW+LAG].mean()-g[g.label.eq(0)][NOW+LAG].mean()).to_dict())
        out[typ]["day_mean_feature_diff"]=pd.DataFrame(differences).mean().to_dict()
        out[typ]["positive_medians"]=d[d.label.eq(1)][["ret","price","turnover","amount","cap"]+LAG].median().to_dict()
        out[typ]["control_medians"]=d[d.label.eq(0)][["ret","price","turnover","amount","cap"]+LAG].median().to_dict()
    base=calc(te,te.ret.to_numpy())
    def summarize(s):return dict(auc=float(s.auc.mean()),auc_ci=ci(s.auc),ap=float(s.ap.mean()),random_ap=float(s.baseline.mean()),top20=float(s.top20.mean()))
    out["baseline_return"]=summarize(base)
    for key,fs in [("lagged",LAG),("diagnostic",LAG+NOW)]:
        model=make_pipeline(StandardScaler(),LogisticRegression(C=1,class_weight="balanced",max_iter=1000,random_state=20261217))
        model.fit(tr[fs],tr.label)
        score=model.predict_proba(te[fs])[:,1]
        daily=calc(te,score)
        daily.to_csv(OUT/f"daily_{key}.csv",index=False)
        z=summarize(daily)
        a=daily.set_index("date").auc-base.set_index("date").auc
        z.update(delta_auc_vs_return=float(a.mean()),delta_auc_ci=ci(a),coef=dict(zip(fs,model[-1].coef_[0])))
        z["holdout_subperiods"]={}
        for period,sub in [("2025H2",daily[daily.date.lt("2026-01-01")]),("2026YTD",daily[daily.date.ge("2026-01-01")])]:
            if len(sub):z["holdout_subperiods"][period]={"days":len(sub),"positive":int(sub.pos.sum()),**summarize(sub)}
        out[key]=z
    a=out["lagged"];b=out["diagnostic"]
    out["lagged_candidate"]=bool(a["auc"]>.55 and a["auc_ci"][0]>.5)
    out["diagnostic_candidate"]=bool(b["auc"]>.55 and b["delta_auc_ci"][0]>0)
    return out
def run():
    s={"status":"DATA_GATE_PENDING","scope":"public seat proxy; postclose conditional behavior; no trading alpha"}
    try:
        t,k,si=seats();s.update(si)
        positive=t[t.net.gt(0)]
        s["seat_precheck"]={typ:{"positive":len(g),"days":g.date.nunique()} for typ,g in [("train",positive[positive.date.lt(SPLIT)]),("test",positive[positive.date.ge(SPLIT)])]}
        print("SEAT_PRECHECK",s["seat_precheck"],flush=True)
        if any(v["positive"]<30 or v["days"]<15 for v in s["seat_precheck"].values()):raise RuntimeError("seat-only precheck failed; market retrieval skipped")
        m,ds,mi=market();s.update(mi)
        q,ji=features(m,t,k,ds);s.update(ji)
        s["usable_window_counts"]={typ:{"rows":len(g),"positive":int(g.label.sum()),"days":g.date.nunique()} for typ,g in [("train",q[q.date.lt(SPLIT)]),("test",q[q.date.ge(SPLIT)])]}
        result=evaluate(q);s.update(result);s["status"]="PROFILE_COMPLETE"
    except Exception as e:
        s["status"]="DATA_OR_SAMPLE_GATE_FAILED";s["error"]=str(e);traceback.print_exc()
    finally:
        dump("summary.json",s);print("FINAL",json.dumps(s,ensure_ascii=False,default=str),flush=True)
        (OUT/"SHA256SUMS.txt").write_text("\n".join(hashlib.sha256(p.read_bytes()).hexdigest()+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
    if s["status"]!="PROFILE_COMPLETE":raise SystemExit(1)
if __name__=="__main__":run()
