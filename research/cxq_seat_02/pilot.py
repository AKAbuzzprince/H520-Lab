import json, hashlib, re, math
from pathlib import Path
import numpy as np
import pandas as pd
import duckdb
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import roc_auc_score

OUT=Path("cxq_02_output");OUT.mkdir(exist_ok=True)
MA=Path("MA/dev.parquet")
CXQ=Path("CXQ")
START="2023-01-01"; END="2026-09-24"; SPLIT="2025-07-01"
FROZEN="46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0"
CODE=re.compile(r"^(?:00[0-3]|60[0135])\d{3}$")
BUDGET=5000.
NAMES=["ret","price","logamt","turn","lhb5","lhb20","seat5","seat20"]
VARIANTS={"BASE":4,"LHB":6,"FULL":8}
def sha(p):
    with p.open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()
def dump(name,obj):(OUT/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str))
def verify():
    assert sha(MA)==FROZEN,"frozen dev parquet mismatch"
    manifest=CXQ/"SHA256SUMS.txt"
    for line in manifest.read_text().splitlines():
        if not line.strip():continue
        digest,name=line.split(maxsplit=1)
        p=CXQ/name.strip().lstrip("*")
        assert p.is_file() and sha(p)==digest,("artifact digest",name)
    print("HASH_GATE passed",flush=True)
def clean_code(s):return s.astype(str).str.replace(r"\.0$","",regex=True).str.zfill(6)
def one(r):
    s=r.astype(str)
    return s.str.contains("日",na=False)&~s.str.contains("连续|累计|三日|两日|多日|3个交易日|三天|无价格涨跌幅限制|无涨跌幅限制|首次公开发行",na=False)
def read_lhb():
    files=sorted(CXQ.glob("market_*.csv"))
    assert len(files)==15,("market chunks",len(files))
    raw=pd.concat([pd.read_csv(p,dtype={"代码":str}) for p in files],ignore_index=True)
    assert len(raw)==71728
    d=raw[["上榜日","代码","名称","上榜原因","涨跌幅","收盘价","换手率","市场总成交额","流通市值"]].copy()
    d.columns=["date","code","name","reason","ret","price","turnover","amount","cap"]
    d["date"]=pd.to_datetime(d.date,errors="raise").dt.strftime("%Y-%m-%d")
    d["code"]=clean_code(d.code)
    dates=sorted(d.date.unique());assert len(dates)==905
    for c in ["ret","price","turnover","amount","cap"]:d[c]=pd.to_numeric(d[c],errors="coerce")
    d=d[d.code.str.match(CODE)&~d.name.astype(str).str.contains("ST|退",case=False)&one(d.reason)].dropna()
    d=d[(d.price>0)&(d.amount>0)&(d.cap>0)&(d.turnover>=0)]
    pairs=[]
    for (day,code),g in d.groupby(["date","code"]):
        v=g[["ret","price","turnover","amount","cap"]].to_numpy()
        if np.allclose(v,v[0],rtol=1e-5,atol=.01):pairs.append((day,code))
    assert len(pairs)==25432,("market events mismatch",len(pairs))
    t=pd.read_csv(CXQ/"seat_clean.csv",dtype={"code":str})
    t["code"]=clean_code(t.code)
    t["date"]=pd.to_datetime(t.date,errors="raise").dt.strftime("%Y-%m-%d")
    pos=t[t.net>0];target=list(zip(pos.date,pos.code))
    assert len(target)==111 and len(set(target))==111 and set(target)<=set(pairs)
    return pairs,target,dates
def before(x,n):
    # For row i, sum rows [i-n,i), never the current row.
    cs=np.vstack([np.zeros((1,x.shape[1]),dtype=np.int32),np.cumsum(x,axis=0,dtype=np.int32)])
    k=np.arange(len(x))
    return cs[k]-cs[np.maximum(k-n,0)]
assert np.array_equal(before(np.array([[1],[0],[1],[1]]),2).ravel(),[0,1,1,1])
def boot(v,block=1):
    x=np.asarray(v,float);n=len(x)
    if n==0:return [None,None]
    rng=np.random.default_rng(20261217)
    starts=rng.integers(0,n,size=(4000,math.ceil(n/block)))
    idx=(starts[:,:,None]+np.arange(block))%n
    samples=x[idx.reshape(4000,-1)[:,:n]].mean(axis=1)
    return np.quantile(samples,[.025,.975]).tolist()
def commission(v):return max(5.,.0003*v)+.00001*v
def amount_qty(price):
    qty=int(BUDGET//(price*100))*100
    while qty>0 and qty*price+commission(qty*price)>BUDGET:qty-=100
    return qty
assert amount_qty(49.99)==0 and amount_qty(10.)==400
def event(i,j,a,good,ts,st):
    op,cl,pc,fac=a
    if not good[i,j] or st[i,j]!=0 or not .902<op[i,j]/pc[i,j]<1.098:return 0.,"NO_FILL",None,0
    buy=op[i,j]*1.0005
    qty=amount_qty(buy)
    if qty<100:return 0.,"NO_CASH",None,0
    paid=qty*buy+commission(qty*buy)
    for e in range(i+4,i+15):
        if not good[e,j]:continue
        boundary=.952 if st[e,j]==1 else .902
        if cl[e,j]/pc[e,j]<=boundary:continue
        val=qty*cl[e,j]*(fac[e,j]/fac[i,j])*.9995
        proceeds=val-commission(val)-.0005*val
        return (proceeds-paid)/BUDGET,"CLOSED",e,qty
    return -paid/BUDGET,"UNRESOLVED",None,qty
def main():
    verify()
    lhb,target,dates=read_lhb()
    con=duckdb.connect()
    df=con.execute("""select code,d,op,hi,lo,cl,pc,vol,amt,tr,ts,st,fac from read_parquet(?) where d between ? and ? order by d,code""",[str(MA),START,END]).df()
    assert not df.duplicated(["code","d"]).any()
    df["date"]=pd.to_datetime(df.d).dt.strftime("%Y-%m-%d")
    D=sorted(df.date.unique());assert D==dates,("calendar mismatch",len(D),len(dates),sorted(set(D)^set(dates))[:20])
    codes=sorted(df.code.unique());C=[x.split(".")[-1] for x in codes]
    assert len(C)==len(set(C)) and all(CODE.fullmatch(x) for x in C)
    di={d:i for i,d in enumerate(D)};ci={c:i for i,c in enumerate(C)}
    ii=df.date.map(di).to_numpy();jj=df.code.map({x:j for j,x in enumerate(codes)}).to_numpy()
    shape=(len(D),len(C))
    def arr(c):
        x=np.full(shape,np.nan,dtype=np.float64);x[ii,jj]=pd.to_numeric(df[c],errors="coerce").to_numpy();return x
    op,hi,lo,cl,pc,vol,amt,tr,ts,st,fac=map(arr,["op","hi","lo","cl","pc","vol","amt","tr","ts","st","fac"])
    rows=len(df);del df,ii,jj
    good=(ts==1)&(op>0)&(cl>0)&(pc>0)&(hi>=np.maximum(op,cl))&(lo<=np.minimum(op,cl))&(lo>0)&(vol>0)&(amt>0)&(tr>=0)&(tr<=100)&(fac>0)&np.isfinite(st)
    clean=good&(st==0)
    mh=np.zeros(shape,dtype=np.int8);sh=np.zeros(shape,dtype=np.int8)
    miss_lhb=0
    for d,c in lhb:
        if c not in ci:miss_lhb+=1;continue
        mh[di[d],ci[c]]=1
    missing=[]
    for d,c in target:
        if c not in ci:missing.append((d,c));continue
        sh[di[d],ci[c]]=1
    assert not missing,("missing target identifiers",missing)
    # Eligible at T solely from trading status and data through T-1.
    eligible=(before(clean,20)==20)
    eligible[:20]=False
    ti,si=np.nonzero(eligible)
    lag=ti-1
    with np.errstate(divide="ignore",invalid="ignore"):
        X=np.column_stack([(cl[lag,si]/pc[lag,si]-1)*100,cl[lag,si],np.log(amt[lag,si]),tr[lag,si],
                           before(mh,5)[ti,si],before(mh,20)[ti,si],before(sh,5)[ti,si],before(sh,20)[ti,si]])
    assert np.isfinite(X).all()
    y=sh[ti,si]
    trmask=np.array(D)[ti]<SPLIT
    temask=~trmask
    splitidx=di[next(d for d in D if d>=SPLIT)]
    total_test=int(sh[splitidx:].sum());usable_test=int(y[temask].sum())
    coverage=usable_test/total_test
    info={"market_rows":rows,"stock_codes":len(C),"trading_dates":len(D),"market_lhb_missing_code":miss_lhb,"train_rows":int(trmask.sum()),"train_pos":int(y[trmask].sum()),"test_rows":int(temask.sum()),"test_pos":usable_test,"test_all_pos":total_test,"test_label_coverage":coverage,
          "test_days":len(D)-splitidx}
    print("UNIVERSE",json.dumps(info),flush=True)
    assert info["train_pos"]>=30 and usable_test>=30 and coverage>=.90,("sample gate",info)
    test_t=ti[temask];test_s=si[temask];test_y=y[temask]
    XT=X[temask];Xtr=X[trmask];yt=y[trmask]
    picks={};behavior={};daily_auc={};events={}
    total_test_days=len(D)-splitidx
    testdays=range(splitidx,len(D))
    for name,nf in VARIANTS.items():
        model=make_pipeline(StandardScaler(),LogisticRegression(C=1,class_weight="balanced",max_iter=1000,random_state=20261217))
        model.fit(Xtr[:,:nf],yt)
        score=model.predict_proba(XT[:,:nf])[:,1]
        sums={k:0 for k in (1,5,10)};den={k:0 for k in sums};random=0.;auc=[];pick=[];ev=[]
        for i in testdays:
            l=np.searchsorted(test_t,i,"left");r=np.searchsorted(test_t,i,"right")
            ids=test_s[l:r];v=score[l:r];labels=test_y[l:r]
            if not len(ids):
                pick.append(dict(date=D[i],code="",score=None,label=0))
                if i+14<len(D):ev.append(dict(date=D[i],code="",score=None,ret=0.,status="NO_CANDIDATE",exit=None,qty=0))
                continue
            order=np.lexsort((ids,-v))
            for k in sums:
                ix=order[:k];sums[k]+=int(labels[ix].sum());den[k]+=len(ix)
            random+=float(labels.sum())*min(10,len(ids))/len(ids)
            if labels.sum()>0 and labels.sum()<len(labels):auc.append((i,roc_auc_score(labels,v)))
            j0=ids[order[0]]
            pick.append(dict(date=D[i],code=C[j0],score=float(v[order[0]]),label=int(sh[i,j0])))
            if i+14>=len(D):continue
            eligible_cash=order[cl[i-1,ids[order]]<=45.]
            if not len(eligible_cash):
                ev.append(dict(date=D[i],code="",score=None,ret=0.,status="NO_CANDIDATE",exit=None,qty=0));continue
            k=eligible_cash[0];j=ids[k]
            ret,status,e,qty=event(i,j,(op,cl,pc,fac),good,ts,st)
            ev.append(dict(date=D[i],code=C[j],score=float(v[k]),ret=float(ret),status=status,exit=D[e] if e is not None else None,qty=qty))
        a=pd.Series(dict(auc),dtype=float);daily_auc[name]=a
        b={"auc":float(a.mean()),"auc_ci":boot(a),"target_dates":len(a),"top_hits":sums,"top_precision":{k:sums[k]/den[k] if den[k] else None for k in sums},"top_recall_all":{k:sums[k]/total_test for k in sums},"random_expected_top10_hits":random,"coefficients":dict(zip(NAMES[:nf],model[-1].coef_[0]))}
        behavior[name]=b
        pd.DataFrame(pick).to_csv(OUT/f"{name}_daily_top1.csv",index=False)
        frame=pd.DataFrame(ev);frame.to_csv(OUT/f"{name}_event_returns.csv",index=False);events[name]=frame.set_index("date")
        pd.DataFrame({"date":[D[i] for i in a.index],"auc":a.to_numpy()}).to_csv(OUT/f"{name}_auc.csv",index=False)
        print("BEHAVIOR",name,json.dumps(b,default=str),flush=True)
    a=daily_auc["FULL"]-daily_auc["BASE"];al=daily_auc["FULL"]-daily_auc["LHB"]
    assert a.notna().all() and al.notna().all()
    b_delta={"full_minus_base_auc":float(a.mean()),"ci":boot(a),"full_minus_lhb_auc":float(al.mean()),"lhb_ci":boot(al)}
    bpassed=behavior["FULL"]["auc"]>.60 and b_delta["ci"][0]>0 and behavior["FULL"]["top_hits"][10]>=behavior["BASE"]["top_hits"][10]
    rs={}
    for k,d in events.items():
        z=d.ret.to_numpy();rs[k]={"days":len(d),"mean":float(z.mean()),"ci":boot(z,20),"median":float(np.median(z)),"positive_day_rate":float((z>0).mean()),"statuses":d.status.value_counts().to_dict()}
    diff=events["FULL"].ret-events["BASE"].ret;diff_lhb=events["FULL"].ret-events["LHB"].ret
    assert diff.notna().all() and diff_lhb.notna().all()
    sub={"2025H2":float(diff[diff.index<"2026-01-01"].mean()),"2026YTD":float(diff[diff.index>="2026-01-01"].mean())}
    rd={"full_minus_base_mean":float(diff.mean()),"ci":boot(diff,20),"full_minus_lhb_mean":float(diff_lhb.mean()),"lhb_ci":boot(diff_lhb,20),"subperiod_delta":sub}
    rpassed=rs["FULL"]["ci"][0]>0 and rd["ci"][0]>0 and all(x>0 for x in sub.values()) and all(z["statuses"].get("UNRESOLVED",0)==0 for z in rs.values())
    s={"status":"RESEARCH_COMPLETE","universe":info,"behavior":behavior,"behavior_delta":b_delta,"behavior_gate":bool(bpassed),"returns":rs,"return_delta":rd,"return_gate":bool(rpassed),"next_phase":"FORWARD_OBSERVATION_CANDIDATE_ONLY" if bpassed and rpassed else "NO_FORWARD_QUALIFICATION"}
    dump("summary.json",s);print("FINAL",json.dumps(s,ensure_ascii=False,default=str),flush=True)
if __name__=="__main__":
    try:main()
    except Exception as e:
        dump("error.json",{"status":"DATA_OR_SAMPLE_GATE_FAILED","error":str(e)})
        raise
    finally:
        (OUT/"SHA256SUMS.txt").write_text("\n".join(sha(p)+"  "+p.name for p in sorted(OUT.iterdir()) if p.name!="SHA256SUMS.txt")+"\n")
