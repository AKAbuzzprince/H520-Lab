"""FRA05 weekly margin contraction: source gate then ONE pre-registered event test."""
from pathlib import Path
from collections import defaultdict, Counter
from decimal import Decimal as D
from datetime import date
from io import BytesIO
import re, math, time, json, hashlib, sys, csv
import requests, duckdb, pandas as pd, numpy as np
from fra01_engine_audit import Account, Opening, buy_order, sell_order, fen, fixtures

OUT=Path("fra05_results"); OUT.mkdir(exist_ok=True)
RAW=OUT/"snapshots"; RAW.mkdir(exist_ok=True)
START="2019-01-01"; END="2026-09-24"
SHA="95601e2f1f5b62595a80e735a52da3a64c7446ebe7f8c984e3394b96f90e4778"
URL="https://www.szse.cn/api/report/ShowReport"
RX=re.compile(r"(?:000|001|002|003)\d{3}")
def save(name,obj):
    (OUT/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False,default=str),encoding="utf8")
def done(gate,**kwargs):
    r=dict(gate=gate,experiment="FRA05/50",cutoff=END,source_sha256=SHA,
           actual_auction_fills=False,history_vintage_certified=False,account_validated=False,untouched_oos=False,**kwargs)
    save("report.json",r)
    print("FRA05_RESULT "+json.dumps(r,ensure_ascii=False,allow_nan=False,default=str),flush=True)
def sha(b): return hashlib.sha256(b).hexdigest()
def normhead(s):return re.sub(r"[\s（）()：:元]","",str(s)).strip()
def num(s):
    x=pd.to_numeric(s.astype(str).str.replace(",","",regex=False).str.strip(),errors="coerce")
    if not np.isfinite(x).all() or (x<0).any():raise ValueError("invalid_nonnegative_amount")
    return x.astype(float)
def parse(body,day,master):
    d=pd.read_excel(BytesIO(body),engine="openpyxl",dtype=str)
    heads={normhead(c):c for c in d.columns}
    if not {"证券代码","融资余额","融资买入额"}<=set(heads):
        raise ValueError("unexpected_columns_"+str(list(d.columns)))
    for key in ("交易日期","信用交易日期","日期"):
        if key in heads:
            dates=pd.to_datetime(d[heads[key]],errors="coerce").dt.strftime("%Y-%m-%d")
            if dates.isna().any() or not (dates==day).all():raise ValueError("date_mismatch")
    codes=d[heads["证券代码"]].astype(str).str.strip()
    if codes.str.fullmatch(r"\d{6}").ne(True).any() or codes.duplicated().any():
        raise ValueError("invalid_or_duplicate_security_codes")
    x=pd.DataFrame(dict(code=codes,balance=num(d[heads["融资余额"]]),buy=num(d[heads["融资买入额"]])))
    x=x[x.code.str.fullmatch(RX)].sort_values("code").reset_index(drop=True)
    if len(x)<100 or not (x.balance>0).any() or not (x.buy>0).any():
        raise ValueError("insufficient_mainboard_or_nonpositive_data")
    eligible=master.loc[master.listed<=day,"code"]
    coverage=float(x.code.isin(eligible).mean())
    if coverage<.99:raise ValueError("historical_list_mapping_below_99pct_"+str(coverage))
    canonical=sha(x.to_csv(index=False,float_format="%.8f").encode())
    return x,canonical,coverage
def get_weeks(db):
    days=[str(r[0])[:10] for r in db.execute("SELECT CAST(calendar_date AS DATE) FROM trade_calendar WHERE calendar_date BETWEEN ? AND ? AND TRY_CAST(is_trading_day AS INTEGER)=1 ORDER BY 1",[START,END]).fetchall()]
    assert days==sorted(set(days)) and days[-1]<=END
    cutoff_week=date.fromisoformat(END).isocalendar()[:2]
    groups={}
    for i,d in enumerate(days):
        w=date.fromisoformat(d).isocalendar()[:2]
        if w!=cutoff_week:groups[w]=(d,i+1)
    weeks=list(groups.values())
    assert len(weeks)<=420
    return days,weeks
def restore_seed(master,probes):
    root=Path("fra05_seed")
    # Immutable prior data-only run; original artifact was verified by sha256sum -c.
    pins=json.loads('{"2019-01-11":["3d85c29fe0223abf6b9ead72aa7a90233bc00b955d7728e978cd739a0704c57b","f0a72855613beb72ac20fd28b9d59eae7cd4d1e06671caef000e1de9c8f084d2",373],"2021-01-08":["b2625bb72b4ac43791aa5f5d668c7c92b80d46f3e66a1b6d0f0f769d0c6d3a0d","4c8767997d36053309f4155f342fecd238df2c5394dc76cd2d85e2b7d62315c6",602],"2021-01-15":["676a0e0979a06a5d881d2da62f5ee4da57023fdcd1bc60af2feee9426517b79c","6f2a0c5a00854c7acff98679e2a3e969c6546f14b9e54c0bc9cedeabd5a166d7",602],"2023-01-06":["f66a5a5e5241b1e0727c1b3860dd65a2cfc51474cd68343139bb6dc68b3951c9","0c7433ce9e484f4dc3c14f1f285c1c9256b74aef89e1c1c999dcfe23e0dbe19d",857],"2023-01-13":["644bc9f6f39c6d298618f549bc18c2d6f424e5bf9c3740936ce628069693637c","76933ee30431d04716c19e3da96f4d1bbd45977fa8930385d01fb989e94e6fb0",857],"2025-01-03":["94f89c5ca4851a2aea9da791b76c50a33e43d62ded7a61632c737caa89a87505","5757c7f2549b66b3d969d537a8a0e690c72dced5f09af9208e9feff94a3c4a6e",857],"2025-01-10":["48950e84273d03af25e1aa7d02bf83990fe0ade02a4d5c55b675869184496ef9","aa14baac9ab2221a7b25fbf39ca0dd8925cc400a8acd495c02dc0b8352ba6633",857],"2026-01-09":["8f103778bba6f5b7ba4e9f24a46e7ae1cf76a71a5b3e050ba6c3805e7e5c539c","6e23f62904d89d3c772658aade5e5a5343058873a538e1dcdb7039c31756bcda",875],"2026-01-16":["114a51170480a4934407dcf344773d21e42254591e121e88b468f1b7c27515c9","a908abdfb43103f27b03326b9f62f7021d33242f560e0c1f1bc4f98f5d1224da",876]}')
    old=json.loads((root/"source_records.json").read_text(encoding="utf8"))
    old_report=json.loads((root/"report.json").read_text(encoding="utf8"))
    assert old_report["gate"]=="BLOCK_DATA_COVERAGE"
    assert old_report["source"]["expected"]==395 and old_report["source"]["requested"]==10 and old_report["source"]["probe_valid"]==9
    assert len(old)==10 and set(pins)==set(probes)-{"2019-01-04"}
    failed=[r for r in old if not r["valid"]]
    assert len(failed)==1 and failed[0]["day"]=="2019-01-04" and "ConnectionResetError" in failed[0]["error"]
    assert all(r["day"]<=END for r in old)
    records={}; snapshots={}; seen={}
    for r in old:
        if not r["valid"]:continue
        day=r["day"]; body=(root/"snapshots"/(day+".xlsx")).read_bytes()
        x,h,coverage=parse(body,day,master)
        assert [sha(body),h,len(x)]==pins[day]
        assert r["xlsx_sha256"]==sha(body) and r["canonical_sha256"]==h and coverage==1.0
        assert h not in seen
        records[day]=dict(r,origin="prior_run_50516678540_reverified")
        snapshots[day]=x;seen[h]=day
        (RAW/(day+".xlsx")).write_bytes(body)
    assert set(snapshots)==set(pins)
    save("prior_source_records.json",old)
    print("FRA05R_REUSED",json.dumps({"run":50516678540,"artifact":17320978413,"snapshots":len(snapshots),"rows":sum(len(x) for x in snapshots.values()),"retry_date":"2019-01-04"}),flush=True)
    return records,snapshots,seen

def acquire(db,weeks):
    master=db.execute("""SELECT right(baostock_code,6) code,CAST(list_date AS VARCHAR) listed
    FROM security_master WHERE regexp_full_match(baostock_code,'sz[.](000|001|002|003)[0-9]{3}')
    AND list_date<=?""",[END]).df()
    assert len(master)>1000
    days=[d for d,k in weeks]
    probes=[]
    for y in ("2019","2021","2023","2025","2026"):
        probes.extend([d for d in days if d[:4]==y][:2])
    assert len(probes)==10 and len(set(probes))==10
    order=probes+[d for d in days if d not in probes]
    session=requests.Session()
    session.headers.update({"Referer":"https://www.szse.cn/disclosure/margin/margin/index.html",
                            "User-Agent":"FRA05 historical academic research/1.0","Accept":"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet, */*"})
    records,snapshots,seen=restore_seed(master,probes)
    reused=len(records); requested_now=0; t0=time.monotonic(); halted=None
    for i,day in enumerate(order):
        if day>END:raise AssertionError("sealed_date")
        if day in snapshots:continue
        if time.monotonic()-t0>18*60:
            halted="wall_budget"; break
        if i==10 and not all(p in snapshots for p in probes):
            halted="pilot_failed"; break
        rec={"day":day,"valid":False,"probe":day in probes,"origin":"authorized_single_retry" if day=="2019-01-04" else "first_request"}
        records[day]=rec; requested_now+=1
        try:
            r=session.get(URL,params={"SHOWTYPE":"xlsx","CATALOGID":"1837_xxpl","txtDate":day,
                       "tab2PAGENO":"1","TABKEY":"tab2"},timeout=(8,15),allow_redirects=False)
            rec["status"]=r.status_code
            if r.status_code in (401,403,429):
                halted="source_http_"+str(r.status_code);break
            r.raise_for_status()
            if r.status_code!=200:raise ValueError("not_http_200")
            if not r.content.startswith(b"PK"):raise ValueError("not_xlsx")
            x,h,coverage=parse(r.content,day,master)
            if h in seen:
                prior=seen[h];records[prior]["valid"]=False;records[prior]["error"]="duplicate_snapshot_with_"+day
                snapshots.pop(prior,None)
                raise ValueError("duplicate_snapshot_"+prior)
            seen[h]=day
            rec.update(valid=True,rows=len(x),canonical_sha256=h,xlsx_sha256=sha(r.content),mapping_coverage=coverage)
            snapshots[day]=x
            (RAW/(day+".xlsx")).write_bytes(r.content)
        except Exception as e:
            rec["error"]=(type(e).__name__+": "+str(e))[:350]
        finally:
            if (i<10 or i%20==0):print("FRA05_SOURCE",json.dumps(rec,ensure_ascii=False),flush=True)
            time.sleep(1.25)
        if day=="2019-01-04" and day not in snapshots:
            halted=halted or "authorized_retry_failed";break
    session.close()
    counts={}
    for day in days:
        a=counts.setdefault(day[:4],{"expected":0,"valid":0})
        a["expected"]+=1; a["valid"]+=int(day in snapshots)
    for a in counts.values():a["coverage"]=a["valid"]/a["expected"]
    report={"requested":len(records),"requested_this_run":requested_now,"reused":reused,"expected":len(days),"valid":len(snapshots),"probes":probes,
            "probe_valid":sum(p in snapshots for p in probes),"yearly":counts,"halted":halted,
            "source":"SZSE official requested-date XLSX, historical response dates not independently vintage-certified"}
    save("source_records.json",list(records.values()));save("source_report.json",report)
    print("FRA05_SOURCE_GATE",json.dumps(report),flush=True)
    passed=not halted and report["probe_valid"]==10 and all(x["coverage"]>=.99 for x in counts.values())
    return snapshots,report,passed
def features(db,days,weeks,snap):
    # Each week is constructed only from two adjacent official snapshots and the already-known bars.
    # Calendar support is the only future-window admission criterion.
    candidates=[]
    for (p,k0),(d,k) in zip(weeks,weeks[1:]):
        if k+11>len(days) or p not in snap or d not in snap:continue
        # A full closed market week can result in >7 calendar days; require adjacent ISO Mondays.
        a=date.fromisoformat(p); b=date.fromisoformat(d)
        if ((b.toordinal()-b.weekday())-(a.toordinal()-a.weekday()))!=7:continue
        x=snap[p][["code","balance"]].merge(snap[d][["code","balance"]],on="code",validate="one_to_one",suffixes=("_prev","_cur"))
        x["k0"]=k0;x["k"]=k;x["day"]=d
        candidates.append(x)
    if not candidates:return pd.DataFrame()
    db.register("debt_input",pd.concat(candidates,ignore_index=True))
    db.register("calendar_input",pd.DataFrame({"k":range(1,len(days)+1),"day":days}))
    db.execute("CREATE TEMP TABLE cal AS SELECT k,CAST(day AS DATE) d FROM calendar_input")
    db.execute("""CREATE TEMP TABLE acts AS SELECT DISTINCT security_id,CAST(ex_date AS DATE) d FROM adj_factors
    WHERE ex_date BETWEEN '2019-01-01' AND '2026-09-24'""")
    db.execute("""CREATE TEMP TABLE raw AS
      SELECT b.security_id,right(s.baostock_code,6) code,c.k,c.d,
        TRY_CAST(s.list_date AS DATE) listed,
        TRY_CAST(b.open AS DECIMAL(18,6)) op,TRY_CAST(b.preclose AS DECIMAL(18,6)) pc,
        TRY_CAST(b.close AS DECIMAL(18,6)) cl,TRY_CAST(b.high AS DECIMAL(18,6)) hi,TRY_CAST(b.low AS DECIMAL(18,6)) lo,
        TRY_CAST(b.amount AS DOUBLE) am,TRY_CAST(b.volume AS DOUBLE) vol,
        COALESCE(TRY_CAST(b.tradestatus AS INTEGER)=1,false) traded,
        COALESCE(TRY_CAST(b.adjustflag AS INTEGER)=3 AND TRY_CAST(b.isST AS INTEGER)=0,false) normal,
        a.security_id IS NOT NULL AS action
      FROM bars b JOIN cal c ON CAST(b.trade_date AS DATE)=c.d
      JOIN security_master s USING(security_id)
      LEFT JOIN acts a ON b.security_id=a.security_id AND c.d=a.d
      WHERE b.trade_date BETWEEN '2019-01-01' AND '2026-09-24'
        AND regexp_full_match(s.baostock_code,'sz[.](000|001|002|003)[0-9]{3}')""")
    assert db.execute("SELECT count(*) FROM (SELECT security_id,k FROM raw GROUP BY 1,2 HAVING count(*)>1)").fetchone()[0]==0
    df=db.execute("""WITH good AS (
      SELECT * FROM raw WHERE traded AND normal AND NOT action AND datediff('day',listed,d)>=365
      AND pc>0 AND op>0 AND cl>0 AND lo>0 AND hi>=greatest(op,cl) AND lo<=least(op,cl)
      AND hi<=greatest(round(pc*1.10,2),pc+0.01) AND lo>=greatest(0.01,least(round(pc*0.90,2),pc-0.01))
      AND am>0 AND isfinite(am) AND vol>0
      AND pc=round(pc,2) AND cl=round(cl,2) AND op=round(op,2)
    ), v AS (
      SELECT d.k,d.k0,d.day,d.code,g.security_id,d.balance_prev,d.balance_cur,
        exp(sum(ln(CAST(g.cl AS DOUBLE)/CAST(g.pc AS DOUBLE))) FILTER(WHERE g.k<=d.k))-1 AS ret,
        sum(g.am) FILTER(WHERE g.k<=d.k) AS amt,
        max(g.cl) FILTER(WHERE g.k=d.k+1) AS ref,
        count(*) AS n
      FROM debt_input d JOIN good g ON g.code=d.code AND g.k BETWEEN d.k0+1 AND d.k+1
      GROUP BY d.k,d.k0,d.day,d.code,g.security_id,d.balance_prev,d.balance_cur
    ) SELECT *, (balance_prev-balance_cur)/amt AS shrink FROM v
      WHERE n=k-k0+1 AND amt>0 AND ref>0 ORDER BY k,code""").df()
    assert not df.duplicated(["k","code"]).any()
    return df
def match(df):
    pairs=[];n_target=0;weeks=[]
    for k,g in df.groupby("k",sort=True):
        g=g.sort_values(["ret","code"],kind="stable")
        weak=g.iloc[:math.floor(len(g)*.2)]
        weak=weak[weak.ret<0].sort_values(["shrink","code"],ascending=[False,True],kind="stable")
        top=weak.iloc[:math.floor(len(weak)*.2)]
        target=top[top.shrink>0]
        control=weak[weak.shrink<=0]
        avail={r.code:r for r in control.itertuples(index=False)}
        n_target+=len(target);n_pair=0
        for r in target.itertuples(index=False):
            near=[q for q in avail.values() if abs(q.ret-r.ret)<=.01]
            if not near:continue
            q=min(near,key=lambda z:(abs(z.ret-r.ret),z.code));del avail[q.code]
            pair=len(pairs)//2+1
            for group,h in (("TARGET",r),("CONTROL",q)):
                pairs.append(dict(pair=pair,group=group,k=int(k),day=str(h.day),code=h.code,security_id=h.security_id,
                                  ret=float(h.ret),shrink=float(h.shrink),ref=float(h.ref)))
            n_pair+=1
        weeks.append(dict(k=int(k),day=str(g.day.iloc[0]),eligible=len(g),weak=len(weak),target=len(target),paired=n_pair))
    pd.DataFrame(weeks).to_csv(OUT/"weekly_support.csv",index=False)
    return pd.DataFrame(pairs),n_target
def trade(row,rs):
    # rows cover signal+2 through signal+11, regardless of fills.
    assert len(rs)==10
    a=Account()
    def opening(r):
        step,day,op,pc,cl,traded,normal,action=r
        return Opening(str(day),op,pc,traded,normal,action)
    decision=row["decision"]; ref=D(str(row["ref"]))
    b=buy_order(decision,str(rs[0][1]),ref,20000)
    reason=a.fill(b,opening(rs[0]))
    result=dict(row,quantity=b.quantity,buy_reason=reason,bought=reason=="PROXY_FILL",
                unresolved=False,net_return=0.,exit_reason=None,exit_date=None,exit_attempts=0,fees=0.)
    if not result["bought"]:return result
    last=rs[0][4];prev=str(rs[0][1])
    if last is None or last<=0 or fen(last)!=last:
        return dict(result,unresolved=True,net_return=None,exit_reason="ENTRY_CLOSE_UNRESOLVED",fees=float(a.fees))
    for r in rs[1:]:
        step,day,op,pc,cl,traded,normal,action=r;day=str(day)
        if action:
            result["exit_reason"]="CORPORATE_ACTION_UNRESOLVED";break
        if step>=7:result["exit_attempts"]+=1
        if not traded or op is None:
            if step>=7:result["exit_reason"]="NO_OBSERVED_OPEN"
            prev=day;continue
        if not normal or pc is None or pc!=last:
            result["exit_reason"]="REGIME_OR_REFERENCE_UNRESOLVED";break
        if step>=7:
            sr=a.fill(sell_order(prev,day,last,a.shares()),opening(r));result["exit_reason"]=sr
            if sr=="PROXY_FILL":
                result.update(exit_date=day,net_return=float(a.cash/D(20000)-1));break
            if sr!="SELL_LIMIT_OR_QUEUE":break
        if cl is None or cl<=0 or fen(cl)!=cl:
            result["exit_reason"]="MARK_UNRESOLVED";break
        last=cl;prev=day
    if a.shares():result.update(unresolved=True,net_return=None)
    result["fees"]=float(a.fees)
    return result
def run_events(db,days,weeks,snap,source):
    df=features(db,days,weeks,snap)
    if df.empty:return done("BLOCK_DATA_OR_SAMPLE",source=source,reason="no_features")
    pairs,nt=match(df)
    if pairs.empty:return done("BLOCK_DATA_OR_SAMPLE",source=source,eligible_rows=len(df),target_candidates=nt,reason="no_matches")
    pairs["decision"]=pairs.k.map(lambda k:days[k]);pairs["eid"]=range(1,len(pairs)+1)
    pairs.to_csv(OUT/"pairs.csv",index=False)
    db.register("pair_input",pairs)
    cur=db.execute("""SELECT p.eid,c.k-p.k AS step,c.d,r.op,r.pc,r.cl,
         COALESCE(r.traded,false),COALESCE(r.normal,false),a.security_id IS NOT NULL
       FROM pair_input p JOIN cal c ON c.k BETWEEN p.k+2 AND p.k+11
       LEFT JOIN raw r ON r.security_id=p.security_id AND r.k=c.k
       LEFT JOIN acts a ON a.security_id=p.security_id AND a.d=c.d
       ORDER BY p.eid,step""")
    results=[]
    for row in pairs.to_dict("records"):
        rr=cur.fetchmany(10)
        assert len(rr)==10 and all(r[0]==row["eid"] for r in rr) and [r[1] for r in rr]==list(range(2,12))
        results.append(trade(row,[r[1:] for r in rr]))
    assert not cur.fetchmany(1)
    e=pd.DataFrame(results);e.to_csv(OUT/"events.csv",index=False)
    e["stress"]=np.where(e.unresolved,np.where(e.group=="TARGET",-1.,1.),e.net_return)
    w=e.groupby(["day","group"]).stress.mean().unstack()
    assert w.notna().all().all()
    w["spread"]=w.TARGET-w.CONTROL;w.to_csv(OUT/"weekly_returns.csv")
    stats={}
    for group,g in e.groupby("group"):
        good=g[~g.unresolved]
        stats[group]={"events":len(g),"bought":int(g.bought.sum()),"entry_rate":float(g.bought.mean()),
          "unresolved":int(g.unresolved.sum()),"unresolved_rate":float(g.unresolved.mean()),
          "resolved_itt_mean":float(good.net_return.mean()) if len(good) else None,
          "delayed_exits":int((g.exit_date.notna()&(g.exit_attempts>1)).sum())}
    by_month=w.groupby(w.index.str[:7])
    m=np.array([[g.TARGET.sum(),g.spread.sum(),len(g)] for _,g in by_month])
    lt=ls=None
    if len(m)>=12:
        rng=np.random.default_rng(520);sel=rng.integers(0,len(m),size=(5000,len(m)))
        sums=m[sel].sum(axis=1);lt,ls=map(float,np.quantile(sums[:,:2]/sums[:,2,None],.05,axis=0))
    coverage=(len(pairs)/2)/nt if nt else 0.
    adequate=len(w)>=100 and len(m)>=12 and stats["TARGET"]["bought"]>=200 and coverage>=.5 and all(s["unresolved_rate"]<=.005 for s in stats.values())
    gate="BLOCK_DATA_OR_SAMPLE" if not adequate else ("PASS_MECHANISM_MVP_ONLY" if lt>0 and ls>0 else "TERMINATE_HYPOTHESIS")
    done(gate,source=source,eligible_rows=len(df),target_candidates=nt,paired_weeks=len(w),paired_events=len(pairs)//2,
         matched_fraction=coverage,months=len(m),stats=stats,stressed_target=float(w.TARGET.mean()),
         stressed_control=float(w.CONTROL.mean()),stressed_spread=float(w.spread.mean()),lower_target=lt,lower_spread=ls)
def main(path):
    assert hashlib.file_digest(open(path,"rb"),"sha256").hexdigest()==SHA
    assert all(t["pass"] for t in fixtures())
    db=duckdb.connect(path,read_only=True)
    db.execute("SET memory_limit='3GB'");db.execute("SET threads=4")
    days,weeks=get_weeks(db)
    snaps,source,passed=acquire(db,weeks)
    if not passed:done("BLOCK_DATA_COVERAGE",source=source)
    else:run_events(db,days,weeks,snaps,source)
    db.close()
if __name__=="__main__":main(sys.argv[1])
