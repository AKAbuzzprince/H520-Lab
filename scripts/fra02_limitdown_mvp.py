"""FRA-02 single frozen daily event test; no tuning, no live or account claims."""
from pathlib import Path
from decimal import Decimal as D
from collections import defaultdict, Counter
from itertools import groupby
import csv, json, sys, hashlib
import duckdb, numpy as np
from fra01_engine_audit import Account, Opening, buy_order, sell_order, fen

OUT=Path("fra02_results");OUT.mkdir(exist_ok=True)
START="2019-01-01"; END="2026-09-24"
SOURCE="95601e2f1f5b62595a80e735a52da3a64c7446ebe7f8c984e3394b96f90e4778"
def make_rows(path):
    assert hashlib.file_digest(open(path,"rb"),"sha256").hexdigest()==SOURCE
    db=duckdb.connect(path,read_only=True)
    db.execute("""
    CREATE TEMP TABLE cal AS
      SELECT CAST(calendar_date AS DATE) AS d, row_number() OVER(ORDER BY CAST(calendar_date AS DATE)) AS k
      FROM trade_calendar WHERE calendar_date BETWEEN '2019-01-01' AND '2026-09-24'
        AND TRY_CAST(is_trading_day AS INTEGER)=1
    """)
    db.execute("""
    CREATE TEMP TABLE actions AS SELECT DISTINCT security_id, CAST(ex_date AS DATE) d
        FROM adj_factors WHERE ex_date BETWEEN '2019-01-01' AND '2026-09-24'
    """)
    db.execute("""
    CREATE TEMP TABLE events AS
    WITH raw AS (
      SELECT b.security_id,s.baostock_code AS code,c.d,c.k,
       TRY_CAST(b.preclose AS DECIMAL(18,2)) AS pc,
       TRY_CAST(b.close AS DECIMAL(18,2)) AS cl,
       TRY_CAST(b.open AS DECIMAL(18,2)) AS op,
       TRY_CAST(b.high AS DECIMAL(18,2)) AS hi,
       TRY_CAST(b.low AS DECIMAL(18,2)) AS lw
      FROM bars b JOIN cal c ON CAST(b.trade_date AS DATE)=c.d
      JOIN security_master s USING(security_id)
      WHERE b.trade_date BETWEEN '2019-01-01' AND '2026-09-24'
        AND regexp_matches(s.baostock_code, '^(sh[.](600|601|603|605)|sz[.](000|001|002|003))[0-9]{3}$')
        AND datediff('day',TRY_CAST(s.list_date AS DATE),c.d)>=365
        AND TRY_CAST(b.adjustflag AS INTEGER)=3 AND TRY_CAST(b.tradestatus AS INTEGER)=1
        AND TRY_CAST(b.isST AS INTEGER)=0 AND TRY_CAST(b.amount AS DOUBLE)>0 AND TRY_CAST(b.volume AS DOUBLE)>0
        AND NOT EXISTS(SELECT 1 FROM actions a WHERE a.security_id=b.security_id AND a.d=c.d)
        AND c.k+6<=(SELECT max(k) FROM cal)
    ), screened AS (
      SELECT *,greatest(0.01,least(round(pc*0.90,2),pc-0.01)) AS dn,
      greatest(round(pc*1.10,2),pc+0.01) AS up
      FROM raw
      WHERE pc>0 AND cl>0 AND op>0 AND lw>0 AND hi>=greatest(cl,op) AND lw<=least(cl,op)
    )
    SELECT row_number() OVER(ORDER BY d,security_id) AS eid, security_id,code,d,k,cl,pc,
      CASE WHEN cl=dn THEN 'LIMIT' ELSE 'NEAR' END AS grp
    FROM screened
    WHERE lw>=dn AND hi<=up AND (cl=dn OR (cl>dn AND cl<=pc*0.92))
    """)
    print("FRA02_EVENT_COUNTS "+json.dumps(db.execute("SELECT grp,count(*),count(distinct d) FROM events GROUP BY 1 ORDER BY 1").fetchall(),default=str),flush=True)
    q="""
    SELECT e.eid,e.code,e.d,e.grp,e.cl,x.k-e.k AS step,x.d AS day,
      TRY_CAST(b.open AS DECIMAL(18,6)) AS op,
      TRY_CAST(b.close AS DECIMAL(18,6)) AS cl2,
      TRY_CAST(b.preclose AS DECIMAL(18,6)) AS pc2,
      COALESCE(TRY_CAST(b.tradestatus AS INTEGER)=1,false) AS tradable,
      COALESCE(TRY_CAST(b.isST AS INTEGER)=0 AND TRY_CAST(b.adjustflag AS INTEGER)=3,false) AS normal,
      a.security_id IS NOT NULL AS action
    FROM events e JOIN cal x ON x.k BETWEEN e.k+1 AND e.k+6
    LEFT JOIN bars b ON b.security_id=e.security_id AND CAST(b.trade_date AS DATE)=x.d AND b.trade_date BETWEEN '2019-01-01' AND '2026-09-24'
    LEFT JOIN actions a ON a.security_id=e.security_id AND a.d=x.d
    ORDER BY e.eid,step
    """
    cur=db.execute(q)
    def stream():
        while True:
            chunk=cur.fetchmany(20000)
            if not chunk: break
            yield from chunk
    yield from stream()
    db.close()

def simulate(rs):
    eid,code,signal,grp,ref,*_=rs[0]
    assert [r[5] for r in rs]==list(range(1,7)), (eid,len(rs))
    a=Account(); signal=str(signal); d1=str(rs[0][6])
    b=buy_order(signal,d1,ref,20000)
    def opening(r): return Opening(str(r[6]),r[7],r[9],r[10],r[11],r[12])
    br=a.fill(b,opening(rs[0]))
    result={"eid":eid,"code":code,"signal_date":signal,"group":grp,"signal_close":str(ref),
      "quantity":b.quantity,"buy_reason":br,"bought":False,"entry_date":None,"entry_price":None,
      "exit_date":None,"exit_price":None,"exit_attempts":0,"exit_reason":None,"unresolved":False,"net_return":0.0,"fees":0.0}
    if br!="PROXY_FILL": return result
    result.update(bought=True,entry_date=d1,entry_price=float(rs[0][7]))
    # Signal-date quantity and order are fixed. Next day's closing mark becomes known after the fill.
    last=rs[0][8]
    prev=d1
    if last is None or last<=0 or fen(last)!=last:
        result.update(unresolved=True,net_return=None,exit_reason="ENTRY_CLOSE_UNRESOLVED",fees=float(a.fees))
        return result
    for r in rs[1:]:
        day=str(r[6])
        result["exit_attempts"]+=1
        if r[12]:
            result.update(unresolved=True,net_return=None,exit_reason="CORPORATE_ACTION_UNRESOLVED")
            break
        # Missing/ halted row: no evidence for a fill. Do not reset the last known raw close.
        if not r[10] or r[7] is None:
            result["exit_reason"]="NO_OBSERVED_OPEN"
            prev=day
            continue
        if not r[11] or r[9] is None or r[9]!=last:
            result.update(unresolved=True,net_return=None,exit_reason="REGIME_OR_REFERENCE_UNRESOLVED")
            break
        s=sell_order(prev,day,last,a.shares())
        sr=a.fill(s,opening(r)); result["exit_reason"]=sr
        if sr=="PROXY_FILL":
            result.update(exit_date=day,exit_price=float(r[7]),net_return=float(a.cash/D(20000)-1))
            break
        if sr in ("INVALID_LIMIT_OR_TICK","REGIME_UNRESOLVED","REFERENCE_CHANGED_UNRESOLVED","CORPORATE_ACTION_UNRESOLVED"):
            result.update(unresolved=True,net_return=None)
            break
        if r[8] is None or r[8]<=0 or fen(r[8])!=r[8]:
            result.update(unresolved=True,net_return=None,exit_reason="LATER_CLOSE_UNRESOLVED")
            break
        last=r[8];prev=day
    if a.shares():
        result.update(unresolved=True,net_return=None)
    result["fees"]=float(a.fees)
    return result

def main(path):
    daily=defaultdict(lambda:defaultdict(list))
    reason=Counter(); last_id=None; count=0
    with (OUT/"events.csv").open("w",newline="",encoding="utf8") as f:
      writer=None
      for eid,group in groupby(make_rows(path),key=lambda r:r[0]):
        if last_id is not None: assert eid==last_id+1
        last_id=eid
        v=simulate(list(group)); count+=1
        if writer is None: writer=csv.DictWriter(f,fieldnames=list(v));writer.writeheader()
        writer.writerow(v)
        daily[v["signal_date"]][v["group"]].append(v)
        reason[(v["group"],"buy",v["buy_reason"])]+=1
        if v["bought"]: reason[(v["group"],"exit",v["exit_reason"])]+=1
    assert count>0
    paired=[]; pool={g:[] for g in ("LIMIT","NEAR")}; allpool={g:[] for g in pool}
    for day,gs in sorted(daily.items()):
        for g,vs in gs.items():allpool[g].extend(vs)
        if not all(g in gs for g in pool):continue
        row={"date":day}
        for g in pool:
            vs=gs[g];pool[g].extend(vs)
            # All events stay in the denominator. Unresolved are stressed against the hypothesis.
            vals=[(-1.0 if g=="LIMIT" else 1.0) if v["unresolved"] else v["net_return"] for v in vs]
            row[g]=float(np.mean(vals));row[g+"_n"]=len(vs)
        row["spread"]=row["LIMIT"]-row["NEAR"];paired.append(row)
    def stats(vs):
        n=len(vs); bought=sum(v["bought"] for v in vs);un=sum(v["unresolved"] for v in vs)
        resolved=[v["net_return"] for v in vs if not v["unresolved"]]
        return {"events":n,"bought":bought,"entry_rate":bought/n if n else None,
                "unresolved":un,"unresolved_rate":un/n if n else None,
                "resolved_itt_event_mean":float(np.mean(resolved)) if resolved else None,
                "delayed_sold":sum(bool(v["exit_date"]) and v["exit_attempts"]>1 for v in vs),
                "filled_sold":sum(bool(v["exit_date"]) for v in vs)}
    s={g:stats(pool[g]) for g in pool}; full={g:stats(allpool[g]) for g in pool}
    with (OUT/"daily.csv").open("w",newline="",encoding="utf8") as f:
        if paired: w=csv.DictWriter(f,fieldnames=list(paired[0]));w.writeheader();w.writerows(paired)
    month=defaultdict(list)
    for r in paired: month[r["date"][:7]].append(r)
    target=spread=lo_t=lo_s=ctrl=None
    if paired:
        target=float(np.mean([r["LIMIT"] for r in paired]));ctrl=float(np.mean([r["NEAR"] for r in paired]));spread=target-ctrl
    if len(month)>=12:
        m=np.array([[sum(r["LIMIT"] for r in rs),sum(r["spread"] for r in rs),len(rs)] for rs in month.values()])
        rng=np.random.default_rng(520)
        selection=rng.integers(0,len(m),size=(5000,len(m)))
        totals=m[selection].sum(axis=1)
        lo_t,lo_s=map(float,np.quantile(totals[:,:2]/totals[:,2,None],.05,axis=0))
    adequate=len(paired)>=100 and s["LIMIT"]["bought"]>=200 and len(month)>=12
    quality=all(s[g]["unresolved_rate"] is not None and s[g]["unresolved_rate"]<=.005 for g in s)
    gate="BLOCK_DATA_OR_SAMPLE" if not adequate or not quality else ("PASS_MECHANISM_MVP_ONLY" if lo_t>0 and lo_s>0 else "TERMINATE_HYPOTHESIS")
    report={"gate":gate,"source_sha256":SOURCE,"sample_start":START,"cutoff":END,
       "paired_dates":len(paired),"month_clusters":len(month),"all_event_counts":full,"paired_event_counts":s,
       "target_stressed_daily_mean":target,"control_stressed_daily_mean":ctrl,"spread_stressed_daily_mean":spread,
       "target_one_sided_95_lower":lo_t,"spread_one_sided_95_lower":lo_s,
       "reason_counts": [{"group":k[0],"phase":k[1],"reason":k[2],"n":v} for k,v in reason.items()],
       "exact_auction_fill":False,"account_validated":False,"untouched_oos":False}
    print("FRA02_RESULT "+json.dumps(report,allow_nan=False),flush=True)
    (OUT/"report.json").write_text(json.dumps(report,indent=2,allow_nan=False),encoding="utf8")

if __name__=="__main__": main(sys.argv[1])
