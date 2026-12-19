import duckdb, numpy as np, pandas as pd, json, hashlib
from pathlib import Path
O=Path('data-core')
c=duckdb.connect('ashare.duckdb',read_only=True)
c.execute("SET memory_limit='5GB'")
c.execute("SET threads=4")
def emit(k,x):
    s=json.dumps(x,default=lambda v:v.item() if isinstance(v,np.generic) else str(v),allow_nan=False)
    print(k,s,flush=True)
    with (O/'results.jsonl').open('a') as f:f.write(json.dumps({'tag':k,'result':json.loads(s)})+'\n')
def report(k,sql):
    d=c.execute(sql).df()
    d.to_csv(O/(k+'.csv'),index=False)
    emit(k,json.loads(d.to_json(orient='records',date_format='iso')))
emit('DATA_CORE_V12_PROTOCOL',{'source_sha256':'95601e2f1f5b62595a80e735a52da3a64c7446ebe7f8c984e3394b96f90e4778','scope':'historical mainboard; 2010 warmup, 2011-01-04 to 2026-09-24 development only','version':'CLEAN_CANDIDATE_V1.2','raw':'unadjusted source rows preserved; source flag 3 required for analytic price','price':'reference-close chain within continuous valid segments; initial factor appearance may reconnect provisionally only if valid adjacent raw bars and vendor pctChg agrees; all other >50bp bridge anomalies break segment','returns':'quote return close/preclose is not necessarily economic holding-period return; no analytical returns across gaps or quarantine; raw OHLC for execution, segment-relative analytical OHLC for factors, no mixing units','gates':'unique key, positive finite scaled prices, valid source flag, reference return check, adjacency, segment boundary isolation; external corporate action authentication not complete','status':'RESEARCH_ONLY, NOT_CERTIFIED, no alpha tests, no frozen protocol changes'})
report('SCHEMA',"SELECT table_name,column_name,data_type FROM information_schema.columns WHERE table_name IN ('bars','adj_factors','security_master','trade_calendar') ORDER BY table_name,ordinal_position")
report('KEYS',"""SELECT 'bars' AS tbl,count(*) AS duplicates FROM (SELECT security_id,trade_date FROM bars WHERE trade_date<=DATE '2026-09-24' GROUP BY 1,2 HAVING count(*)>1)
UNION ALL SELECT 'adj_factors',count(*) FROM (SELECT security_id,ex_date FROM adj_factors WHERE ex_date<=DATE '2026-09-24' GROUP BY 1,2 HAVING count(*)>1)
UNION ALL SELECT 'security_master',count(*) FROM (SELECT security_id FROM security_master GROUP BY 1 HAVING count(*)>1)
UNION ALL SELECT 'trade_calendar',count(*) FROM (SELECT calendar_date FROM trade_calendar WHERE calendar_date<=DATE '2026-09-24' GROUP BY 1 HAVING count(*)>1)""")
assert c.execute("SELECT count(*) FROM (SELECT security_id,trade_date FROM bars WHERE trade_date<=DATE '2026-09-24' GROUP BY 1,2 HAVING count(*)>1)").fetchone()[0]==0
assert c.execute("SELECT count(*) FROM (SELECT security_id,ex_date FROM adj_factors WHERE ex_date<=DATE '2026-09-24' GROUP BY 1,2 HAVING count(*)>1)").fetchone()[0]==0
cols={x[0].lower():x[0] for x in c.execute('DESCRIBE bars').fetchall()}
pct='b."'+cols['pctchg']+'"' if 'pctchg' in cols else 'CAST(NULL AS DOUBLE)'
c.execute("""CREATE TEMP TABLE cal AS SELECT calendar_date,row_number() OVER(ORDER BY calendar_date) AS k FROM trade_calendar WHERE is_trading_day=1 AND calendar_date BETWEEN DATE '2010-01-04' AND DATE '2026-09-24'""")
c.execute("""CREATE TEMP TABLE scope AS SELECT security_id,baostock_code,list_date,delist_date FROM security_master WHERE list_date<=DATE '2026-09-24' AND (delist_date IS NULL OR delist_date>=DATE '2011-01-04') AND regexp_full_match(baostock_code,'(sz[.]00[0-3]|sh[.]60[0135])[0-9]{3}')""")
c.execute(f"""CREATE TEMP TABLE base AS
WITH b0 AS (SELECT b.security_id,s.baostock_code AS code,b.trade_date,cal.k,b.open,b.high,b.low,b.close,b.preclose,b.volume,b.amount,b.turn,b.tradestatus,b.isST,b.adjustflag,{pct} AS pctchg
FROM bars b JOIN scope s USING(security_id) JOIN cal ON cal.calendar_date=b.trade_date
WHERE b.trade_date>=s.list_date AND (s.delist_date IS NULL OR b.trade_date<=s.delist_date)),
f0 AS (SELECT * FROM adj_factors WHERE ex_date<=DATE '2026-09-24')
SELECT b0.*,f0.ex_date,coalesce(f0.back_factor,1.0) AS factor,f0.back_factor IS NULL AS factor_missing
FROM b0 ASOF LEFT JOIN f0 ON b0.security_id=f0.security_id AND b0.trade_date>=f0.ex_date""")
c.execute("""CREATE TEMP TABLE aligned AS WITH a AS (
SELECT *,coalesce(tradestatus=1 AND isfinite(open) AND isfinite(high) AND isfinite(low) AND isfinite(close) AND isfinite(preclose) AND least(open,high,low,close,preclose)>0 AND high>=greatest(open,close) AND low<=least(open,close) AND volume>0 AND amount>0,false) AS raw_ok,
coalesce(isfinite(factor) AND factor>0,false) AS fac_ok FROM base),
b AS (SELECT *,lag(k) OVER w AS pk,lag(close) OVER w AS pcl,lag(factor) OVER w AS pf,lag(raw_ok) OVER w AS prior_raw,lag(fac_ok) OVER w AS prior_fac,lag(tradestatus) OVER w AS prior_status FROM a WINDOW w AS(PARTITION BY security_id ORDER BY k)),
z AS (SELECT *,coalesce(raw_ok AND prior_raw AND k=pk+1,false) AS pair,
CASE WHEN raw_ok AND prior_raw AND k=pk+1 AND fac_ok AND prior_fac THEN preclose*factor/(pcl*pf)-1 END AS bridge_error,
CASE WHEN raw_ok AND prior_raw AND k=pk+1 THEN preclose/pcl-1 END AS reference_shift,
CASE WHEN fac_ok AND prior_fac AND k=pk+1 THEN factor/pf-1 END AS factor_shift
FROM b)
SELECT *,coalesce(abs(bridge_error)>.005,false) AS bad_bridge,
CASE WHEN raw_ok AND isfinite(pctchg) THEN abs((close/preclose-1)*100-pctchg) END AS pct_error_pp
FROM z""")
report('COVERAGE',"""SELECT count(*) n,count(distinct code) stocks,count(distinct trade_date) dates,min(trade_date) first_date,max(trade_date) last_date FROM aligned WHERE trade_date>=DATE '2011-01-04'""")
report('QUALITY_BY_YEAR',"""SELECT year(trade_date) yr,count(*) n,count(*) FILTER(WHERE raw_ok) raw_ok,count(*) FILTER(WHERE pair) adjacent_pairs,count(*) FILTER(WHERE factor_missing) factor_default_rows,count(*) FILTER(WHERE NOT fac_ok) invalid_factor,count(*) FILTER(WHERE abs(bridge_error)>.001) bridge_10bp,count(*) FILTER(WHERE bad_bridge) bridge_50bp,count(*) FILTER(WHERE abs(bridge_error)>.01) bridge_100bp,count(*) FILTER(WHERE pct_error_pp>.05) pct_mismatch,count(*) FILTER(WHERE pct_error_pp IS NOT NULL) pct_comparable,count(*) FILTER(WHERE tradestatus=0 AND (volume>0 OR amount>0)) suspended_volume FROM aligned WHERE trade_date>=DATE '2011-01-04' GROUP BY 1 ORDER BY 1""")
report('BRIDGE_CLASS',"""SELECT CASE WHEN abs(reference_shift)>.005 AND abs(coalesce(factor_shift,0))<=.005 THEN 'REFERENCE_SHIFT_WITHOUT_FACTOR_CHANGE' WHEN abs(reference_shift)<=.005 AND abs(coalesce(factor_shift,0))>.005 THEN 'FACTOR_CHANGE_WITHOUT_REFERENCE_SHIFT' ELSE 'BOTH_OR_OTHER' END class,count(*) n,count(distinct code) stocks,max(abs(bridge_error)) max_error FROM aligned WHERE bad_bridge AND trade_date>=DATE '2011-01-04' GROUP BY 1 ORDER BY 1""")
c.execute("""COPY (SELECT code,trade_date,k,open,close,preclose,pcl,factor,pf,ex_date,adjustflag,tradestatus,reference_shift,factor_shift,bridge_error,pct_error_pp FROM aligned WHERE bad_bridge AND trade_date>=DATE '2011-01-04' ORDER BY code,trade_date) TO 'data-core/bridge_anomalies.csv' (HEADER,DELIMITER ',')""")
report('TOP_ANOMALIES',"""SELECT code,trade_date,close,preclose,pcl,factor,pf,ex_date,bridge_error FROM aligned WHERE bad_bridge AND trade_date>=DATE '2011-01-04' ORDER BY abs(bridge_error) DESC LIMIT 12""")
report('CODE_600652',"""SELECT code,trade_date,close,preclose,pcl,factor,pf,ex_date,bridge_error FROM aligned WHERE code='sh.600652' AND bad_bridge AND trade_date>=DATE '2011-01-04' ORDER BY trade_date LIMIT 30""")
report('ADJUSTFLAG_SCOPE',"""SELECT adjustflag,count(*) n,count(*) FILTER(WHERE raw_ok) raw_ok FROM aligned GROUP BY 1 ORDER BY 1""")
c.execute("""CREATE TEMP TABLE q0 AS SELECT *,
coalesce(raw_ok AND adjustflag='3' AND isfinite(amount) AND isfinite(pct_error_pp) AND pct_error_pp<=.05,false) AS strict_ok
FROM aligned""")
c.execute("""CREATE TEMP TABLE q1 AS WITH p AS (
SELECT *,lag(strict_ok) OVER w AS prev_strict,lag(factor_missing) OVER w AS prev_missing
FROM q0 WINDOW w AS (PARTITION BY security_id ORDER BY k))
SELECT *,coalesce(pair AND strict_ok AND prev_strict AND prev_missing AND NOT factor_missing AND bad_bridge AND fac_ok,false) AS initial_anchor_exception,
coalesce(pair AND strict_ok AND prev_strict AND (NOT bad_bridge OR (prev_missing AND NOT factor_missing AND fac_ok)) AND fac_ok AND prior_fac,false) AS provisional_link
FROM p""")
c.execute("""CREATE TEMP TABLE q2 AS WITH r AS (
SELECT *,CASE WHEN NOT strict_ok THEN 'INVALID_OR_NON_RAW'
WHEN NOT coalesce(prev_strict,false) THEN 'FIRST_OR_PRIOR_INVALID'
WHEN k<>pk+1 THEN 'CALENDAR_GAP'
WHEN NOT fac_ok OR NOT coalesce(prior_fac,false) THEN 'INVALID_FACTOR'
WHEN bad_bridge AND NOT initial_anchor_exception THEN 'UNRESOLVED_FACTOR_BRIDGE'
WHEN initial_anchor_exception THEN 'PROVISIONAL_FIRST_FACTOR_LINK'
WHEN provisional_link THEN 'NORMAL_LINK'
ELSE 'OTHER_BREAK' END AS link_reason,
sum(CASE WHEN provisional_link THEN 0 ELSE 1 END) OVER(PARTITION BY security_id ORDER BY k ROWS UNBOUNDED PRECEDING) AS clean_seg
FROM q1),
a AS (SELECT *,first_value(close) OVER w AS anchor,first_value(trade_date) OVER w AS seg_start,
row_number() OVER w AS seg_age,
sum(CASE WHEN provisional_link THEN ln(close/preclose) ELSE 0 END) OVER w AS acc
FROM r WINDOW w AS (PARTITION BY security_id,clean_seg ORDER BY k ROWS UNBOUNDED PRECEDING))
SELECT *,CASE WHEN strict_ok THEN anchor*exp(acc) END AS research_close
FROM a""")
c.execute("""CREATE TEMP TABLE clean AS SELECT *,
CASE WHEN strict_ok THEN research_close/close END AS research_scale,
CASE WHEN strict_ok THEN open*research_close/close END AS research_open,
CASE WHEN strict_ok THEN high*research_close/close END AS research_high,
CASE WHEN strict_ok THEN low*research_close/close END AS research_low,
CASE WHEN strict_ok THEN close/preclose-1 END AS quote_return,
CASE WHEN provisional_link THEN close/preclose-1 END AS linked_return,
strict_ok AND seg_age>=5 AS ready_ma5,
strict_ok AND seg_age>=20 AS ready_ma20,
strict_ok AND seg_age>=61 AS ready_return60,
strict_ok AND seg_age>=200 AS ready_ma200
FROM q2""")
report('CLEAN_REASON_COUNTS',"""SELECT link_reason,count(*) n,count(distinct code) stocks FROM clean WHERE trade_date>=DATE '2011-01-04' GROUP BY 1 ORDER BY 1""")
report('CLEAN_COVERAGE_BY_YEAR',"""SELECT year(trade_date) yr,count(*) n,count(*) FILTER(WHERE strict_ok) valid_raw,
count(*) FILTER(WHERE provisional_link) valid_links,count(*) FILTER(WHERE initial_anchor_exception) provisional_initial_anchor_links,
count(*) FILTER(WHERE link_reason='UNRESOLVED_FACTOR_BRIDGE') unresolved_bridge_breaks,
count(*) FILTER(WHERE ready_ma5) ready_ma5,count(*) FILTER(WHERE ready_ma20) ready_ma20,
count(*) FILTER(WHERE ready_return60) ready_return60,count(*) FILTER(WHERE ready_ma200) ready_ma200
FROM clean GROUP BY 1 ORDER BY 1""")
sql="""WITH x AS (SELECT *,lag(research_close) OVER w AS prev_research,lag(clean_seg) OVER w AS prev_seg,lag(trade_date) OVER w AS prev_date
FROM clean WINDOW w AS(PARTITION BY security_id ORDER BY k))
SELECT count(*) n,count(*) FILTER(WHERE strict_ok) strict_rows,count(*) FILTER(WHERE provisional_link) links,
count(*) FILTER(WHERE strict_ok AND (research_close IS NULL OR NOT isfinite(research_close) OR research_close<=0 OR research_open IS NULL OR NOT isfinite(research_open) OR research_open<=0 OR research_high IS NULL OR NOT isfinite(research_high) OR research_high<=0 OR research_low IS NULL OR NOT isfinite(research_low) OR research_low<=0)) invalid_research_prices,
count(*) FILTER(WHERE NOT strict_ok AND research_close IS NOT NULL) invalid_row_has_price,
count(*) FILTER(WHERE provisional_link AND (prev_seg IS DISTINCT FROM clean_seg OR prev_research IS NULL OR abs(research_close/prev_research/(close/preclose)-1)>1e-9)) failed_link_identity,
count(*) FILTER(WHERE NOT provisional_link AND linked_return IS NOT NULL) return_across_break,
count(*) FILTER(WHERE NOT provisional_link AND strict_ok AND abs(research_close/close-1)>1e-12) failed_reanchor,
count(*) FILTER(WHERE strict_ok AND (abs(research_open/research_close/(open/close)-1)>1e-9 OR abs(research_high/research_close/(high/close)-1)>1e-9 OR abs(research_low/research_close/(low/close)-1)>1e-9)) failed_ohlc_scale,
count(*) FILTER(WHERE provisional_link AND (NOT strict_ok OR NOT coalesce(prev_strict,false) OR k<>pk+1)) failed_continuity,
count(*) FILTER(WHERE bad_bridge AND provisional_link AND NOT initial_anchor_exception) unresolved_bridge_linked,
count(*) FILTER(WHERE strict_ok AND (adjustflag IS DISTINCT FROM '3' OR pct_error_pp IS NULL OR pct_error_pp>.05)) failed_raw_contract,
count(*) FILTER(WHERE trade_date>DATE '2026-09-24') cutoff_violations,
count(*) FILTER(WHERE strict_ok AND seg_age>=200) valid_ma200
FROM x"""
report('CLEAN_GATE',sql)
qa=c.execute(sql).df().iloc[0]
checks=['invalid_research_prices','invalid_row_has_price','failed_link_identity','return_across_break','failed_reanchor','failed_ohlc_scale','failed_continuity','unresolved_bridge_linked','failed_raw_contract','cutoff_violations']
assert int(qa.strict_rows)>9000000 and int(qa.links)>9000000, 'unexpected coverage loss'
assert all(int(qa[k])==0 for k in checks), 'clean gate failed'
assert c.execute("SELECT count(*) FROM (SELECT code,trade_date FROM clean GROUP BY 1,2 HAVING count(*)>1)").fetchone()[0]==0
# Do not expose an ambiguous global adjusted price. Segment ID is part of the price unit.
c.execute("""COPY (SELECT security_id,code,trade_date,k,
open AS raw_open,high AS raw_high,low AS raw_low,close AS raw_close,preclose AS raw_reference_close,
volume,amount,turn,tradestatus,isST,adjustflag,pctchg,
factor AS legacy_factor,ex_date AS legacy_factor_date,factor_missing,bridge_error,pct_error_pp,
strict_ok,provisional_link,initial_anchor_exception,link_reason,clean_seg,seg_start,seg_age,
research_scale,research_open,research_high,research_low,research_close,quote_return,linked_return,
ready_ma5,ready_ma20,ready_return60,ready_ma200,
trade_date<DATE '2011-01-04' AS warmup_only
FROM clean ORDER BY code,trade_date) TO 'data-core/clean_candidate_v12.parquet' (FORMAT PARQUET,COMPRESSION ZSTD)""")
c.execute("""COPY (SELECT code,trade_date,link_reason,raw_ok,strict_ok,preclose,pcl,factor,pf,bridge_error,pct_error_pp,initial_anchor_exception,provisional_link,clean_seg FROM clean WHERE bad_bridge OR NOT strict_ok OR (strict_ok AND NOT provisional_link) ORDER BY code,trade_date) TO 'data-core/quarantine_and_boundaries.parquet' (FORMAT PARQUET,COMPRESSION ZSTD)""")
contract={'version':'CLEAN_CANDIDATE_V1.2','source_sha256':'95601e2f1f5b62595a80e735a52da3a64c7446ebe7f8c984e3394b96f90e4778','data_cutoff':'2026-09-24','warmup':'2010 only','primary_key':['code','trade_date'],'raw_price_use':'execution proxies; not validated fills','research_price_use':'scale invariant features only within (code,clean_seg); no cross-segment ratios or absolute comparison across stocks','linked_return':'reference-close daily return only when provisional_link; null at breaks','quote_return':'daily reference return even at new segment, not necessarily realizable holding return','initial_anchor_exception':'provisional reconstructed reference-close link; not verified corporate action','eligibility_flags':'ready_* only indicate continuous valid observations, not trading eligibility; apply ST/listing/status/limit rules separately','certification':'NOT_CERTIFIED; source independence and corporate action ledger verification outstanding; 2201 definition not reconciled','historic_replay':'not performed; do not replace frozen data or alter original strategies','technical_gate_passed':True}
(O/'DATA_CONTRACT.json').write_text(json.dumps(contract,ensure_ascii=False,indent=2)+'\n')
emit('CLEAN_CANDIDATE_V12_COMPLETE',contract)
c.close()
with (O/'SHA256SUMS.txt').open('w') as f:
    for p in sorted(O.iterdir()):
        if not p.is_file() or p.name=='SHA256SUMS.txt':continue
        h=hashlib.sha256()
        with p.open('rb') as src:
            for x in iter(lambda:src.read(1<<20),b''):h.update(x)
        f.write(h.hexdigest()+'  '+p.name+'\n')
