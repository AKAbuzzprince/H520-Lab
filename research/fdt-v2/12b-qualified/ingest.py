"""FDT-12B: independent cohort using registered source, data-quality first.
No original market records leave the ephemeral runner. All dates pre-seal."""
import os,sys,json,hashlib,time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import numpy as np,pandas as pd,duckdb
from minute_source import fetch as source_fetch, verify_daily, quality, minute_query, bounds, MIN
REF=sys.argv[1];stage="independent"; START="2022-01-01"; END="2026-08-01"; bounds(START,END)
TMP=Path(os.environ["RUNNER_TEMP"]);ROOT=TMP/"minute12b";ROOT.mkdir(exist_ok=True)
verify_daily(REF)
def emit(k,x):print(k+" "+json.dumps(dict(stage=stage,**x),default=lambda v:v.item(),allow_nan=False),flush=True)
c=duckdb.connect();c.execute("set threads=4;set memory_limit='5GB'")
# Cohort determined solely by 2021-12-31 point-in-time reference, not provider availability.
# Use at most 24 most populated sectors with >=16 eligible stocks, all four liquidity quartiles:
# 1 gate, 3 test per quartile; disjoint, stable historical cohort. Subsequent listings outside scope.
u=c.execute("""select code,sector,amt from read_parquet(?) where d='2021-12-31' and regexp_full_match(code,'(sz[.]00[0-3]|sh[.]60[0135])[0-9]{3}') and ts=1 and st=0 and amt>0 and sector is not null and sector<>'' order by code""",[REF]).df()
assert u.code.is_unique and len(u)>1000
sects=u.groupby("sector").size().reset_index(name="n").sort_values(["n","sector"],ascending=[False,True])
sects=sects.loc[sects.n.ge(16),"sector"].head(24).tolist();assert len(sects)>=10
s=u[u.sector.isin(sects)].copy();s["quart"]=s.groupby("sector").amt.transform(lambda x:pd.qcut(x.rank(method="first"),4,labels=False))
s["key"]=s.code.map(lambda x:hashlib.sha256(("FDT12A-20211231-"+x).encode()).hexdigest())
s=s.sort_values(["sector","quart","key"]);s["seq"]=s.groupby(["sector","quart"]).cumcount()
gate=s[s.seq.eq(0)];test=s[s.seq.between(1,3)];assert len(gate)==4*len(sects) and len(test)==12*len(sects)
assert not set(gate.code)&set(test.code)
sel=s[s.seq.between(4,7)];assert not set(sel.code)&(set(gate.code)|set(test.code));assert len(sel)>200
codes=sel.code.tolist()
emit("FDT12B_SELECT",dict(universe=len(u),sectors=len(sects),n=len(codes),snapshot="2021-12-31",selection_sha=hashlib.sha256(",".join(sorted(codes)).encode()).hexdigest(),gate_n=len(gate),test_n=len(test),overlap_12a=0))
def fetch(code):
 try:
  p,meta=source_fetch(code,ROOT);emit("FDT12B_FILE",meta);return code,str(p)
 except Exception as e:
  emit("FDT12B_FILE_MISSING",dict(code=code,reason=type(e).__name__));return code,None
# Respect Hub's retry/rate-limit handling; do not bypass it. Low concurrency.
with ThreadPoolExecutor(max_workers=3) as ex:paths=dict(ex.map(fetch,codes))
paths={k:v for k,v in paths.items() if v is not None}
assert paths,"No source files retrieved"
c.register("cohort",sel[["code"]])
d=c.execute("""select code,cast(d as varchar) date,vol,amt,op,hi,lo,cl,pc,fac,ts,st,tr,sector
from read_parquet(?) where code in (select code from cohort) and d between '2021-10-01' and '2026-08-07' order by code,d""",[REF]).df()
assert not d.duplicated(["code","date"]).any()
# Shift prior-day rules; current day status and full-day totals only for data validity.
d["ret"]=np.log(d.cl/d.pc).where(d.ts.eq(1)&d.pc.gt(0)&d.cl.gt(0))
g=d.groupby("code",sort=False)
d["adv"]=g.amt.transform(lambda a:a.shift().rolling(20,min_periods=20).mean());d["sigma"]=g.ret.transform(lambda a:a.shift().rolling(20,min_periods=20).std())
cal=[str(x[0]) for x in c.execute("select distinct cast(d as varchar) from read_parquet(?) where d between '2021-10-01' and '2026-08-07' order by 1",[REF]).fetchall()]
previous=dict(zip(cal[1:],cal[:-1]))
d["prior_active"]=g.ts.shift().eq(1)&g.st.shift().eq(0)&g.date.shift().eq(d.date.map(previous))
d["prev_sector"]=g.sector.shift();d["prev_cap"]=(d.vol*d.cl/d.tr.where(d.tr.gt(0))).groupby(d.code).shift()
d["year"]=d.date.str[:4].astype(int)
# DuckDB daily minute aggregation; central grid 09:31..11:29, 13:01..14:59,
# 238 interior stamps, four boundary labels allowed. Reject duplicates/off-grid.
# Conservative timestamp convention: use through label 14:44; execution proxy labels
# 14:46..14:49 leave at least one minute between observation and price proxy.
frames=[]
for code,p in paths.items():
 try:
  query,params=minute_query(p,START,END)
  b=c.execute("""with m as (
   select cast(timestamp as date) dt, strftime(timestamp,'%H:%M') clk,
    extract(hour from timestamp)*60+extract(minute from timestamp) mm,
    extract(second from timestamp) sec,
    open o,high h,low l,close cl,volume v,turnover a,
    (symbol=? and exchange=?) correct_code
   from (MINUTE_QUERY)
  ), z as (select *, (correct_code and sec=0 and o>0 and h>=greatest(o,cl) and l<=least(o,cl) and l>0 and cl>0 and v>=0 and a>=0 and isfinite(o) and isfinite(h) and isfinite(l) and isfinite(cl) and isfinite(a)) valid,
    ((mm between 571 and 689) or (mm between 781 and 899)) core,
    ((mm between 570 and 690) or (mm between 780 and 900)) session,
    ((mm between 571 and 689) or (mm between 781 and 884)) pre_core
   from m)
   select cast(dt as varchar) date,count(*) bars,count(distinct mm) unique_m,
    count(distinct mm) filter(core) ncore,
    count(*) filter(not coalesce(valid,false) or not session) bad,
    count(*) filter(mm<=884) pre_bars,count(distinct mm) filter(mm<=884) pre_unique,
    count(distinct mm) filter(pre_core) pre_core_n,
    count(*) filter(mm<=884 and (not coalesce(valid,false) or not session)) pre_bad,
    count(*) filter(mm=570) n0930,count(*) filter(mm=690) n1130,
    count(*) filter(mm=780) n1300,count(*) filter(mm=900) n1500,
    sum(v) v,sum(a) a,max(h) h,min(l) l,arg_min(o,mm) o_first,arg_max(cl,mm) c_last,
    max(cl) filter(mm=574) c0934,max(cl) filter(mm=794) c1314,
    max(cl) filter(mm=824) c1344,max(cl) filter(mm=854) c1414,
    max(cl) filter(mm=884) c1444,
    count(*) filter(mm between 886 and 889) entry_n,
    count(distinct mm) filter(mm between 886 and 889) entry_u,
    count(*) filter(mm between 886 and 889 and not coalesce(valid,false)) entry_bad,
    sum(a) filter(mm between 886 and 889)/nullif(sum(v) filter(mm between 886 and 889),0) entry,
    min(l) filter(mm between 886 and 889) entry_lo,max(h) filter(mm between 886 and 889) entry_hi
    from z group by dt
   """.replace("MINUTE_QUERY",query),[code[3:],code[:2].upper(),*params]).df()
  b["code"]=code;frames.append(b)
 except Exception as e:emit("FDT12B_SCHEMA_BLOCK",dict(code=code,reason=type(e).__name__,detail=str(e)[:300]))
assert frames
b=pd.concat(frames,ignore_index=True);assert not b.duplicated(["code","date"]).any()
d=d.merge(b,on=["code","date"],how="left",validate="one_to_one")
quality(d)
d["pre_ok"]=d.pre_bars.eq(d.pre_unique)&d.pre_core_n.eq(223)&d.pre_bad.eq(0)&d[["c0934","c1314","c1344","c1414","c1444"]].gt(0).all(axis=1)
pass_year=[]
for y in range(2022,2027):
 a=d[d.year.eq(y)&d.date.lt(END)&d.ref_eligible];n=len(a);assert n>0
 g=a[a.bars.notna()]
 qa=int(a.qa.sum())
 # A 95% coverage gate is declared before returns, not a trading threshold.
 if qa/n>=.95:pass_year.append(y)
 emit("FDT12B_QA",dict(year=y,eligible=n,found=len(g),strict=qa,coverage=qa/n,volume=int(a.volume_ok.sum()),amount=int(a.amount_ok.sum()),ohlc=int(a.ohlc_ok.sum()),grid=int(a.grid_ok.sum()),pre_ok=int(a.pre_ok.sum()),
   rows_hist={str(int(k)):int(v) for k,v in g.bars.value_counts().items()},labels={x:int(g[x].sum()) for x in ["n0930","n1130","n1300","n1500"]},volume_ratio_med=float((g.v/g.vol).median()) if len(g) else None,amount_ratio_med=float((g.a/g.amt).median()) if len(g) else None))
# Diagnosis only, never changes strict quality flags. 2026 quarantined by first run
# before any return was evaluated. Check scale/rounding fingerprints, not fit to returns.
for (year,month),g in d[d.ref_eligible&d.date.ge(START)&d.date.lt(END)&d.bars.notna()].groupby([d.year,d.date.str[:7]]):
 if year!=2026:continue
 delta=g.v-g.vol; bad=delta.ne(0)
 dd=delta[bad];rel=dd.abs()/g.loc[bad,"vol"]
 def q(a):
  return [round(float(v),9) for v in a.quantile([0,.5,.95,.99,1])] if len(a) else []
 emit("FDT12B_VOLUME_DIAG",dict(month=month,n=len(g),mismatch=int(bad.sum()),source_integer=int(np.isclose(g.v,np.rint(g.v),atol=1e-8,rtol=0).sum()),reference_integer=int(np.isclose(g.vol,np.rint(g.vol),atol=1e-8,rtol=0).sum()),source_multiple100=int(g.v.mod(100).eq(0).sum()),reference_multiple100=int(g.vol.mod(100).eq(0).sum()),delta_pos=int(dd.gt(0).sum()),delta_neg=int(dd.lt(0).sum()),delta_abs_quantiles=q(dd.abs()),relative_abs_quantiles=q(rel),within_1=int(dd.abs().le(1).sum()),within_99=int(dd.abs().le(99).sum()),daily_ref_equals_floor_lot=int(g.vol.eq(np.floor(g.v/100)*100).sum()),daily_ref_equals_nearest_lot=int(g.vol.eq(np.rint(g.v/100)*100).sum()),amount_pass=int(g.amount_ok.sum()),ohlc_pass=int(g.ohlc_ok.sum())))
d.to_parquet(TMP/"minute12b_daily.parquet",index=False)
(TMP/"test12b.json").write_text(json.dumps(dict(pass_year=pass_year)))
emit("FDT12B_TEST_GATE",dict(pass_year=pass_year,threshold=.95,all_years_pass=len(pass_year)==5,selected=len(codes),retrieved=len(paths)))
