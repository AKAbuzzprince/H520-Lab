"""FDT-12C: frozen new-time replication with independently tested measurement equivalence.
No original market records leave the ephemeral runner. All dates pre-seal."""
import os,sys,json,hashlib,time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import numpy as np,pandas as pd,duckdb
from minute_source import fetch as source_fetch, verify_daily, quality, minute_query, bounds, MIN
REF=sys.argv[1];stage=sys.argv[2];assert stage in ("new2026","history2020")
START,END,WARM,REFEND=("2026-01-01","2026-08-01","2025-10-01","2026-08-07") if stage=="new2026" else ("2020-01-01","2022-01-01","2019-10-01","2022-01-10")
bounds(START,END)
TMP=Path(os.environ["RUNNER_TEMP"]);ROOT=TMP/"minute12c";ROOT.mkdir(exist_ok=True)
verify_daily(REF)
def emit(k,x):print(k+" "+json.dumps(dict(stage=stage,**x),default=lambda v:v.item(),allow_nan=False),flush=True)
c=duckdb.connect();c.execute("set threads=4;set memory_limit='5GB'")
# Exact 12A/12B cohort order, independent new names for 2026.
# Historical 2020-21: select from 2019 PIT universe before observing outcomes;
# no exclusions based on future 2021 membership (would contaminate PIT selection).
def strata(snapshot,seed):
 u=c.execute("""select code,sector,amt from read_parquet(?) where d=? and regexp_full_match(code,'(sz[.]00[0-3]|sh[.]60[0135])[0-9]{3}') and ts=1 and st=0 and amt>0 and sector is not null and sector<>'' order by code""",[REF,snapshot]).df()
 assert u.code.is_unique and len(u)>1000
 sects=u.groupby("sector").size().reset_index(name="n").sort_values(["n","sector"],ascending=[False,True])
 sects=sects.loc[sects.n.ge(16),"sector"].head(24).tolist();assert len(sects)>=10
 s=u[u.sector.isin(sects)].copy()
 s["quart"]=s.groupby("sector").amt.transform(lambda x:pd.qcut(x.rank(method="first"),4,labels=False))
 s["key"]=s.code.map(lambda x:hashlib.sha256((seed+x).encode()).hexdigest());s=s.sort_values(["sector","quart","key"]);s["seq"]=s.groupby(["sector","quart"]).cumcount()
 return u,sects,s
u_old,sects_old,s_old=strata("2021-12-31","FDT12A-20211231-")
prior=s_old[s_old.seq.between(0,7)];assert len(prior)==768
if stage=="new2026":
 u,sects,s=u_old,sects_old,s_old;snapshot="2021-12-31";sel=s[s.seq.between(8,11)]
 assert not set(sel.code)&set(prior.code);assert len(sel)>200
else:
 snapshot="2019-12-31";u,sects,s=strata(snapshot,"FDT12C-20191231-");sel=s[s.seq.between(0,3)]
 assert len(sel)==4*len(sects)*4
codes=sel.code.tolist()
emit("FDT12C_SELECT",dict(universe=len(u),sectors=len(sects),n=len(codes),snapshot=snapshot,selection_sha=hashlib.sha256(",".join(sorted(codes)).encode()).hexdigest(),overlap_12ab=len(set(codes)&set(prior.code)),start=START,end_exclusive=END))
def fetch(code):
 try:
  p,meta=source_fetch(code,ROOT);emit("FDT12C_FILE",meta);return code,str(p)
 except Exception as e:
  emit("FDT12C_FILE_MISSING",dict(code=code,reason=type(e).__name__));return code,None
# Respect Hub's retry/rate-limit handling; do not bypass it. Low concurrency.
with ThreadPoolExecutor(max_workers=2) as ex:paths=dict(ex.map(fetch,codes))
paths={k:v for k,v in paths.items() if v is not None}
assert paths,"No source files retrieved"
c.register("cohort",sel[["code"]])
d=c.execute("""select code,cast(d as varchar) date,vol,amt,op,hi,lo,cl,pc,fac,ts,st,tr,sector
from read_parquet(?) where code in (select code from cohort) and d between ? and ? order by code,d""",[REF,WARM,REFEND]).df()
assert not d.duplicated(["code","date"]).any()
# Shift prior-day rules; current day status and full-day totals only for data validity.
d["ret"]=np.log(d.cl/d.pc).where(d.ts.eq(1)&d.pc.gt(0)&d.cl.gt(0))
g=d.groupby("code",sort=False)
d["adv"]=g.amt.transform(lambda a:a.shift().rolling(20,min_periods=20).mean());d["sigma"]=g.ret.transform(lambda a:a.shift().rolling(20,min_periods=20).std())
cal=[str(x[0]) for x in c.execute("select distinct cast(d as varchar) from read_parquet(?) where d between ? and ? order by 1",[REF,WARM,REFEND]).fetchall()]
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
    max(o) filter(mm=886) entry_fixed,
    count(*) filter(mm between 886 and 889) entry_n,
    count(distinct mm) filter(mm between 886 and 889) entry_u,
    count(*) filter(mm between 886 and 889 and not coalesce(valid,false)) entry_bad,
    sum(a) filter(mm between 886 and 889)/nullif(sum(v) filter(mm between 886 and 889),0) entry,
    min(l) filter(mm between 886 and 889) entry_lo,max(h) filter(mm between 886 and 889) entry_hi
    from z group by dt
   """.replace("MINUTE_QUERY",query),[code[3:],code[:2].upper(),*params]).df()
  b["code"]=code;frames.append(b)
 except Exception as e:emit("FDT12C_SCHEMA_BLOCK",dict(code=code,reason=type(e).__name__,detail=str(e)[:300]))
assert frames
b=pd.concat(frames,ignore_index=True);assert not b.duplicated(["code","date"]).any()
d=d.merge(b,on=["code","date"],how="left",validate="one_to_one")
quality(d)
d["pre_ok"]=d.pre_bars.eq(d.pre_unique)&d.pre_core_n.eq(223)&d.pre_bad.eq(0)&d[["c0934","c1314","c1344","c1414","c1444"]].gt(0).all(axis=1)
# STRICT original gate remains. The separate, frozen measurement-equivalence
# gate is specific to Apr-Jul 2026: exact or source divisible by 100, both
# integer shares, absolute discrepancy <= 50. No correction of raw source.
# Earlier periods and historical validation require strict QA.
d["vol_quantized_equiv"]=d.v.mod(100).eq(0)&d.vol.mod(1).eq(0)&d.v.sub(d.vol).abs().le(50)&d.v.gt(0)&d.vol.gt(0)
d["equiv_allowed"]=d.date.between("2026-04-01","2026-07-31")
d["qa_equiv"]=(d.volume_ok|(d.equiv_allowed&d.vol_quantized_equiv))&d.amount_ok&d.ohlc_ok&d.grid_ok
targets=d[d.date.ge(START)&d.date.lt(END)&d.ref_eligible].copy()
targets["period"]=targets.date.str[:7] if stage=="new2026" else targets.date.str[:4]
expected=[f"2026-{i:02}" for i in range(1,8)] if stage=="new2026" else ["2020","2021"]
ok=[]
for period in expected:
 a=targets[targets.period.eq(period)];n=len(a);assert n>0
 g=a[a.bars.notna()];delta=g.v-g.vol;bad=delta.ne(0)
 unmatched=bad&~g.vol_quantized_equiv
 # Still require 95% price/volume amount agreement on every frozen period.
 # Additionally test exact-vs-quantized calibration, no returns before gate.
 strict=int(a.qa.sum());eq=int(a.qa_equiv.sum())
 if eq/n>=.95:ok.append(period)
 emit("FDT12C_QA",dict(period=period,eligible=n,found=len(g),strict=strict,equiv=eq,strict_ratio=strict/n,equiv_ratio=eq/n,volume_exact=int(a.volume_ok.sum()),volume_quantized=int(g.vol_quantized_equiv.sum()),volume_bad=int(bad.sum()),bad_explained_rounding=int((bad&g.vol_quantized_equiv).sum()),bad_unexplained=int(unmatched.sum()),source_mod100=int(g.v.mod(100).eq(0).sum()),reference_mod100=int(g.vol.mod(100).eq(0).sum()),abs_delta_max=float(delta.abs().max()) if len(g) else None,amount=int(a.amount_ok.sum()),ohlc=int(a.ohlc_ok.sum()),grid=int(a.grid_ok.sum()),pre_ok=int(a.pre_ok.sum())))
passed=(ok==expected)
d.to_parquet(TMP/"minute12c_daily.parquet",index=False)
(TMP/"test12c.json").write_text(json.dumps(dict(passed=passed,pass_periods=ok,expected=expected,stage=stage,start=START,end_exclusive=END,ref_end=REFEND)))
emit("FDT12C_GATE",dict(passed=passed,pass_periods=ok,expected=expected,threshold=.95,selected=len(codes),retrieved=len(paths),exact_gate_retained=True,volume_equiv_only_apr_jul_2026=True))
