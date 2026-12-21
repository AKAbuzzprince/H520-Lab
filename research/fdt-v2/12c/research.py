"""FDT-12C: pre-frozen local cofall on previously unused return dates.
Pre-outcome groups, independent 2020–21 and 2026 Jan-Jul, no news/source attribution or real-fill claim."""
import os,sys,json
from pathlib import Path
import pandas as pd,numpy as np,duckdb
TMP=Path(os.environ["RUNNER_TEMP"]);REF=sys.argv[1]
def emit(k,v):print(k+" "+json.dumps(v,default=lambda x:x.item(),allow_nan=False),flush=True)
test=json.loads((TMP/"test12c.json").read_text());stage=test["stage"]
def emit(k,v):print(k+" "+json.dumps(dict(stage=stage,**v),default=lambda x:x.item(),allow_nan=False),flush=True)
if not test["passed"]:
 emit("FDT12C_FINAL",dict(status="BLOCK_QUALITY",pass_periods=test["pass_periods"],alpha_tested=False));sys.exit(0)
d=pd.read_parquet(TMP/"minute12c_daily.parquet")
assert d.date.max()<=test["ref_end"]<="2026-09-24"
c=duckdb.connect();cal=[x[0] for x in c.execute("select distinct cast(d as varchar) from read_parquet(?) where d between ? and ? order by 1",[REF,test["start"],test["ref_end"]]).fetchall()]
nextday=dict(zip(cal[:-1],cal[1:]))
# H2 prior known cohort and complete feature-window checks only; full-day QA NEVER ranks groups.
p=d[d.date.ge(test["start"])&d.date.lt(test["end_exclusive"])&d.prior_active&d.st.eq(0)&d.adv.gt(0)&d.sigma.gt(0)&d.prev_cap.gt(0)&d.prev_sector.notna()&d.prev_sector.ne("")&d.pre_ok].copy()
p["late"]=np.log(p.c1444/p.c1414);p["early"]=np.log(p.c1344/p.c1314);p["pre"]=np.log(p.c1414/p.c0934)
p=p[np.isfinite(p[["late","early","pre"]]).all(axis=1)].copy()
# Smaller stable cross-sectional cohort: minimum five other same prior-sector
# peers and leave-one-out median, set in advance (no return information).
def loo(s):
 a=s.to_numpy(float);n=len(a)
 if n<6:return np.full(n,np.nan)
 ix=np.argsort(a,kind="stable");res=np.empty(n)
 # n<=~20 for 12 per sector; transparent direct leave-one-out.
 for j in ix:res[j]=np.median(np.delete(a,j))
 return res
for v in ["late","early"]:
 p["s_"+v]=p.groupby(["date","prev_sector"])[v].transform(loo)
p=p.dropna(subset=["s_late","s_early"]).copy()
p["res_late"]=(p.late-p.s_late)/p.sigma;p["res_early"]=(p.early-p.s_early)/p.sigma
p["late_pct"]=p.groupby("date").res_late.rank(pct=True);p["early_pct"]=p.groupby("date").res_early.rank(pct=True)
late=p.late_pct.le(.1)&p.late.lt(0)
p["group"]="other"
p.loc[late&p.s_late.ge(0)&p.pre.ge(0),"group"]="isolated_late"
p.loc[late&p.s_late.lt(0),"group"]="sector_cofall"
p.loc[late&p.s_late.ge(0)&p.pre.lt(0),"group"]="persistent_weak"
p.loc[~late&p.early_pct.le(.1)&p.early.lt(0)&p.s_early.ge(0),"group"]="early_drop"
# Market proxy: equal-sector median of separate sector medians, excluding own sector.
# Stock-specific and sector-specific components sum exactly to raw stock return.
sec=p.groupby(["date","prev_sector"],as_index=False).late.median()
def market_loo(x):
 a=x.to_numpy(float)
 if len(a)<10:return np.full(len(a),np.nan)
 return np.array([np.median(np.delete(a,j)) for j in range(len(a))])
sec["market"]=sec.groupby("date").late.transform(market_loo)
p=p.merge(sec[["date","prev_sector","market"]],on=["date","prev_sector"],how="left",validate="many_to_one")
p=p[p.market.notna()].copy()
p["sector_rel"]=p.s_late-p.market
p["idio"]=p.late-p.s_late
assert np.allclose(p.late,p.market+p.sector_rel+p.idio,atol=1e-12)
late=p.late_pct.le(.1)&p.late.lt(0)
p["hier"]="not_late"
p.loc[late,"hier"]=pd.Series(np.where(p.loc[late,"market"].lt(0),"M-","M+"),index=p.index[late])+pd.Series(np.where(p.loc[late,"sector_rel"].lt(0),"S-","S+"),index=p.index[late])
p["sector_study"]="none"
p.loc[p.s_late.lt(0)&p.late.lt(0)&~late,"sector_study"]="ordinary_cofall"
p.loc[p.s_late.lt(0)&late,"sector_study"]="extreme_cofall"
p["cofall_hier"]="none"
p.loc[p.group.eq("sector_cofall"),"cofall_hier"]=p.loc[p.group.eq("sector_cofall"),"hier"]
# Primary candidate frozen from 12B: market proxy >=0, actual own industry <0,
# negative stock return and standardized industry residual bottom decile.
local=(p.market.ge(0)&p.s_late.lt(0)&p.late.lt(0))
p["local_study"]="none"
p.loc[local&late,"local_study"]="candidate"
p.loc[local&~late,"local_study"]="ordinary_local"
assert p.local_study.eq("candidate").equals(p.cofall_hier.eq("M+S-"))
p["drop_size"]=np.where(p.group.eq("early_drop"),-p.early/p.sigma,-p.late/p.sigma)
p["size_bin"]=np.floor(p.drop_size/.25).clip(0,20)
p["adv_bin"]=np.floor(p.groupby("date").adv.rank(pct=True)*4).clip(0,3)
p["cap_bin"]=np.floor(p.groupby("date").prev_cap.rank(pct=True)*4).clip(0,3)
# Signal before outcome/entry data, preserving membership even when entry or exit missing.
p["target"]=p.date.map(nextday)
assert p.target.notna().all() and (p.target>p.date).all() and p.target.max()<="2026-08-07"
z=d[["code","date","op","cl","hi","lo","pc","fac","ts","st"]].rename(columns={"date":"target",**{k:k+"_next" for k in ["op","cl","hi","lo","pc","fac","ts","st"]}})
p=p.merge(z,on=["code","target"],how="left",validate="many_to_one")
entry=p.entry.where(p.entry_n.eq(4)&p.entry_u.eq(4)&p.entry_bad.eq(0)&p.entry.gt(0)&p.entry_hi.gt(p.entry_lo)&p.entry.ge(p.entry_lo-.010001)&p.entry.le(p.entry_hi+.010001)&p.entry.lt(p.pc*1.1-.005))
valid=entry.notna()&p.fac.gt(0)&p.fac_next.gt(0)&p.ts_next.eq(1)&p.st_next.eq(0)&p.hi_next.gt(p.lo_next)&p.pc_next.gt(0)
opok=valid&p.op_next.gt(p.pc_next*.9+.005);clok=valid&p.cl_next.gt(p.pc_next*.9+.005)
p["t1open"]=((p.op_next*p.fac_next/(entry*p.fac)-1)*10000).where(opok)
p["t1close"]=((p.cl_next*p.fac_next/(entry*p.fac)-1)*10000).where(clok)
# Fixed 14:46 bar-open price sensitivity, independent of minute turnover/volume.
# Same observation/execution order, four bar validity, conservative price limit proxy.
fixed=p.entry_fixed.where(p.entry_n.eq(4)&p.entry_u.eq(4)&p.entry_bad.eq(0)&p.entry_fixed.gt(0)&p.entry_hi.gt(p.entry_lo)&p.entry_fixed.ge(p.entry_lo-.010001)&p.entry_fixed.le(p.entry_hi+.010001)&p.entry_fixed.lt(p.pc*1.1-.005))
fixvalid=fixed.notna()&p.fac.gt(0)&p.fac_next.gt(0)&p.ts_next.eq(1)&p.st_next.eq(0)&p.hi_next.gt(p.lo_next)&p.pc_next.gt(0)
p["fixed_open"]=((p.op_next*p.fac_next/(fixed*p.fac)-1)*10000).where(fixvalid&p.op_next.gt(p.pc_next*.9+.005))
p["fixed_close"]=((p.cl_next*p.fac_next/(fixed*p.fac)-1)*10000).where(fixvalid&p.cl_next.gt(p.pc_next*.9+.005))
p["intraday"]=((p.cl_next/p.op_next-1)*10000).where(opok&clok)
p["gap"]=((p.op_next*p.fac_next/(p.cl*p.fac)-1)*10000).where(opok&p.cl.gt(0))
p["tclose"]=((p.cl/entry-1)*10000).where(entry.notna()&p.cl.gt(0))
idx=opok&clok
assert np.allclose((1+p.loc[idx,"t1open"]/10000)*(1+p.loc[idx,"intraday"]/10000),1+p.loc[idx,"t1close"]/10000,rtol=1e-9)
# Benchmarks are outcomes, not inputs to selection. Daily next open->close prices
# measured irrespective of entry; no assertion of executable opening round trip.
priceok=p.ts_next.eq(1)&p.st_next.eq(0)&p.op_next.gt(0)&p.cl_next.gt(0)
p["raw_intra"]=((p.cl_next/p.op_next-1)*10000).where(priceok)
def finite_loo(s):
 a=s.to_numpy(float);out=np.full(len(a),np.nan)
 for j in range(len(a)):
  x=np.delete(a,j);x=x[np.isfinite(x)]
  if len(x)>=5:out[j]=np.median(x)
 return out
p["sector_intra"]=p.groupby(["date","prev_sector"]).raw_intra.transform(finite_loo)
out=p.groupby(["date","prev_sector"],as_index=False).raw_intra.median()
out["market_intra"]=out.groupby("date").raw_intra.transform(lambda x: np.array([np.nanmedian(np.delete(x.to_numpy(float),j)) if np.isfinite(np.delete(x.to_numpy(float),j)).sum()>=9 else np.nan for j in range(len(x))]))
p=p.merge(out[["date","prev_sector","market_intra"]],on=["date","prev_sector"],how="left",validate="many_to_one")
p["intra_ex_market"]=p.intraday-p.market_intra
p["intra_ex_sector"]=p.intraday-p.sector_intra
H=["tclose","gap","t1open","intraday","t1close","intra_ex_market","intra_ex_sector","fixed_open","fixed_close"]
def stats(x):
 a=np.asarray(x,float);v=a[np.isfinite(a)]
 return [len(a),len(v),round(float(np.mean(v)),6) if len(v) else None,round(float(np.quantile(v,.1)),6) if len(v) else None,round(float(np.where(np.isfinite(a),a,-1000).mean()),6) if len(a) else None]
# Reduce log size while preserving sufficient date-wise statistics for independent
# aggregation. No stock identifiers or market prices in output.
for field in ["group","hier","sector_study","cofall_hier","local_study"]:
 a=p if field=="group" else p[~p[field].isin(["none","not_late"])]
 for (day,grp),g in a.groupby(["date",field]):
  emit("FDT12C_DAY",dict(date=day,family=field,group=grp,selected=len(g),stats=[stats(g[h]) for h in H]))
# Industry concentration and time subperiods, aggregate outputs only.
candidate=p[p.local_study.eq("candidate")]
for (day,industry),g in candidate.groupby(["date","prev_sector"]):
 emit("FDT12C_SECTOR_DAY",dict(date=day,industry=str(industry),n=len(g),stats=[stats(g[h]) for h in ["t1close","fixed_close","intraday"]]))
for year,g in p.groupby("year"):
 emit("FDT12C_COUNTS",dict(year=int(year),events=len(g),stocks=g.code.nunique(),dates=g.date.nunique(),groups={k:int(v) for k,v in g.group.value_counts().items()},hier={k:int(v) for k,v in g.hier.value_counts().items()}))
 # Prior isolation vs cofall same-date coarsened matching, no parameter updates.
 # Incremental stock-specific displacement within the same sector/day.
 for family,a,b,keys in [
  ("group","sector_cofall","isolated_late",["date","size_bin","adv_bin","cap_bin"]),
  ("sector_study","extreme_cofall","ordinary_cofall",["date","prev_sector","adv_bin","cap_bin"]),
  ("sector_study","extreme_cofall","ordinary_cofall",["date","prev_sector","size_bin","adv_bin","cap_bin"]),
  ("local_study","candidate","ordinary_local",["date","prev_sector","adv_bin","cap_bin"]),
  ("local_study","candidate","ordinary_local",["date","prev_sector","size_bin","adv_bin","cap_bin"])]:
  sub=g[g[family].isin([a,b])]
  for h in ["t1open","intraday","t1close","intra_ex_market","intra_ex_sector","fixed_close"]:
   table=sub.groupby(keys+[family])[h].agg(["mean","count"]).unstack(family)
   if ("mean",a) not in table or ("mean",b) not in table:continue
   z=table[[("mean",a),("mean",b)]].dropna()
   if z.empty:continue
   diff=z.iloc[:,0]-z.iloc[:,1]
   byday=[[day,len(vals),round(float(vals.mean()),6)] for day,vals in diff.groupby(level="date")]
   emit("FDT12C_MATCH",dict(year=int(year),a=a,b=b,h=h,match="size" if "size_bin" in keys else "no_size",daily=byday))
emit("FDT12C_FINAL",dict(status="RESEARCH_ONLY",alpha_tested=True,alpha_validated=False,real_fills=False,news_validated=False,raw_exported=False,cutoff="2026-09-24",candidate_definition="12B frozen M>=0,S<0,stock<0,sector-residual bottom decile",metrics=H,stat_fields=["n","valid","mean","p10","stress"]))
