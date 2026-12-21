"""FDT-13A: shock-path state before signal; not a trade-direction measurement.
Pre-outcome groups, 2022–25 development and 2026 Jan-Jul temporal check, no news/source attribution or real-fill claim."""
import os,sys,json
from pathlib import Path
import pandas as pd,numpy as np,duckdb
TMP=Path(os.environ["RUNNER_TEMP"]);REF=sys.argv[1]
def emit(k,v):print(k+" "+json.dumps(v,default=lambda x:x.item(),allow_nan=False),flush=True)
test=json.loads((TMP/"test13a.json").read_text());stage=test["stage"]
def emit(k,v):print(k+" "+json.dumps(dict(stage=stage,**v),default=lambda x:x.item(),allow_nan=False),flush=True)
if not (test["dev_pass"] or test["test_pass"]):
 emit("FDT13A_FINAL",dict(status="BLOCK_QUALITY",pass_periods=test["pass_periods"],alpha_tested=False));sys.exit(0)
d=pd.read_parquet(TMP/"minute13a_daily.parquet")
assert d.date.max()<=test["ref_end"]<="2026-09-24"
c=duckdb.connect();cal=[x[0] for x in c.execute("select distinct cast(d as varchar) from read_parquet(?) where d between ? and ? order by 1",[REF,test["start"],test["ref_end"]]).fetchall()]
nextday=dict(zip(cal[:-1],cal[1:]))
allowed=((d.year.between(2022,2025)&test["dev_pass"])|(d.year.eq(2026)&test["test_pass"]))
p=d[d.date.ge(test["start"])&d.date.lt(test["end_exclusive"])&allowed&d.prior_active&d.st.eq(0)&d.adv.gt(0)&d.sigma.gt(0)&d.prev_cap.gt(0)&d.prev_sector.notna()&d.prev_sector.ne("")&d.pre_ok].copy()
p["r1"]=np.log(p.c1429/p.c1414);p["r2"]=np.log(p.c1444/p.c1429)
p=p[np.isfinite(p[["r1","r2"]]).all(axis=1)].copy()
def loo(s):
 a=s.to_numpy(float);n=len(a)
 if n<6:return np.full(n,np.nan)
 return np.array([np.median(np.delete(a,j)) for j in range(n)])
for v in ["r1","r2"]:p["s_"+v]=p.groupby(["date","prev_sector"])[v].transform(loo)
p=p.dropna(subset=["s_r1","s_r2"]).copy()
p["e1"]=p.r1-p.s_r1;p["e2"]=p.r2-p.s_r2
p["z1"]=p.e1/p.sigma;p["zfinal"]=(p.e1+p.e2)/p.sigma
p["rank"]=p.groupby("date").z1.rank(pct=True)
# Every group is assigned solely from prices known by the last label 14:44.
# Negative/positive shock classification uses equal 15-minute intervals, relative
# to peers; no claim about active buy/sell volume, order flow or latent inventory.
sell=p["rank"].le(.1)&p.r1.lt(0)&p.e1.lt(0)
buy=p["rank"].gt(.9)&p.r1.gt(0)&p.e1.gt(0)
p["side"]=np.select([sell,buy],["sell","buy"],default="none")
p["aligned1"]=np.where(sell,-p.e1,p.e1);p["aligned2"]=np.where(sell,-p.e2,p.e2)
p["group"]="other"
for side in ["sell","buy"]:
 mask=p.side.eq(side)
 p.loc[mask&p.aligned2.le(0),"group"]=side+"_recovery"
 p.loc[mask&p.aligned2.gt(0)&p.aligned2.lt(p.aligned1),"group"]=side+"_deceleration"
 p.loc[mask&p.aligned2.ge(p.aligned1),"group"]=side+"_continuation"
assert p.group.ne("other").eq(sell|buy).all()
# Bin fixed before outcome: prior liquidity, size, initial shock magnitude and
# final level. Initial and final (not simultaneous) differ; strict same-sector
# matched estimates have limited overlap; never adjust bin widths after results.
p["init_bin"]=np.floor((p.z1.abs())/.25).clip(0,20)
p["final_bin"]=np.floor(np.where(sell,-p.zfinal,p.zfinal)/.25).clip(-20,20)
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
# One row per date/group and two price-path features for audit.
for (day,grp),g in p.groupby(["date","group"]):
 emit("FDT13A_DAY",dict(date=day,family="path",group=grp,selected=len(g),stats=[stats(g[h]) for h in H],z1_mean=round(float(g.z1.mean()),6),zfinal_mean=round(float(g.zfinal.mean()),6)))
for year,g in p.groupby("year"):
 emit("FDT13A_COUNTS",dict(year=int(year),events=len(g),stocks=g.code.nunique(),dates=g.date.nunique(),groups={k:int(v) for k,v in g.group.value_counts().items()}))
 for side in ["sell","buy"]:
  a=side+"_recovery";b=side+"_continuation";sub=g[g.group.isin([a,b])]
  for key,keys in [("init_day",["date","init_bin","adv_bin","cap_bin"]),("final_day",["date","final_bin","adv_bin","cap_bin"]),("init_sector",["date","prev_sector","init_bin","adv_bin","cap_bin"]),("final_sector",["date","prev_sector","final_bin","adv_bin","cap_bin"])]:
   for h in ["t1open","intraday","t1close","intra_ex_sector","fixed_close"]:
    table=sub.groupby(keys+["group"])[h].agg(["mean","count"]).unstack("group")
    if ("mean",a) not in table or ("mean",b) not in table:continue
    z=table[[("mean",a),("mean",b)]].dropna()
    if z.empty:continue
    diff=z.iloc[:,0]-z.iloc[:,1]
    byday=[[day,len(vals),round(float(vals.mean()),6)] for day,vals in diff.groupby(level="date")]
    emit("FDT13A_MATCH",dict(year=int(year),a=a,b=b,h=h,match=key,daily=byday))
emit("FDT13A_FINAL",dict(status="RESEARCH_ONLY",alpha_tested=True,alpha_validated=False,real_fills=False,raw_exported=False,cutoff="2026-09-24",dev_pass=test["dev_pass"],test_pass=test["test_pass"],metrics=H,stat_fields=["n","valid","mean","p10","stress"]))
