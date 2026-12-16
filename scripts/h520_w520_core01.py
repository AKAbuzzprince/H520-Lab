import numpy as np,pandas as pd,duckdb,hashlib,math,json,gc
from pathlib import Path
np.seterr(all='ignore')
OUT=Path('w520_core01');OUT.mkdir(exist_ok=True)
MA=list(Path('MA').rglob('dev.parquet'));assert len(MA)==1;MA=MA[0]
assert hashlib.file_digest(open(MA,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
HORIZONS=(5,10,20,40);SCENARIOS={'BASE50':(50,False),'COMBINED75':(75,True)}
def roll(x,n,kind='mean'):return getattr(pd.DataFrame(x).rolling(n),kind)().to_numpy()
def lag(x,n=1):
 r=np.roll(x,n,axis=0);r[:n]=np.nan;return r
# Canonical single chronology; 2015-16 prehistory for weekly rolling warmup.
df=duckdb.sql(f"select * from '{MA}' where d between '2015-01-01' and '2026-09-24' order by d,code").df()
assert not df.duplicated(['d','code']).any()
i,D=pd.factorize(df.d,sort=True);j,C=pd.factorize(df.code,sort=True)
N=len(D);M=len(C)
def m(k):
 x=np.full((N,M),np.nan);x[i,j]=df[k];return x
o,h,l,c,p,v,t,u,z,s,f=map(m,'op hi lo cl pc vol tr amt ts st fac'.split())
del df,i,j
good=(z==1)&(o>0)&(c>0)&(p>0)&(h>=np.maximum(o,c))&(l<=np.minimum(o,c))&(l>0)&(v>0)&(u>0)&(t>=0)&(t<=100)&(f>0)
x=np.where(good,c*f,np.nan);prev=lag(x)
br=(abs(p*f/prev-1)>.005)&good&(lag(z)==1)
clean=good&(s==0)&~br&np.isfinite(prev)
# Global exchange-session calendar from source dates, never use each stock's last traded day as week-end.
weeks=pd.DatetimeIndex(D).to_period('W-FRI')
wk,keys=pd.factorize(weeks,sort=True);W=len(keys)-1 # exclude final bucket unconditionally
ends=[];starts=[]
for w in range(W):
 ks=np.flatnonzero(wk==w);starts.append(int(ks[0]));ends.append(int(ks[-1]))
ends=np.array(ends);starts=np.array(starts)
assert (ends[1:]>=starts[1:]).all() and ends[-1]<N-1 and all(weeks[ends[i]]==keys[i] for i in range(W))
# Complete observed exchange week requires a valid non-ST daily bar on every market session.
wc=np.full((W,M),np.nan);wv=np.full((W,M),np.nan)
for w,(b,e) in enumerate(zip(starts,ends)):
 ok=clean[b:e+1].all(0)
 wc[w]=np.where(ok,x[e],np.nan);wv[w]=np.where(ok,np.sum(v[b:e+1],axis=0),np.nan)
valid=roll(np.isfinite(wc).astype(float),21)==1
ma5=roll(wc,5);ma20=roll(wc,20);vr=roll(wv,5)/roll(wv,20)
ordinary=valid&(ma5>lag(ma5))&(wc>ma5)&(vr>=.8)
w520=ordinary&(ma5<ma20)
reverse=ordinary&(ma5>=ma20)
assert np.array_equal(ordinary,w520|reverse) and not (w520&reverse).any()
# Export causal weekly state for downstream daily interaction: no week forward filling in this file.
state=[]
for w,e in enumerate(ends):
 if D[e]<pd.Timestamp('2016-01-01'):continue
 valid_idx=np.flatnonzero(valid[w])
 state.append(pd.DataFrame({'date':str(D[e].date()),'code':C[valid_idx],'ordinary':ordinary[w,valid_idx],'w520':w520[w,valid_idx],'ma5':ma5[w,valid_idx],'ma20':ma20[w,valid_idx],'volume_ratio':vr[w,valid_idx]}))
weekly_state=pd.concat(state,ignore_index=True)
con=duckdb.connect()
con.register('weekly_state_df',weekly_state)
con.execute("COPY weekly_state_df TO 'w520_core01/weekly_state.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)")
assert con.execute("SELECT count(*) FROM read_parquet('w520_core01/weekly_state.parquet')").fetchone()[0]==len(weekly_state)
con.close()
del weekly_state
del state,ma5,ma20,vr,wc,wv,valid,clean,br,prev,h,l,v,t,u
gc.collect()
# Cooldown applied to common ordinary repair universe before assigning labels.
# Historical periods are slices of canonical chronology, never reset cooldown at each era.
last=np.full(M,-100);ev=[]
for w,e in enumerate(ends):
 if D[e]<pd.Timestamp('2017-01-01'):continue
 raw=np.flatnonzero(ordinary[w]);b=raw[w-last[raw]>=4];last[b]=w
 for n in b:ev.append((w,e,n,int(w520[w,n])))
assert len(ev)>0
up=np.floor(p*110+.50000001)/100;dn=np.floor(p*np.where((s==1)&(D.values[:,None]<np.datetime64('2026-07-06')),95,90)+.50000001)/100
known=(z==1)&(o>0)&(p>0)&(f>0)&np.isin(s,[0,1])
print('W520_INPUT '+json.dumps(dict(sessions=N,codes=M,complete_weeks=W,last_complete_week=str(D[ends[-1]].date()),excluded_final_week=str(keys[-1]),events=len(ev),w520=sum(z[3] for z in ev))),flush=True)
def fee(x,bps,sell=False):return max(bps/10000*x,max(5,.0003*x)+x*(.00051+.0005*sell))
rows=[];summary=[];era_rows=[]
for scenario,(bps,stress) in SCENARIOS.items():
 for w,k,n,group in ev:
  e=k+1;cap=math.floor(c[k,n]*110+.50000001)/100
  canbuy=e<N and known[e,n] and s[e,n]==0 and (o[e,n]<=up[e,n]-.02+1e-8 if stress else o[e,n]<up[e,n]-1e-8) and o[e,n]<=cap+1e-8
  # Independent fixed 20k ticket with precommitted lot size at raw cap; no account compounding.
  qty=int(20000/(100*cap))*100
  while qty and qty*cap+fee(qty*cap,bps)>20000:qty-=100
  for H in HORIZONS:
   row=dict(scenario=scenario,date=str(D[k].date()),week=w,code=C[n],w520=group,horizon=H,status='UNMATURED',net_return=np.nan,proportional_return=np.nan,delay=0)
   if not qty:row['status']='UNAFFORDABLE'
   elif not canbuy:row['status']='BLOCKED'
   else:
    target=e+H-1;sell=None;exit_idx=None;phase=None
    # ST event forces early exit at first eligible open after known ST state; otherwise fixed horizon.
    # No same-day stop; scheduled close may execute only with good close. Stress delays time exit.
    for q in range(e+1,min(N,target+1)):
     if s[q,n]==1 and known[q,n] and (o[q,n]>=dn[q,n]+.02-1e-8 if stress else o[q,n]>dn[q,n]+1e-8):
      sell=o[q,n]*f[q,n];exit_idx=q;phase='ST_OPEN';break
    if sell is None and target<N and not stress and good[target,n] and c[target,n]>dn[target,n]+1e-8:
     sell=x[target,n];exit_idx=target;phase='TIME_CLOSE'
    if sell is None:
     for q in range(target+1,N):
      if known[q,n] and (o[q,n]>=dn[q,n]+.02-1e-8 if stress else o[q,n]>dn[q,n]+1e-8):
       sell=o[q,n]*f[q,n];exit_idx=q;phase='TIME_OPEN';break
    if sell is not None:
     cost=qty*o[e,n];proceeds=cost*sell/(o[e,n]*f[e,n]);paid=cost+fee(cost,bps);net=proceeds-fee(proceeds,bps,True)
     row.update(status='CLOSED',net_return=net/paid-1,proportional_return=(sell/(o[e,n]*f[e,n]))*(1-bps/10000)/(1+bps/10000)-1,exit_date=str(D[exit_idx].date()),delay=max(0,exit_idx-target),phase=phase,qty=qty)
   rows.append(row)
 print('W520_SCENARIO '+json.dumps({'scenario':scenario,'rows':sum(r['scenario']==scenario for r in rows)}),flush=True)
E=pd.DataFrame(rows);E.to_csv(OUT/'events.csv.gz',index=False,compression='gzip')
assert len(E)==len(ev)*len(HORIZONS)*len(SCENARIOS)
for sc in SCENARIOS:
 for H in HORIZONS:
  Q=E[(E.scenario==sc)&(E.horizon==H)]
  for era,start,end in [('ALL','2017','2027'),('2017-20','2017','2021'),('2021-24','2021','2025'),('2025-26','2025','2027')]:
   Z=Q[(Q.date>=start)&(Q.date<end)];G=Z[Z.status=='CLOSED']
   # All group means plus week-equal comparison restricted to common signal weeks.
   means=G.groupby(['week','w520']).net_return.mean().unstack()
   if 0 not in means or 1 not in means:continue
   P=means.dropna();diff=(P[1]-P[0])
   if not len(diff):continue
   # 8-week calendar circular blocks, overlapping 40-day outcomes.
   week_ids=sorted(Z.week.unique());lo=min(week_ids);hi=max(week_ids);L=hi-lo+1
   arr=np.zeros((L,2));idx=diff.index.to_numpy(int)-lo;arr[idx,0]=diff;arr[idx,1]=1
   rng=np.random.default_rng(520924);B=2000;block=8
   ix=((rng.integers(0,L,(B,math.ceil(L/block)))[:,:,None]+np.arange(block))%L).reshape(B,-1)[:,:L]
   b=arr[ix].sum(1);d=b[b[:,1]>0,0]/b[b[:,1]>0,1]
   result=dict(scenario=sc,horizon=H,era=era,n_w520=int((Z.w520==1).sum()),n_control=int((Z.w520==0).sum()),closed_w520=int((G.w520==1).sum()),closed_control=int((G.w520==0).sum()),mean_w520=float(G[G.w520==1].net_return.mean()),mean_control=float(G[G.w520==0].net_return.mean()),common_weeks=len(diff),paired_w520=float(P[1].mean()),paired_control=float(P[0].mean()),spread=float(diff.mean()),ci_lo=float(np.quantile(d,.025)),ci_hi=float(np.quantile(d,.975)),status=Z.status.value_counts().to_dict())
   summary.append(result);print('W520_PAIR '+json.dumps(result,allow_nan=False),flush=True)
pd.DataFrame(summary).to_csv(OUT/'summary.csv',index=False)
assert len(summary)==32,(len(summary))
print('W520_COMPLETE '+json.dumps(dict(events=len(ev),rows=len(E),summaries=len(summary),weekly_state_weeks=W,cutoff='2026-09-24',no_sealed_data=True)),flush=True)
