import numpy as np,pandas as pd,duckdb,hashlib,json
from pathlib import Path
np.seterr(all='ignore')
OUT=Path('gain_mechanism01');OUT.mkdir(exist_ok=True)
MA=Path('MA/dev.parquet')
assert hashlib.file_digest(open(MA,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
def roll(x,n,func='mean'):
 return getattr(pd.DataFrame(x).rolling(n),func)().values
def lag(x,n=1):
 a=np.roll(x,n,axis=0);a[:n]=np.nan;return a
def study(label,y,start):
 df=duckdb.sql(f"""select * from '{MA}' where d between '{y-1}-09-01' and '2026-09-24' """).df()
 i,D=pd.factorize(df.d,sort=True);j,C=pd.factorize(df.code,sort=True)
 N=len(D);a=np.searchsorted(D,pd.Timestamp(start))
 assert not df.duplicated(['code','d']).any()
 def m(k):
  x=np.full((N,len(C)),np.nan);x[i,j]=df[k];return x
 o,h,l,c,p,v,t,u,z,s,f=map(m,'op hi lo cl pc vol tr amt ts st fac'.split())
 del df,i,j
 good=(z==1)&(o>0)&(c>0)&(p>0)&(h>=np.maximum(o,c))&(l<=np.minimum(o,c))&(l>0)&(v>0)&(u>0)&(t>=0)&(t<=100)&(f>0)
 x=np.where(good,c*f,np.nan);prev=lag(x);ok=good&(s==0)
 br=(abs(p*f/prev-1)>.005)&good&(lag(z)==1)
 quality=ok&(roll((good&~br)*1.,21)==1)
 g=100*(x/lag(x,5)-1);turn=roll(t,20);adv=roll(u,20);vr=roll(v,5)/roll(v,20)

 # Same raw candidate universe except gain filter removed.
 ma5=roll(x,5);ma20=roll(x,20)
 eligible=quality&(ma5<ma20)&(x>ma5)&(turn>=4)&(vr>=.8)&np.isfinite(g)
 eligible[:a]=False
 k,n=np.where(eligible)
 base=(g[k,n]>0)&(g[k,n]<3)
 assert int(base.sum())==13580,('original raw pool parity',int(base.sum()))
 assert D[-1]<=pd.Timestamp('2026-09-24')
 trange=np.maximum((h-l)*f,np.maximum(abs(h*f-prev),abs(l*f-prev)))
 atr=roll(trange,14)/x
 ev=pd.DataFrame(dict(k=k,code=C[n],date=D[k],gain4=100*(x[k,n]/x[k-4,n]-1),gain5=g[k,n],gain6=100*(x[k,n]/x[k-6,n]-1),turn=turn[k,n],atr=atr[k,n],adv=adv[k,n]))
 ev['base']=base
 ev['year']=ev.date.dt.year
 # Same-day strata computed from all eligible securities, independent of outcomes.
 for col in ['turn','atr']:
  ev[col+'_hi']=(ev[col]>=ev.groupby('k')[col].transform('median')).astype(int)
 ev['stratum']=2*ev.turn_hi+ev.atr_hi
 assert ev[['gain4','gain5','gain6','turn','atr','adv']].notna().all().all()
 # Fixed-horizon mark returns; no cooling, ranks or portfolio weights.
 up=np.floor(p*110+.50000001)/100
 dn=np.floor(p*np.where((s==1)&(D.values[:,None]<np.datetime64('2026-07-06')),95,90)+.50000001)/100
 known=(z==1)&(o>0)&(p>0)&(f>0)&np.isin(s,[0,1])
 e=np.minimum(k+1,N-1)
 entry_ok=(k+1<N)&known[e,n]&(s[e,n]==0)&(o[e,n]<=up[e,n]-.02+1e-8)&(o[e,n]<=np.floor(c[k,n]*110+.50000001)/100+1e-8)
 entry_px=o[e,n]*f[e,n]
 ev['entry_ok']=entry_ok
 horizons=(1,5,10,20)
 for H in horizons:
  z0=np.minimum(k+H,N-1);mature=k+H<N
  observed=mature&entry_ok&np.isfinite(x[z0,n])
  sellable=observed&good[z0,n]&(c[z0,n]>=dn[z0,n]+.02-1e-8)&(H>1)
  gross=np.where(observed,x[z0,n]/entry_px-1,np.nan)
  ev[f'mature{H}']=mature;ev[f'observed{H}']=observed;ev[f'sellable{H}']=sellable
  ev[f'r{H}']=gross
  ev[f'net{H}']=(1+gross)*(1-.0075)/(1+.0075)-1
 ev.to_csv(OUT/'events.csv.gz',index=False,compression='gzip')
 def emit(tag,rows):
  for row in rows:print(tag+' '+json.dumps(row,allow_nan=False),flush=True)
 def num(x):
  return float(x) if np.isfinite(x) else None
 summary=[];contrasts=[];daily_rows=[]
 groups={
 'neg3_0':lambda g:(g>=-3)&(g<=0),
 'core0_3':lambda g:(g>0)&(g<3),
 'pos3_6':lambda g:(g>=3)&(g<6),
 'near0_below':lambda g:(g>=-.5)&(g<=0),
 'near0_above':lambda g:(g>0)&(g<=.5),
 'near3_below':lambda g:(g>=2.5)&(g<3),
 'near3_above':lambda g:(g>=3)&(g<3.5),
 'all_other':lambda g:~((g>0)&(g<3))}
 comparisons=[('core0_3','neg3_0'),('core0_3','pos3_6'),('near0_above','near0_below'),('near3_below','near3_above'),('core0_3','all_other')]
 periods=[('ALL',2017,2026),('2017-2020',2017,2020),('2021-2024',2021,2024),('2025-2026',2025,2026)]
 rng=np.random.default_rng(52001)
 def ci(y):
  finite=np.isfinite(y)
  if finite.sum()<30:return (None,None)
  L=len(y);B=20
  starts=rng.integers(0,L,size=(999,int(np.ceil(L/B))))
  ind=((starts[:,:,None]+np.arange(B))%L).reshape(999,-1)[:,:L]
  yy=y[ind];den=np.isfinite(yy).sum(axis=1)
  b=np.divide(np.nansum(yy,axis=1),den,out=np.full(999,np.nan),where=den>0)
  return tuple(map(float,np.nanquantile(b,[.025,.975])))
 # Core contrasts at gain horizon 5 and holding horizon 5 are primary.
 for gain_h in (4,5,6):
  ga=ev[f'gain{gain_h}']
  for H in horizons:
   col=f'net{H}'
   for period,lo,hi in periods:
    sub=ev[(ev.year>=lo)&(ev.year<=hi)&ev[f'mature{H}']]
    dates=np.where((D.year>=lo)&(D.year<=hi)&(np.arange(N)>=a)&(np.arange(N)+H<N))[0]
    for name,fn in groups.items():
     q=sub[fn(ga.loc[sub.index])]
     r=q[col].dropna()
     day=q.groupby('k')[col].mean()
     summary.append(dict(gain_h=gain_h,hold=H,period=period,group=name,eligible=len(q),entry=int(q.entry_ok.sum()),observed=len(r),sellable=int(q[f'sellable{H}'].sum()),mean=num(r.mean()),median=num(r.median()),win=num((r>0).mean()) if len(r) else None,day_mean=num(day.mean()),clip10_mean=num(r.clip(-.1,.1).mean())))
    for A,B in comparisons:
     aa=sub[groups[A](ga.loc[sub.index])];bb=sub[groups[B](ga.loc[sub.index])]
     for adjustment in ('DATE','DATE_TURN_ATR'):
      keys=['k'] if adjustment=='DATE' else ['k','stratum']
      for outcome in ('net','clip10'):
       def means(q):
        q=q[keys+[col]].copy()
        if outcome=='clip10':q[col]=q[col].clip(-.1,.1)
        return q.groupby(keys)[col].agg(['mean','count'])
       m=means(aa).join(means(bb),lsuffix='_a',rsuffix='_b',how='inner').dropna()
       m=m[(m.count_a>0)&(m.count_b>0)]
       dif=m.mean_a-m.mean_b
       d=dif if adjustment=='DATE' else dif.groupby(level='k').mean()
       yy=d.reindex(dates).to_numpy(float)
       l0,u0=ci(yy) if period=='ALL' else (None,None)
       contrasts.append(dict(gain_h=gain_h,hold=H,period=period,A=A,B=B,adjustment=adjustment,outcome=outcome,common_days=len(d),calendar_days=len(dates),mean_delta=num(d.mean()),median_delta=num(d.median()),ci_lo=l0,ci_hi=u0))
       if gain_h==5 and H==5 and period=='ALL':
        for kk,dd in d.items():daily_rows.append(dict(date=str(D[kk].date()),A=A,B=B,adjustment=adjustment,outcome=outcome,delta=float(dd)))
 pd.DataFrame(summary).to_csv(OUT/'group_summary.csv',index=False)
 pd.DataFrame(contrasts).to_csv(OUT/'contrasts.csv',index=False)
 pd.DataFrame(daily_rows).to_csv(OUT/'primary_daily.csv',index=False)
 emit('GAIN_MECH_GROUP',[v for v in summary if v['gain_h']==5 and v['hold']==5 and v['period']=='ALL'])
 emit('GAIN_MECH_CONTRAST',[v for v in contrasts if v['gain_h']==5 and v['hold']==5 or (v['period']=='ALL' and v['adjustment']=='DATE_TURN_ATR' and v['outcome']=='net' and v['A']=='core0_3' and v['B'] in ('neg3_0','pos3_6'))])
 print('GAIN_MECH_COMPLETE '+json.dumps(dict(rows=len(ev),base_raw=int(base.sum()),dates=int(ev.k.nunique()),securities=int(ev.code.nunique()),group_rows=len(summary),contrast_rows=len(contrasts),max_date=str(D[-1].date()))),flush=True)
print('GAIN_MECH_PROTOCOL '+json.dumps(dict(primary='5-day raw gain core (0,3) versus [-3,0] and [3,6), 5-session next-open to close net mark, same-day turnover/ATR median strata, equal common strata/date weights',controls='same day unadjusted; +/-0.5pp boundary comparisons; fixed +/-10% outcome clipping; 4/6 gain horizons and 1/10/20 hold horizons; three descriptive subperiods',inference='999 circular 20-trading-day block draws, pointwise descriptive intervals, not independent holdout, no multiplicity-adjusted alpha claim',limits='no cooling, rank, sizing or dynamic exits; overlapping events, endogenous matched universe, conditional observed entry/exit mark, no actual sellability guarantee, H1 same-day mark only; noncausal; same dev set; no S25 modification')),flush=True)
study('NEAR10Y',2017,'2017-01-01')
