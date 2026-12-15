import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc
OUT=Path('consensus_size02');OUT.mkdir(exist_ok=True)
def findone(root,name):
 p=list(Path(root).rglob(name));assert len(p)==1,(root,name,p);return p[0]
def read(n,t):
 return pd.read_csv(findone(f'fs{n}',t+'.csv')).query("period=='FULL'")
MA=findone('MA','dev.parquet')
assert hashlib.file_digest(open(MA,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
B=pd.read_csv(findone('base','events.csv.gz'),compression='gzip',usecols=['date','code','N_drawdown']).set_index(['date','code']).N_drawdown.to_dict()
all_results=[];year_rows=[];signal_rows=[];event_rows=[];pair_rows=[]
reference=pd.read_csv(findone('size_ref','accounts.csv'))
FIXED={'SIZE100':1.,'SIZE75':.75,'SIZE50':.5,'SIZE25':.25}
DYNAMIC=('ATR_RISK','HALF_KELLY','DRAWDOWN','MARKET_VOL','CONSENSUS_MARGIN')
ARMS=tuple(FIXED)+DYNAMIC
budget_rows=[];label_rows=[]
def clip_budget(x):return float(np.clip(x,.25,1.))
def kelly_fraction(r):
 r=np.asarray(r,float);assert len(r)>0 and np.isfinite(r).all() and (r>-1).all()
 def der(w):return float(np.mean(r/(1+w*r)))
 if der(0)<=0:return 0.
 if der(1)>=0:return 1.
 lo,hi=0.,1.
 for _ in range(40):
  mid=(lo+hi)/2
  if der(mid)>0:lo=mid
  else:hi=mid
 return (lo+hi)/2
assert kelly_fraction([-.1,.05])==0.
assert kelly_fraction([.1,.2])==1.
assert abs(kelly_fraction([.5,-.5,.5,-.5,.5])-.4)<1e-9
assert clip_budget(-1)==.25 and clip_budget(2)==1.
POLICIES=['BASE','T3','T10','STOP4','BE8','TRAIL8_4','TP8','MA5','STALL3','ATR_TRAIL','EXTEND5']
# Close-confirmed decisions only. A scheduled time cap is known in advance.
CAP={p:5 for p in POLICIES};CAP.update(T3=3,T10=10,EXTEND5=10)
def trigger(policy,day,gross,net,peak_net,peak_gross,ma_break,signal_atr):
 if gross<=(-.04 if policy=='STOP4' else -.08):return 'STOP'
 if policy=='BE8' and peak_net>=.08 and net<=0:return 'BREAKEVEN'
 if policy=='TRAIL8_4' and peak_net>=.08 and peak_net-net>=.04:return 'TRAIL4'
 if policy=='TP8' and net>=.08:return 'TAKE8'
 if policy=='MA5' and ma_break:return 'MA5'
 if policy=='STALL3' and day>=3 and net<=0:return 'STALL'
 if policy=='ATR_TRAIL' and peak_net>=.08 and np.isfinite(signal_atr) and peak_gross-gross>=signal_atr:return 'ATR_TRAIL'
 if policy=='EXTEND5' and day>=5 and (net<.08 if day==5 else False):return 'EXTEND_REJECT'
 if policy=='EXTEND5' and day>=5 and ma_break:return 'EXTEND_MA5'
 return None
assert trigger('BASE',1,-.079,-.09,0,0,True,.06) is None
assert trigger('STOP4',1,-.04,-.05,0,0,False,.06)=='STOP'
assert trigger('BE8',3,.009,-.001,.08,.09,False,.06)=='BREAKEVEN'
assert trigger('TRAIL8_4',3,.05,.041,.09,.10,False,.06)=='TRAIL4'
assert trigger('TP8',1,.09,.08,.08,.09,False,.06)=='TAKE8'
assert trigger('STALL3',2,0,-.01,0,0,False,.06) is None
assert trigger('STALL3',3,0,-.01,0,0,False,.06)=='STALL'
assert trigger('EXTEND5',5,.08,.07,.09,.1,False,.06)=='EXTEND_REJECT'
assert trigger('EXTEND5',5,.10,.09,.09,.1,False,.06) is None
assert trigger('ATR_TRAIL',3,.04,.03,.10,.11,False,.06)=='ATR_TRAIL'
assert trigger('MA5',1,.01,0,0,.01,True,.06)=='MA5'
panel=read(1,'fs_signal_panel').set_index('date')
nav=read(2,'nav')
def roll(x,n,func='mean'):
 return getattr(pd.DataFrame(x).rolling(n),func)().values
def lag(x,n=1):
 a=np.roll(x,n,axis=0);a[:n]=np.nan;return a
cost_floor=.005
def fee(x,s=0):
 return max(cost_floor*x,max(5,.0003*x)+x*(.00051+.0005*s))
def study(label,y,start):
 global cost_floor
 recent=label=='RECENT'
 df=duckdb.sql(f"""select * from '{MA}' where d between '{y-1}-09-01' and '2026-09-24' """).df()
 i,D=pd.factorize(df.d,sort=True);j,C=pd.factorize(df.code,sort=True)
 N=len(D);a=np.searchsorted(D,pd.Timestamp(start))
 assert not df.duplicated(['code','d']).any()
 def m(k):
  x=np.full((N,len(C)),np.nan);x[i,j]=df[k];return x
 o,h,l,c,p,v,t,u,z,s,f=map(m,'op hi lo cl pc vol tr amt ts st fac'.split())
 del df,i,j
 good=(z==1)&(o>0)&(c>0)&(p>0)&(h>=np.maximum(o,c))&(l<=np.minimum(o,c))&(l>0)&(v>0)&(u>0)&(t>=0)&(t<=100)&(f>0)
 x=np.where(good,c*f,np.nan);prev=lag(x)
 br=(abs(p*f/prev-1)>.005)&good&(lag(z)==1)
 ok=good&(s==0)
 ma=roll(x,5);g=100*(x/lag(x,5)-1)
 tr=roll(t,20);amt=roll(u,20)
 raw=ok&(roll((good&~br)*1.,21)==1)&(ma<roll(x,20))&(g>0)&(g<3)&(x>ma)&(tr>=4)&(roll(v,5)/roll(v,20)>=.8)
 atr=roll(np.maximum((h-l)*f,np.maximum(abs(h*f-prev),abs(l*f-prev))),14)/x
 room=lag(roll(np.where(good&np.isfinite(prev)&~br&(t>0),h*f,np.nan),60,'max'))/x-1
 clean=ok&~br&np.isfinite(prev)&(t>0)
 del g,h,l,v,t,u,br,prev
 last=np.full(len(C),-100);ranks={};margins={};stats=np.zeros(8,int);agree_count=0;both_count=0
 for k in range(a,N):
  d=str(D[k].date());r=np.flatnonzero(raw[k]);b=r[k-last[r]>=20];last[b]=k
  if k<N-1 and not len(b):stats[0]+=len(r)
  if not len(b):ranks[k]=([],[]);continue
  q=b[tr[k,b]>=np.median(tr[k,b])];q=q[np.isfinite(room[k,q])]
  if len(q):q=q[room[k,q]<np.median(room[k,q])]
  Dd={}
  for m0 in b:
   key=(d,C[m0]);Dd[m0]=np.inf
   present=clean[k-60:k+1,m0].all()
   if present != (key in B):print("mask difference",key,present)
   if present:
    peak=k-35+np.argmax(x[k-35:k-9,m0]);Dd[m0]=1-np.min(x[peak+1:k-4,m0])/x[peak,m0]
    stats[7]+=int(not abs(B.get(key,np.nan)-Dd[m0])<1e-8)
  def order(b,score):return sorted(b,key=lambda n:(score(n),-tr[k,n],-amt[k,n],n))
  F=order(q,lambda n:-atr[k,n]);S=order(b,Dd.get);ranks[k]=(F,S)
  agree=bool(F and S and F[0]==S[0]);agree_count+=int(agree);both_count+=int(bool(F and S))
  if agree and len(F)>=2 and len(S)>=2 and np.isfinite([atr[k,F[0]],atr[k,F[1]],Dd[S[0]],Dd[S[1]]]).all() and atr[k,F[0]]>0 and Dd[S[1]]>0:
   margins[k]=float(min((atr[k,F[0]]-atr[k,F[1]])/atr[k,F[0]],(Dd[S[1]]-Dd[S[0]])/Dd[S[1]]))
   assert margins[k]>=-1e-12
  signal_rows.append({'period':label,'date':d,'n_B02':len(b),'n_F':len(F),'F_top':C[F[0]] if F else '', 'S_top':C[S[0]] if S else '', 'consensus':agree,'next_session_in_sample':k<N-1})
  if k<N-1:
   stats[:5]+=[len(r),len(b),len(F),1,bool(F)]
   if recent:
    stats[5]+=int(d not in panel.index or panel.loc[d,'s_code']!=C[S[0]])
    stats[6]+=int(bool(F) and (d not in panel.index or panel.loc[d,'f_code']!=C[F[0]]))
 print('LONG_UNIVERSE '+json.dumps({'period':label,'start':str(D[a].date()),'end':str(D[-1].date()),'sessions':int(N-a),'codes':len(C),'raw_cooled_F60_B02dates_Fdates_Smismatch_Fmismatch_maskmismatch':stats.tolist()}),flush=True)
 up=np.floor(p*110+.50000001)/100;dn=np.floor(p*np.where((s==1)&(D.values[:,None]<np.datetime64('2026-07-06')),95,90)+.50000001)/100
 known=(z==1)&(o>0)&(p>0)&(f>0)&np.isin(s,[0,1])

 # Market volatility from trailing 20 close-to-close index returns, on signal date or earlier.
 ix=findone('MA','ix.parquet')
 idf=duckdb.sql(f"select trade_date,close from '{ix}' where baostock_code='sh.000852' and trade_date between '{y-1}-09-01' and '2026-09-24' order by trade_date").df()
 assert not idf.trade_date.duplicated().any()
 ixclose=idf.set_index(pd.to_datetime(idf.trade_date)).close.reindex(pd.DatetimeIndex(D))
 ixvol=ixclose.pct_change(fill_method=None).rolling(20,min_periods=20).std(ddof=1).to_numpy(float)
 # Causal rank-strength percentile. Need both runners-up; do not assign singleton an artificial winning margin.
 margin_pct={};hist=[]
 for k,m0 in sorted(margins.items()):
  if len(hist)>=20:margin_pct[k]=(sum(v<m0 for v in hist)+.5*sum(v==m0 for v in hist))/len(hist)
  hist.append(m0)
 print('SIZE_FEATURES '+json.dumps({'period':label,'joint_signal_margin_observed':len(margins),'margin_percentile_ready':len(margin_pct),'market_vol_observed_sessions':int(np.isfinite(ixvol[a:]).sum())}),flush=True)
 # State includes entry quantity, actual paid amount, last valid mark, peak close net/gross and pending reason.
 # Preserve parent's adjusted-value proxy and time-cap blocked-open fallback exactly.
 def newpos(n,qty,e):
  px=o[e,n]*f[e,n];cost=qty*o[e,n];paid=cost+fee(cost)
  return dict(n=n,qty=qty,e=e,px=px,cost=cost,paid=paid,mark=cost,pending=None,peak_net=-np.inf,peak_gross=-np.inf,signal_atr=atr[e-1,n])
 def step(P,k,policy):
  n,qty,e,px,paid,cost=(P[z0] for z0 in ('n','qty','e','px','paid','cost'))
  cap=CAP[policy];day=k-e+1;sell=None;reason=None;phase=None
  if k>e and (P['pending'] or s[k,n]==1) and known[k,n] and o[k,n]>dn[k,n]+1e-8:
   sell=o[k,n]*f[k,n];reason=P['pending'] or 'ST';phase='OPEN'
  # Scheduled exits are known in advance. Never use a dynamic close condition to fill at that close.
  if sell is None and day>=cap and good[k,n] and c[k,n]>dn[k,n]+1e-8:
   sell=x[k,n];reason='TIME';phase='CLOSE'
  # Do not count the close of a day on which we already exited at the open.
  if phase!='OPEN' and np.isfinite(x[k,n]):
   P['mark']=x[k,n]/px*qty*o[e,n]
   nr=(P['mark']-fee(P['mark'],1))/paid-1;gr=x[k,n]/px-1
   P['peak_net']=max(P['peak_net'],nr);P['peak_gross']=max(P['peak_gross'],gr)
  if sell is not None:
   gross_proceeds=qty*o[e,n]*sell/px;exit_fee=fee(gross_proceeds,1);net=gross_proceeds-exit_fee
   rr=net/paid-1
   return dict(code=C[n],entry=e,exit=k,entry_date=str(D[e].date()),exit_date=str(D[k].date()),qty=qty,paid=paid,net=net,pnl=net-paid,net_return=rr,exit_fee=exit_fee,reason=reason,phase=phase,holding_sessions=day,peak_close_net=float(P['peak_net']) if np.isfinite(P['peak_net']) else None,peak_close_gross=float(P['peak_gross']) if np.isfinite(P['peak_gross']) else None)
  if not P['pending']:
   if day>=cap:P['pending']='TIME_BLOCKED'
   elif s[k,n]==1:P['pending']='ST'
   elif ok[k,n] and np.isfinite(x[k,n]):
    nr=(P['mark']-fee(P['mark'],1))/paid-1;gr=x[k,n]/px-1
    P['pending']=trigger(policy,day,gr,nr,P['peak_net'],P['peak_gross'],bool(np.isfinite(ma[k,n]) and x[k,n]<ma[k,n]),P['signal_atr'])
  return None
 def build_labels(bps):
  global cost_floor
  cost_floor=bps/10000
  ls=[];attempts=0;afford=0;filled=0;open0=0
  # Independent hypothetical 20k STOP4 orders for every strict consensus signal, no occupancy restriction.
  for k,(F,S) in sorted(ranks.items()):
   if k>=N-1 or not F or not S or F[0]!=S[0]:continue
   attempts+=1;n=F[0];cap=math.floor(c[k,n]*110+.50000001)/100
   qty=int(20000/(100*cap))*100
   while qty and qty*cap+fee(qty*cap)>20000:qty-=100
   if not qty:continue
   afford+=1;e=k+1
   if not(known[e,n] and s[e,n]==0 and o[e,n]<up[e,n]-1e-8 and o[e,n]<=cap+1e-8):continue
   filled+=1;P=newpos(n,qty,e);fill=None
   for j0 in range(e,N):
    fill=step(P,j0,'STOP4')
    if fill is not None:break
   if fill is None:open0+=1;continue
   rr=float(fill['net_return']);assert np.isfinite(rr) and rr>-1
   ls.append((int(fill['exit']),int(k),rr))
   label_rows.append(dict(period=label,bps=bps,signal_date=str(D[k].date()),exit_date=fill['exit_date'],code=C[n],net_return=rr))
  ls.sort()
  print('SIZE_LABELS '+json.dumps({'period':label,'bps':bps,'attempts':attempts,'affordable':afford,'filled':filled,'closed':len(ls),'open':open0}),flush=True)
  return ls
 def run(policy,bps,arm,labels,seed=20000):
  assert policy=='STOP4' and arm in ARMS
  global cost_floor
  cost_floor=bps/10000
  cash=float(seed);pos=None;order=None;rows=[];fills=[];entries=[];fees=0.;buys=0;planned=0;blocked=0;unaffordable=0
  peak=float(seed);targets=[];fallbacks=0
  for k in range(a,N):
   if order is not None:
    n,qty,cap=order;order=None
    if known[k,n] and s[k,n]==0 and o[k,n]<up[k,n]-1e-8 and o[k,n]<=cap+1e-8:
     pos=newpos(n,qty,k);cash-=pos['paid'];fees+=fee(pos['cost']);buys+=1;entries.append((n,qty,k))
    else:blocked+=1
   held='' if pos is None else C[pos['n']]
   if pos is not None:
    fill=step(pos,k,policy)
    if fill is not None:
     cash+=fill['net'];fees+=fill['exit_fee'];fills.append(fill);pos=None
   value=0 if pos is None else pos['mark'];total=cash+value
   assert cash>=-1e-6 and total>0
   peak=max(peak,total)
   rows.append([D[k],total,cash,held,value/total])
   if k==N-1 or pos is not None:continue
   F,S=ranks[k]
   if not F or not S or F[0]!=S[0]:continue
   n=F[0];cap=math.floor(c[k,n]*110+.50000001)/100
   raw_fraction=None;state=None;fallback=False;history_n=None;last_label=None
   if arm in FIXED:raw_fraction=FIXED[arm]
   elif arm=='ATR_RISK':
    state=float(atr[k,n]) if np.isfinite(atr[k,n]) and atr[k,n]>0 else None
    if state is not None:raw_fraction=.02/max(.04,state)
   elif arm=='HALF_KELLY':
    obs=[z0 for z0 in labels if z0[0]<k][-60:];history_n=len(obs)
    if obs:
     assert obs[-1][0]<k;last_label=str(D[obs[-1][0]].date())
    if history_n>=30:
     state=kelly_fraction([z0[2] for z0 in obs]);raw_fraction=.5*state
   elif arm=='DRAWDOWN':
    state=1-total/peak;raw_fraction=1-3*state
   elif arm=='MARKET_VOL':
    state=float(ixvol[k]) if np.isfinite(ixvol[k]) and ixvol[k]>0 else None
    if state is not None:raw_fraction=.01/state
   elif arm=='CONSENSUS_MARGIN':
    state=margin_pct.get(k)
    if state is not None:raw_fraction=.25+.75*state
   if raw_fraction is None:raw_fraction=.5;fallback=True;fallbacks+=1
   fraction=clip_budget(raw_fraction)
   targets.append(fraction);budget=fraction*cash;qty=int(budget/(100*cap))*100
   while qty and qty*cap+fee(qty*cap)>budget:qty-=100
   budget_rows.append(dict(period=label,bps=bps,arm=arm,date=str(D[k].date()),code=C[n],equity=float(cash),raw_fraction=float(raw_fraction),fraction=fraction,state=state,fallback=fallback,history_n=history_n,last_label=last_label,qty=qty,cap=cap))
   if qty:order=(n,qty,cap);planned+=1
   else:unaffordable+=1
  A=pd.DataFrame(rows,columns='date nav cash code exposure'.split())
  T=pd.DataFrame(fills,columns=['code','entry','exit','entry_date','exit_date','qty','paid','net','pnl','net_return','exit_fee','reason','phase','holding_sessions','peak_close_net','peak_close_gross'])
  assert planned==buys+blocked and buys==len(T)+int(pos is not None)
  assert abs(total-seed-T.pnl.sum()-(pos['mark']-pos['paid'] if pos else 0))<1e-5
  name=f'{label}_{arm}_{bps}';A.to_csv(OUT/(name+'_nav.csv'),index=False);T.to_csv(OUT/(name+'_trades.csv'),index=False)
  nv=np.r_[seed,A.nav.to_numpy(float)];dd=1-nv/np.maximum.accumulate(nv);mdd=float(dd.max())
  years=(D[-1]-D[a]).days/365.2425;cagr=float((total/seed)**(1/years)-1)
  ret=T.net_return;prior=A[A.date.dt.year<2025];pv=np.r_[seed,prior.nav.to_numpy(float)]
  result=dict(period=label,policy=policy,arm=arm,fraction=FIXED.get(arm),bps=bps,sessions=int(N-a),final=float(total),total_return=float(total/seed-1),cagr=cagr,mdd=mdd,calmar=cagr/mdd if mdd else None,mean_exposure=float(A.exposure.mean()),closed=len(T),open=int(pos is not None),planned=planned,blocked=blocked,unaffordable=unaffordable,fees=float(fees),mean_trade=float(ret.mean()) if len(T) else None,win=float((ret>0).mean()) if len(T) else None,loss8=float((ret<=-.08).mean()) if len(T) else None,gain10=float((ret>=.1).mean()) if len(T) else None,mean_holding=float(T.holding_sessions.mean()) if len(T) else None,pre2025_return=float(pv[-1]/seed-1) if len(prior) else None,pre2025_mdd=float((1-pv/np.maximum.accumulate(pv)).max()) if len(prior) else None)
  result['exit_reasons']={str(k):int(v) for k,v in T.reason.value_counts().items()}
  daily=nv[1:]/nv[:-1]-1
  vol=float(np.std(daily,ddof=1)*np.sqrt(252))
  result.update(annualized_daily_vol=vol,sharpe_zero_cash=float(np.mean(daily)*252/vol) if vol else None,monthly_worst=float(A.set_index('date').nav.resample('ME').last().pipe(lambda z: z/z.shift(1,fill_value=seed)-1).min()),max_daily_loss=float(daily.min()),max_exposure=float(A.exposure.max()),mean_entry_paid=float(T.paid.mean()) if len(T) else None,fee_over_initial=float(fees/seed))
  # Account loss from entry-paid to exit, as a fraction of total equity just before entry.
  pre=A.set_index('date').nav.shift(1,fill_value=seed)
  rr=T.pnl.to_numpy(float)/pre.reindex(pd.to_datetime(T.entry_date)).to_numpy(float)
  assert np.isfinite(rr).all()
  result.update(worst_trade_account_loss=float(rr.min()) if len(rr) else None,trade_account_loss_ge4=float((rr<=-.04).mean()) if len(rr) else None)
  result.update(target_mean=float(np.mean(targets)) if targets else None,target_min=float(min(targets)) if targets else None,target_max=float(max(targets)) if targets else None,target_decisions=len(targets),fallbacks=fallbacks)
  assert len(targets)==planned+unaffordable
  if arm in FIXED:
   ref=reference[(reference.period==label)&(reference.fraction==FIXED[arm])&(reference.bps==bps)]
   assert len(ref)==1
   q=ref.iloc[0];assert abs(q['final']-total)<1e-5 and abs(q['mdd']-mdd)<1e-10 and int(q['closed'])==len(T),(result,q.to_dict())
   parent=pd.read_csv(findone('size_ref',f'{label}_{int(FIXED[arm]*100)}_{bps}_nav.csv'))
   assert len(parent)==len(A) and list(pd.to_datetime(parent.date))==list(A.date)
   err=float(np.max(abs(parent.nav.to_numpy()-A.nav.to_numpy())))
   assert err<1e-5,(name,err)
   result['parent_nav_error']=err
  for yr,group in A.groupby(A.date.dt.year):
   before=A[A.date<group.date.iloc[0]]
   base=float(before.nav.iloc[-1]) if len(before) else seed
   year_rows.append(dict(period=label,policy=policy,arm=arm,fraction=FIXED.get(arm),bps=bps,year=int(yr),return_pct=float(group.nav.iloc[-1]/base-1)))
  all_results.append(result);print('SIZE2_ACCOUNT '+json.dumps(result,allow_nan=False),flush=True)
  return entries,T
 for bps in (50,20):
  labels=build_labels(bps)
  for arm in ARMS:run('STOP4',bps,arm,labels)
 return
print('SIZE2_PROTOCOL '+json.dumps({'scope':'existing development only; no sealed dates; no optimization','entry':'same strict consensus; one slot; original raw price cap and 100-share lots; no replacement','exit':'same STOP4, fifth session close, next eligible open after stop','fixed':FIXED,'dynamic':DYNAMIC,'dynamic_rules':'all clip to 25%-100%, missing fallback 50%; ATR_RISK .02/max(.04,signal relative ATR14); HALF_KELLY .5*bounded empirical log-optimal fraction using last60 prior matured independent 20k STOP4 labels, min30; DRAWDOWN 1-3*account close drawdown including current close; MARKET_VOL .01/CSI1000 trailing20 daily close return sample SD; CONSENSUS_MARGIN .25+.75*prior expanding percentile of min normalized F ATR runner-up lead and S depth runner-up lead, min20 prior valid margins and both runners-up required; no tuning, fixed floor means ATR/market risk targets are soft not guarantees','budget':'fixed fraction of current account equity when flat; idle cash earns zero; not leverage; no intratrade rebalancing','cost':[50,20],'initial':20000,'periods':['RECENT','FIVEY','NEAR10Y'],'primary':'return, CAGR, MDD, Calmar, exposure, integer lot affordability; 50bp primary; 20bp sensitivity','limitations':'legacy adjusted-value and limit execution proxies; old clean-mask mismatches; nested reused development horizons; exploratory risk-return comparison, not optimal sizing or independent validation'}),flush=True)
for label,y,start in [('RECENT',2025,'2025-01-01'),('FIVEY',2021,'2021-09-24'),('NEAR10Y',2017,'2017-01-01')]:
 study(label,y,start)
 gc.collect()
pd.DataFrame(all_results).to_csv(OUT/'accounts.csv',index=False)
pd.DataFrame(year_rows).to_csv(OUT/'annual.csv',index=False)
pd.DataFrame(signal_rows).to_csv(OUT/'signals.csv',index=False)
pd.DataFrame(budget_rows).to_csv(OUT/'budget_decisions.csv',index=False)
pd.DataFrame(label_rows).to_csv(OUT/'kelly_labels.csv',index=False)
assert len(all_results)==54 and sum('parent_nav_error' in r for r in all_results)==24
print('SIZE2_COMPLETE '+json.dumps({'accounts':len(all_results),'parent_parity':24,'no_sealed_data':True}),flush=True)
