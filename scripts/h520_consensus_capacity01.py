import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc
OUT=Path('consensus_capacity01');OUT.mkdir(exist_ok=True)
def findone(root,name):
 p=list(Path(root).rglob(name));assert len(p)==1,(root,name,p);return p[0]
def read(n,t):
 return pd.read_csv(findone(f'fs{n}',t+'.csv')).query("period=='FULL'")
MA=findone('MA','dev.parquet')
assert hashlib.file_digest(open(MA,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
all_results=[];year_rows=[];signal_rows=[];event_rows=[];pair_rows=[]
reference=pd.read_csv(findone('exec_ref','accounts.csv'))
frozen=pd.read_csv(findone('exec_ref','signals.csv'),dtype={'F_top':str,'S_top':str})
FRACTIONS=(.25,)
SEEDS=(5000,10000,20000,30000,50000,100000,200000,500000,1000000,2000000,5000000,10000000)
SCENARIOS={'BASE20':(20,False,False),'BASE50':(50,False,False),'COMBINED75':(75,True,True)}
EPS=0.
POLICIES=['BASE','T3','T10','STOP4','BE8','TRAIL8_4','TP8','MA5','STALL3','ATR_TRAIL','EXTEND5']
# Close-confirmed decisions only. A scheduled time cap is known in advance.
CAP={p:5 for p in POLICIES};CAP.update(T3=3,T10=10,EXTEND5=10)
def trigger(policy,day,gross,net,peak_net,peak_gross,ma_break,signal_atr):
 if gross<=(-.04 if policy=='STOP4' else -.08)+EPS:return 'STOP'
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
def roll(x,n,func='mean'):
 return getattr(pd.DataFrame(x).rolling(n),func)().values
def lag(x,n=1):
 a=np.roll(x,n,axis=0);a[:n]=np.nan;return a
cost_floor=.005
def fee(x,s=0):
 return max(cost_floor*x,max(5,.0003*x)+x*(.00051+.0005*s))
def study(label,y,start):
 global cost_floor
 ss=frozen[(frozen.period==label)&(frozen.consensus==True)].copy()
 assert len(ss)=={'RECENT':85,'FIVEY':209,'NEAR10Y':354}[label]
 assert ss.F_top.eq(ss.S_top).all() and not ss.date.duplicated().any()
 codes=sorted(ss.F_top.unique())
 code_sql=','.join("'"+str(c)+"'" for c in codes)
 df=duckdb.sql(f"""select * from '{MA}' where d between '{y-1}-09-01' and '2026-09-24' and code in ({code_sql})""").df()
 i,D=pd.factorize(df.d,sort=True);j,C=pd.factorize(df.code,sort=True)
 N=len(D);a=np.searchsorted(D,pd.Timestamp(start))
 refdates=pd.read_csv(findone('exec_ref',f'{label}_25_BASE50_nav.csv')).date
 assert list(pd.to_datetime(refdates))==list(D[a:])
 assert not df.duplicated(['code','d']).any()
 def m(k):
  x=np.full((N,len(C)),np.nan);x[i,j]=df[k];return x
 o,h,l,c,p,v,t,u,z,s,f=map(m,'op hi lo cl pc vol tr amt ts st fac'.split())
 del df,i,j
 good=(z==1)&(o>0)&(c>0)&(p>0)&(h>=np.maximum(o,c))&(l<=np.minimum(o,c))&(l>0)&(v>0)&(u>0)&(t>=0)&(t<=100)&(f>0)
 x=np.where(good,c*f,np.nan);ok=good&(s==0);prev=lag(x)
 ma=roll(x,5);atr=roll(np.maximum((h-l)*f,np.maximum(abs(h*f-prev),abs(l*f-prev))),14)/x
 adv=roll(u,20)
 dateidx={str(pd.Timestamp(d).date()):k for k,d in enumerate(D)};codeidx={c:n for n,c in enumerate(C)}
 ranks={k:([],[]) for k in range(a,N)}
 for row in ss.itertuples():
  n=codeidx[row.F_top];k=dateidx[row.date];ranks[k]=([n],[n])
 del h,l,v,t,u,prev
 print('CAP_INPUT '+json.dumps({'period':label,'sessions':int(N-a),'signals':len(ss),'codes':len(C)}),flush=True)
 up=np.floor(p*110+.50000001)/100;dn=np.floor(p*np.where((s==1)&(D.values[:,None]<np.datetime64('2026-07-06')),95,90)+.50000001)/100
 known=(z==1)&(o>0)&(p>0)&(f>0)&np.isin(s,[0,1])

 # State includes entry quantity, actual paid amount, last valid mark, peak close net/gross and pending reason.
 # Preserve parent's adjusted-value proxy and time-cap blocked-open fallback exactly.
 def newpos(n,qty,e):
  px=o[e,n]*f[e,n];cost=qty*o[e,n];paid=cost+fee(cost)
  return dict(n=n,qty=qty,e=e,px=px,cost=cost,paid=paid,mark=cost,pending=None,peak_net=-np.inf,peak_gross=-np.inf,signal_atr=atr[e-1,n])
 def step(P,k,policy,delay,strict):
  n,qty,e,px,paid,cost=(P[z0] for z0 in ('n','qty','e','px','paid','cost'))
  cap=CAP[policy];day=k-e+1;sell=None;reason=None;phase=None
  if k>e and (P['pending'] or s[k,n]==1) and known[k,n] and (o[k,n]>=dn[k,n]+.02-1e-8 if strict else o[k,n]>dn[k,n]+1e-8):
   sell=o[k,n]*f[k,n];reason=P['pending'] or 'ST';phase='OPEN'
  # Scheduled exits are known in advance. Never use a dynamic close condition to fill at that close.
  if sell is None and day>=cap and not delay and good[k,n] and (c[k,n]>=dn[k,n]+.02-1e-8 if strict else c[k,n]>dn[k,n]+1e-8):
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
   if day>=cap:P['pending']='TIME_DELAY' if delay else 'TIME_BLOCKED'
   elif s[k,n]==1:P['pending']='ST'
   elif ok[k,n] and np.isfinite(x[k,n]):
    nr=(P['mark']-fee(P['mark'],1))/paid-1;gr=x[k,n]/px-1
    P['pending']=trigger(policy,day,gr,nr,P['peak_net'],P['peak_gross'],bool(np.isfinite(ma[k,n]) and x[k,n]<ma[k,n]),P['signal_atr'])
  return None
 def run(policy,scenario,fraction,seed=20000,legacy=False):
  global EPS
  EPS=0. if legacy else 1e-12
  assert policy=='STOP4' and 0<fraction<=1
  bps,delay,strict=SCENARIOS[scenario]
  global cost_floor
  cost_floor=bps/10000
  cash=float(seed);pos=None;order=None;rows=[];fills=[];entries=[];fees=0.;buys=0;planned=0;blocked=0;unaffordable=0;participation=[];utilization=[];opportunities=0
  for k in range(a,N):
   if order is not None:
    n,qty,cap=order;order=None
    if known[k,n] and s[k,n]==0 and (o[k,n]<=up[k,n]-.02+1e-8 if strict else o[k,n]<up[k,n]-1e-8) and o[k,n]<=cap+1e-8:
     pos=newpos(n,qty,k);utilization.append(pos['paid']/(fraction*cash));participation.append(pos['cost']/adv[k-1,n]);cash-=pos['paid'];fees+=fee(pos['cost']);buys+=1;entries.append((n,qty,k))
    else:blocked+=1
   held='' if pos is None else C[pos['n']]
   if pos is not None:
    fill=step(pos,k,policy,delay,strict)
    if fill is not None:
     cash+=fill['net'];fees+=fill['exit_fee'];fills.append(fill);pos=None
   value=0 if pos is None else pos['mark'];total=cash+value
   assert cash>=-1e-6 and total>0
   rows.append([D[k],total,cash,held,value/total])
   if k==N-1 or pos is not None:continue
   F,S=ranks[k]
   if not F or not S or F[0]!=S[0]:continue
   opportunities+=1;n=F[0];cap=math.floor(c[k,n]*110+.50000001)/100;budget=fraction*cash;qty=int(budget/(100*cap))*100
   while qty and qty*cap+fee(qty*cap)>budget:qty-=100
   if qty:order=(n,qty,cap);planned+=1
   else:unaffordable+=1
  A=pd.DataFrame(rows,columns='date nav cash code exposure'.split())
  T=pd.DataFrame(fills,columns=['code','entry','exit','entry_date','exit_date','qty','paid','net','pnl','net_return','exit_fee','reason','phase','holding_sessions','peak_close_net','peak_close_gross'])
  assert planned==buys+blocked and buys==len(T)+int(pos is not None)
  assert abs(total-seed-T.pnl.sum()-(pos['mark']-pos['paid'] if pos else 0))<max(1e-5,seed*1e-10)
  name=f'{label}_{seed}_{scenario}'+('_legacy' if legacy else '');A.to_csv(OUT/(name+'_nav.csv'),index=False);T.to_csv(OUT/(name+'_trades.csv'),index=False)
  nv=np.r_[seed,A.nav.to_numpy(float)];dd=1-nv/np.maximum.accumulate(nv);mdd=float(dd.max())
  years=(D[-1]-D[a]).days/365.2425;cagr=float((total/seed)**(1/years)-1)
  ret=T.net_return;prior=A[A.date.dt.year<2025];pv=np.r_[seed,prior.nav.to_numpy(float)]
  result=dict(period=label,seed=seed,legacy=legacy,policy=policy,fraction=fraction,scenario=scenario,bps=bps,sessions=int(N-a),final=float(total),total_return=float(total/seed-1),cagr=cagr,mdd=mdd,calmar=cagr/mdd if mdd else None,mean_exposure=float(A.exposure.mean()),closed=len(T),open=int(pos is not None),planned=planned,blocked=blocked,unaffordable=unaffordable,fees=float(fees),mean_trade=float(ret.mean()) if len(T) else None,win=float((ret>0).mean()) if len(T) else None,loss8=float((ret<=-.08).mean()) if len(T) else None,gain10=float((ret>=.1).mean()) if len(T) else None,mean_holding=float(T.holding_sessions.mean()) if len(T) else None,pre2025_return=float(pv[-1]/seed-1) if len(prior) else None,pre2025_mdd=float((1-pv/np.maximum.accumulate(pv)).max()) if len(prior) else None)
  result['exit_reasons']={str(k):int(v) for k,v in T.reason.value_counts().items()}
  daily=nv[1:]/nv[:-1]-1
  vol=float(np.std(daily,ddof=1)*np.sqrt(252))
  result.update(annualized_daily_vol=vol,sharpe_zero_cash=float(np.mean(daily)*252/vol) if vol else None,monthly_worst=float(A.set_index('date').nav.resample('ME').last().pipe(lambda z: z/z.shift(1,fill_value=seed)-1).min()),max_daily_loss=float(daily.min()),max_exposure=float(A.exposure.max()),mean_entry_paid=float(T.paid.mean()) if len(T) else None,fee_over_initial=float(fees/seed))
  # Account loss from entry-paid to exit, as a fraction of total equity just before entry.
  pre=A.set_index('date').nav.shift(1,fill_value=seed)
  rr=T.pnl.to_numpy(float)/pre.reindex(pd.to_datetime(T.entry_date)).to_numpy(float)
  assert np.isfinite(rr).all()
  result.update(worst_trade_account_loss=float(rr.min()) if len(rr) else None,trade_account_loss_ge4=float((rr<=-.04).mean()) if len(rr) else None)
  result.update(delay_time_exit=delay,two_tick_buffer=strict,late_exits=int((T.holding_sessions>5).sum()))
  pp=np.array(participation,float);uu=np.array(utilization,float)
  assert np.isfinite(pp).all() and np.isfinite(uu).all()
  result.update(opportunities=opportunities,afford_rate=planned/opportunities if opportunities else None,mean_budget_util=float(uu.mean()) if len(uu) else None,adv_part_p50=float(np.median(pp)) if len(pp) else None,adv_part_p90=float(np.quantile(pp,.9)) if len(pp) else None,adv_part_max=float(pp.max()) if len(pp) else None)
  if legacy:
   ref=reference[(reference.period==label)&(reference.fraction==fraction)&(reference.scenario==scenario)]
   assert seed==20000 and len(ref)==1
   parent=pd.read_csv(findone('exec_ref',f'{label}_25_{scenario}_nav.csv'))
   assert list(pd.to_datetime(parent.date))==list(A.date)
   err=float(np.max(abs(parent.nav.to_numpy()-A.nav.to_numpy())))
   assert err<1e-5 and int(ref.iloc[0].closed)==len(T),(name,err)
   print('CAP_PARITY '+json.dumps({'period':label,'scenario':scenario,'error':err}),flush=True)
   return
  for yr,group in A.groupby(A.date.dt.year):
   before=A[A.date<group.date.iloc[0]]
   base=float(before.nav.iloc[-1]) if len(before) else seed
   year_rows.append(dict(period=label,seed=seed,policy=policy,fraction=fraction,scenario=scenario,bps=bps,year=int(yr),return_pct=float(group.nav.iloc[-1]/base-1)))
  all_results.append(result);print('CAP_ACCOUNT '+json.dumps(result,allow_nan=False),flush=True)
  return entries,T
 for scenario in SCENARIOS:
  run('STOP4',scenario,.25,20000,legacy=True)
  for seed in SEEDS:run('STOP4',scenario,.25,seed)
 return
print('CAP_PROTOCOL '+json.dumps({'scope':'frozen prior development signals, same raw price data and original engine, repaired STOP4 tolerance 1e-12; no sealed data, no parameter tuning','seeds':SEEDS,'fraction':.25,'scenarios':SCENARIOS,'limits':'no size-dependent impact, partial fill or auction queue model; order size / trailing 20d ADV is diagnostic only; historical S25 returns before prospective 10% governance pause; cash idle; corporate action adjusted value proxy','calibration':'9 exact legacy S25 NAV parity checks at 20k; corrected 20k compare independent audit'}),flush=True)
for label,y,start in [('RECENT',2025,'2025-01-01'),('FIVEY',2021,'2021-09-24'),('NEAR10Y',2017,'2017-01-01')]:
 study(label,y,start)
 gc.collect()
pd.DataFrame(all_results).to_csv(OUT/'accounts.csv',index=False)
pd.DataFrame(year_rows).to_csv(OUT/'annual.csv',index=False)
pd.DataFrame(signal_rows).to_csv(OUT/'signals.csv',index=False)
assert len(all_results)==108
print('CAP_COMPLETE '+json.dumps({'accounts':len(all_results),'legacy_parity':9,'no_sealed_data':True}),flush=True)
