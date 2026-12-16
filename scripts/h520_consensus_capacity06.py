import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc
OUT=Path('consensus_capacity06');OUT.mkdir(exist_ok=True)
def findone(root,name):
 p=list(Path(root).rglob(name));assert len(p)==1,(root,name,p);return p[0]
def read(n,t):
 return pd.read_csv(findone(f'fs{n}',t+'.csv')).query("period=='FULL'")
MA=findone('MA','dev.parquet')
assert hashlib.file_digest(open(MA,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
all_results=[];year_rows=[];signal_rows=[];event_rows=[];pair_rows=[]
reference=pd.read_csv(findone('cap5_ref','accounts.csv'))
frozen=pd.read_csv(findone('exec_ref','signals.csv'),dtype={'F_top':str,'S_top':str})
CONTROLS=('FULL','GAP','ADV01','ADV05','ADV10')
FACTORS=('ADV','RELADV','FLOAT','TURN','ATR','PRICE')
MODES=CONTROLS+('FIX25','FIX50')+tuple('R25_'+f for f in FACTORS)+('R25_INVADV','R50_ADV','R50_INVADV')
SEEDS=(20000,100000,1000000)
PERMUTATIONS=2000
feature_rows=[];reg_rows=[];group_rows=[]
SCENARIOS={'BASE50':(50,False,False),'COMBINED75':(75,True,True)}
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
 turn20=roll(t,20);relative=adv/roll(u,60);floatproxy=adv/(turn20/100.)
 # Full original database market proxy; not restricted to ex-post consensus names.
 market=duckdb.sql(f"""select d, median(cl/pc-1) as med, avg(case when cl>pc then 1.0 else 0.0 end) as breadth from '{MA}' where d between '{y-1}-09-01' and '2026-09-24' and ts=1 and st=0 and cl>0 and pc>0 group by d order by d""").df().set_index('d').reindex(D)
 market20=market.med.rolling(20).sum().to_numpy();breadth20=market.breadth.rolling(20).mean().to_numpy()
 dateidx={str(pd.Timestamp(d).date()):k for k,d in enumerate(D)};codeidx={c:n for n,c in enumerate(C)}
 ranks={k:([],[]) for k in range(a,N)}
 for row in ss.itertuples():
  n=codeidx[row.F_top];k=dateidx[row.date];ranks[k]=([n],[n])
 # All signals, including ignored and unfilled. No outcome is used to form ranks.
 features={};weights={};history={f:[] for f in FACTORS};last=None
 for k in range(a,N):
  F,S=ranks[k]
  if not F or not S or F[0]!=S[0]:continue
  n=F[0];gap=k-last if last is not None else 99999;last=k
  vals=dict(ADV=adv[k,n],RELADV=relative[k,n],FLOAT=floatproxy[k,n],TURN=turn20[k,n],ATR=atr[k,n],PRICE=c[k,n])
  ft=dict(date=str(pd.Timestamp(D[k]).date()),code=C[n],k=k,n=n,gap=gap,market20=market20[k],breadth20=breadth20[k],**vals)
  ranks0={}
  for fac_name,v0 in vals.items():
   past=np.array(history[fac_name][-60:],float);past=past[np.isfinite(past)]
   ranks0[fac_name]=float((np.sum(past<v0)+.5*np.sum(past==v0))/len(past)) if len(past)>=20 and np.isfinite(v0) else .5
   history[fac_name].append(float(v0))
  assert all(0<=p0<=1 for p0 in ranks0.values())
  ft.update({f+'_rank':v0 for f,v0 in ranks0.items()});features[k]=ft;weights[k]=ranks0
 del h,l,v,t,u,prev,turn20,relative,floatproxy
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
   P['mark']=x[k,n]*P['units'] if 'units' in P else x[k,n]/px*qty*o[e,n]
   nr=(P['mark']-fee(P['mark'],1))/paid-1;gr=x[k,n]/px-1
   P['peak_net']=max(P['peak_net'],nr);P['peak_gross']=max(P['peak_gross'],gr)
  if sell is not None:
   gross_proceeds=P['units']*sell if 'units' in P else qty*o[e,n]*sell/px;exit_fee=fee(gross_proceeds,1);net=gross_proceeds-exit_fee
   rr=net/paid-1
   return dict(code=C[n],entry=e,exit=k,entry_date=str(D[e].date()),exit_date=str(D[k].date()),qty=qty,paid=paid,net=net,pnl=net-paid,net_return=rr,exit_fee=exit_fee,reason=reason,phase=phase,holding_sessions=day,peak_close_net=float(P['peak_net']) if np.isfinite(P['peak_net']) else None,peak_close_gross=float(P['peak_gross']) if np.isfinite(P['peak_gross']) else None)
  if not P['pending']:
   if day>=cap:P['pending']='TIME_DELAY' if delay else 'TIME_BLOCKED'
   elif s[k,n]==1:P['pending']='ST'
   elif ok[k,n] and np.isfinite(x[k,n]):
    nr=(P['mark']-fee(P['mark'],1))/paid-1;gr=x[k,n]/px-1
    P['pending']=trigger(policy,day,gr,nr,P['peak_net'],P['peak_gross'],bool(np.isfinite(ma[k,n]) and x[k,n]<ma[k,n]),P['signal_atr'])
  return None
 def run(scenario,mode,seed,fixed=None):
  global EPS,cost_floor
  EPS=1e-12
  bps,delay,strict=SCENARIOS[scenario];cost_floor=bps/10000
  cash=float(seed);pos=None;order=None;rows=[];fills=[];last_signal=None
  planned=blocked=unaffordable=slot_blocked=signal_count=buys=0;fees=0.;participation=[]
  liq={'ADV01':.001,'ADV05':.005,'ADV10':.01}.get(mode.replace('GAP_',''))
  for k in range(a,N):
   if order is not None:
    n,qty,cap,eq,g,adv0,budget=order;order=None
    if known[k,n] and s[k,n]==0 and (o[k,n]<=up[k,n]-.02+1e-8 if strict else o[k,n]<up[k,n]-1e-8) and o[k,n]<=cap+1e-8:
     assert pos is None
     pos=newpos(n,qty,k);assert pos['paid']<=cash+1e-7
     pos.update(pre_equity=eq,signal_gap=g,signal_adv=adv0,decision_budget=budget)
     cash-=pos['paid'];fees+=fee(pos['cost']);buys+=1;participation.append(pos['cost']/adv0)
    else:blocked+=1
   if pos is not None:
    fill=step(pos,k,'STOP4',delay,strict)
    if fill is not None:
     cash+=fill['net'];fees+=fill['exit_fee']
     fill.update(pre_equity=pos['pre_equity'],signal_gap=pos['signal_gap'],signal_adv=pos['signal_adv'],decision_budget=pos['decision_budget'],entry_cost=pos['cost'],entry_weight=pos['paid']/pos['pre_equity'],gross_ratio=(fill['net']+fill['exit_fee'])/pos['cost'])
     fills.append(fill);pos=None
   value=0. if pos is None else pos['mark'];equity=cash+value
   assert cash>=-1e-6 and equity>0
   rows.append([D[k],equity,cash,value/equity])
   if k==N-1:continue
   F,S=ranks[k];has=bool(F and S and F[0]==S[0])
   gap=k-last_signal if last_signal is not None else 99999
   if has:signal_count+=1;last_signal=k
   if not has:continue
   if pos is not None:slot_blocked+=1;continue
   n=F[0];cap=math.floor(c[k,n]*110+.50000001)/100
   if fixed is not None:w=fixed
   elif mode.startswith('R25_') or mode.startswith('R50_'):
    risk,fac=mode.split('_',1);p0=weights[k]['ADV' if fac=='INVADV' else fac]
    if fac=='INVADV':p0=1-p0
    w=(.125+.25*p0) if risk=='R25' else (.25+.5*p0)
   elif mode=='FIX25':w=.25
   elif mode=='FIX50':w=.5
   else:w=(1. if gap>=5 else .5 if gap>=3 else .25) if 'GAP' in mode else 1.
   budget=cash*w
   adv0=adv[k,n]
   if liq is not None:budget=min(budget,liq*adv0) if np.isfinite(adv0) else 0.
   qty=int(budget/(100*cap))*100 if np.isfinite(cap) and cap>0 else 0
   while qty and qty*cap+fee(qty*cap)>budget:qty-=100
   if qty:order=(n,qty,cap,equity,gap,adv0,budget);planned+=1
   else:unaffordable+=1
  A=pd.DataFrame(rows,columns=['date','nav','cash','exposure'])
  T=pd.DataFrame(fills,columns=['code','entry','exit','entry_date','exit_date','qty','paid','net','pnl','net_return','exit_fee','reason','phase','holding_sessions','peak_close_net','peak_close_gross','pre_equity','signal_gap','signal_adv','decision_budget','entry_cost','entry_weight','gross_ratio'])
  assert planned==buys+blocked and buys==len(T)+int(pos is not None)
  assert abs(equity-seed-T.pnl.sum()-(pos['mark']-pos['paid'] if pos else 0))<max(1e-5,seed*1e-10)
  nv=np.r_[seed,A.nav.to_numpy(float)];mdd=float((1-nv/np.maximum.accumulate(nv)).max());years=(D[-1]-D[a]).days/365.2425;cagr=float((equity/seed)**(1/years)-1)
  result=dict(period=label,seed=seed,scenario=scenario,mode=mode,fixed=fixed,final=float(equity),total_return=float(equity/seed-1),cagr=cagr,mdd=mdd,calmar=cagr/mdd if mdd else None,mean_exposure=float(A.exposure.mean()),closed=len(T),open=int(pos is not None),planned=planned,blocked=blocked,unaffordable=unaffordable,slot_blocked=slot_blocked,fees=float(fees),adv_part_p90=float(np.quantile(participation,.9)) if participation else None)
  return result,A,T
 def save(result,A,T,name):
  A.to_csv(OUT/(name+'_nav.csv.gz'),index=False,compression='gzip')
  T.to_csv(OUT/(name+'_trades.csv.gz'),index=False,compression='gzip')
  all_results.append(result)
 def matched_fixed(scenario,seed,target):
  # Hindsight calibration is a descriptive control, not a tradable policy.
  # Discrete lots and different paths mean exposure need not be monotonic.
  # Choose only by absolute exposure error, never by return.
  lo,hi=0.,1.;trials=[]
  for w in np.linspace(0,1,11):
   v,A,T=run(scenario,'FIXED',seed,float(w))
   trials.append((abs(v['mean_exposure']-target),float(w),v,A,T))
  best=min(trials,key=lambda t:(t[0],t[1]))
  lo=max(0.,best[1]-.1);hi=min(1.,best[1]+.1)
  for _ in range(2):
   for w in np.linspace(lo,hi,9):
    v,A,T=run(scenario,'FIXED',seed,float(w))
    trials.append((abs(v['mean_exposure']-target),float(w),v,A,T))
   best=min(trials,key=lambda t:(t[0],t[1]))
   span=(hi-lo)/8;lo=max(0.,best[1]-span);hi=min(1.,best[1]+span)
  return best[2:]
 def event_study(scenario):
  global cost_floor,EPS
  EPS=1e-12;bps,delay,strict=SCENARIOS[scenario];cost_floor=bps/10000
  rows=[]
  for k,ft in features.items():
   n=ft['n'];e=k+1;cap=math.floor(c[k,n]*110+.50000001)/100
   row={**ft,'period':label,'scenario':scenario,'status':'END','net_return':np.nan,'holding_sessions':np.nan}
   if e<N:
    row['status']='BLOCKED'
    if known[e,n] and s[e,n]==0 and (o[e,n]<=up[e,n]-.02+1e-8 if strict else o[e,n]<up[e,n]-1e-8) and o[e,n]<=cap+1e-8:
     P=newpos(n,100,e);row['status']='UNMATURED'
     for k1 in range(e,N):
      fill=step(P,k1,'STOP4',delay,strict)
      if fill is not None:
       rr=(fill['net']+fill['exit_fee'])/P['cost']*(1-bps/10000)/(1+bps/10000)-1
       row.update(status='CLOSED',net_return=rr,holding_sessions=fill['holding_sessions'],exit_date=fill['exit_date'],entry_date=fill['entry_date'])
       break
   rows.append(row)
  E=pd.DataFrame(rows);feature_rows.extend(E.to_dict('records'))
  assert len(E)==len(features)
  return E
 def regress(E,scenario):
  # Only NEAR10Y canonical signal sequence, avoid counting nested periods as independent.
  # Two disjoint decompositions: ADV holding turnover constant vs ADV holding size proxy constant.
  # FLOAT proxy = ADV / turnover, hence all three cannot enter the same regression.
  if label!='NEAR10Y':return
  H=E[E.status=='CLOSED'].copy()
  H['year']=H.date.str[:4].astype(int)
  H['era']=np.where(H.year<=2020,'2017-20',np.where(H.year<=2024,'2021-24','2025-26'))
  for fac in FACTORS:
   H['L_'+fac]=np.log(H[fac].where(H[fac]>0))
  H['loggap']=np.log(H.gap.where(H.gap<99999))
  for era in ('ALL','2017-20','2021-24','2025-26'):
   K=H if era=='ALL' else H[H.era==era]
   # Causal rank groups use earlier signals, not sample-wide cutoffs.
   for fac in FACTORS:
    valid=K[np.isfinite(K[fac])&(K[fac]>0)]
    low=valid[valid[fac+'_rank']<1/3];high=valid[valid[fac+'_rank']>=2/3]
    if len(low) and len(high):
     group_rows.append(dict(scenario=scenario,era=era,factor=fac,n_low=len(low),n_high=len(high),low=float(low.net_return.mean()),high=float(high.net_return.mean()),spread=float(high.net_return.mean()-low.net_return.mean())))
   # Regression only when sample large enough. Date-block bootstrap descriptive intervals.
   for spec,cols in [('ADV_RAW',['L_ADV']),('ADV_GIVEN_TURN',['L_ADV','L_TURN','L_RELADV','L_ATR','L_PRICE','market20','breadth20','loggap']),('ADV_GIVEN_FLOAT',['L_ADV','L_FLOAT','L_RELADV','L_ATR','L_PRICE','market20','breadth20','loggap']),('DECOMPOSE',['L_FLOAT','L_TURN','L_RELADV','L_ATR','L_PRICE','market20','breadth20','loggap'])]:
    Q=K[['k','net_return']+cols].replace([np.inf,-np.inf],np.nan).dropna().sort_values('k')
    if len(Q)<max(30,5*(len(cols)+1)):continue
    X=Q[cols].to_numpy(float);Y=Q.net_return.to_numpy(float);sd=X.std(axis=0)
    if np.any(sd<=1e-12):continue
    X=np.column_stack((np.ones(len(X)),(X-X.mean(axis=0))/sd))
    if np.linalg.matrix_rank(X)<X.shape[1]:continue
    beta=np.linalg.lstsq(X,Y,rcond=None)[0]
    # Circular blocks of 10 consecutive signals, retaining clustering of outcomes.
    rng=np.random.default_rng(520924);n=len(Y);b=10;boot=[]
    for _ in range(PERMUTATIONS):
     ix=((rng.integers(0,n,size=math.ceil(n/b))[:,None]+np.arange(b))%n).ravel()[:n]
     if np.linalg.matrix_rank(X[ix])==X.shape[1]:boot.append(np.linalg.lstsq(X[ix],Y[ix],rcond=None)[0])
    boot=np.asarray(boot)
    for v0 in ('L_ADV','L_FLOAT','L_TURN'):
     if v0 not in cols:continue
     ix=cols.index(v0)+1;lo,hi=np.quantile(boot[:,ix],[.025,.975])
     reg_rows.append(dict(scenario=scenario,era=era,spec=spec,factor=v0,n=n,coefficient=float(beta[ix]),lo=float(lo),hi=float(hi),condition_number=float(np.linalg.cond(X)),bootstrap=len(boot)))
 for scenario in SCENARIOS:
  E=event_study(scenario);regress(E,scenario)
  counts=E.status.value_counts().to_dict()
  print('CAP6_EVENTS '+json.dumps(dict(period=label,scenario=scenario,counts=counts)),flush=True)
  for seed in SEEDS:
   for mode in MODES:
    result,A,T=run(scenario,mode,seed)
    name=f'{label}_{seed}_{scenario}_{mode}'
    if mode in CONTROLS:
     q=reference[(reference.period==label)&(reference.seed==seed)&(reference.scenario==scenario)&(reference['mode']==mode)]
     assert len(q)==1,(name,len(q))
     parent=pd.read_csv(findone('cap5_ref',name+'_nav.csv.gz'))
     assert list(pd.to_datetime(parent.date))==list(A.date)
     err=float(np.max(abs(parent.nav.to_numpy()-A.nav.to_numpy())))
     assert err<max(1e-5,seed*1e-10) and int(q.iloc[0].closed)==len(T),(name,err)
     result['parent_nav_error']=err
    save(result,A,T,name)
    if mode.startswith('R'):
     v,B,U=matched_fixed(scenario,seed,result['mean_exposure'])
     v.update(mode='MATCH_'+mode,match_target=mode,exposure_error=v['mean_exposure']-result['mean_exposure'])
     save(v,B,U,name+'_matched_fixed')
     pair_rows.append(dict(period=label,seed=seed,scenario=scenario,mode=mode,return_dynamic=result['total_return'],mdd=result['mdd'],exposure=result['mean_exposure'],closed=result['closed'],fixed_fraction=v['fixed'],return_fixed=v['total_return'],fixed_mdd=v['mdd'],fixed_closed=v['closed'],exposure_error=v['exposure_error']))
     print('CAP6_PAIR '+json.dumps(pair_rows[-1],allow_nan=False),flush=True)
    elif mode in ('FIX25','FIX50'):
     print('CAP6_FIXED '+json.dumps(result,allow_nan=False),flush=True)
 return
print('CAP6_PROTOCOL '+json.dumps({'scope':'ADV economic mechanism and small-capital translation; no sealed data; no live changes','factors':FACTORS,'float_proxy':'ADV / average turnover fraction; not verified total/free-float cap, exact log decomposition','market':'full data normal non-ST daily median raw close/preclose return and advancing breadth, trailing20; not an index','independent_events':'all frozen consensus signals, including ignored by account; separate single trade STOP4/TIME5, proportional costs; blocked and immature excluded and counted','regression':'canonical NEAR10Y sequence, three non-overlapping eras; log predictors standardized; two alternative conditioning specs and decomposition, 2000 circular 10-signal bootstrap, descriptive not holdout','rank':'60 preceding consensus signals, min20 finite, first fallback median; ties half; no labels; 12.5-37.5% and 25-75% ADV only plus inverse ADV control; same fixed exposure matching as CAP05','seeds':SEEDS,'scenarios':SCENARIOS,'limits':'historical nested periods, ADV may proxy size or turnover; daily execution proxy, no impact, no governance pause, no parameter tuning'}),flush=True)
for label,y,start in [('RECENT',2025,'2025-01-01'),('FIVEY',2021,'2021-09-24'),('NEAR10Y',2017,'2017-01-01')]:
 study(label,y,start)
 gc.collect()
pd.DataFrame(all_results).to_csv(OUT/'accounts.csv',index=False)
pd.DataFrame(pair_rows).to_csv(OUT/'matched_controls.csv',index=False)
pd.DataFrame(feature_rows).to_csv(OUT/'events.csv.gz',index=False,compression='gzip')
pd.DataFrame(reg_rows).to_csv(OUT/'regressions.csv',index=False)
pd.DataFrame(group_rows).to_csv(OUT/'rank_groups.csv',index=False)
for q in reg_rows:print('CAP6_REG '+json.dumps(q,allow_nan=False),flush=True)
for q in group_rows:print('CAP6_GROUP '+json.dumps(q,allow_nan=False),flush=True)
assert len(all_results)==450 and len(pair_rows)==162 and sum('parent_nav_error' in q for q in all_results)==90
assert len(feature_rows)==2*(85+209+354)
print('CAP6_COMPLETE '+json.dumps({'accounts':len(all_results),'matched_controls':len(pair_rows),'parent_parity':90,'max_parent_error':max(q.get('parent_nav_error',0) for q in all_results),'event_rows':len(feature_rows),'regressions':len(reg_rows),'rank_groups':len(group_rows),'no_sealed_data':True}),flush=True)
