import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc
OUT=Path('consensus_capacity07');OUT.mkdir(exist_ok=True)
def findone(root,name):
 p=list(Path(root).rglob(name));assert len(p)==1,(root,name,p);return p[0]
def read(n,t):
 return pd.read_csv(findone(f'fs{n}',t+'.csv')).query("period=='FULL'")
MA=findone('MA','dev.parquet')
assert hashlib.file_digest(open(MA,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
all_results=[];year_rows=[];signal_rows=[];event_rows=[];pair_rows=[]
reference=pd.read_csv(findone('cap6_ref','accounts.csv'))
frozen=pd.read_csv(findone('exec_ref','signals.csv'),dtype={'F_top':str,'S_top':str})
CONTROLS=('FIX25','FIX50','R25_ADV','R25_INVADV','R50_ADV','R50_INVADV')
FACTORS=('ADV','RELADV','FLOAT','TURN','ATR','PRICE')
MODES=CONTROLS+('GAP25','GAP50','R25_ADV_GAP','R50_ADV_GAP')
SEEDS=(20000,100000,1000000)
PERMUTATIONS=2000
decomp_rows=[];tail_rows=[];era_rows=[]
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
    risk,fac=mode.split('_',1);p0=weights[k]['ADV' if fac in ('INVADV','ADV_GAP') else fac]
    if fac=='INVADV':p0=1-p0
    w=(.125+.25*p0) if risk=='R25' else (.25+.5*p0)
    if fac=='ADV_GAP':w*=1. if gap>=5 else .5 if gap>=3 else .25
   elif mode in ('GAP25','GAP50'):
    w=(.25 if mode=='GAP25' else .5)*(1. if gap>=5 else .5 if gap>=3 else .25)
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
 def decompose(mode,scenario,seed,T,U):
  # Completed common fills only; compare exact realized account log increments
  # and a fee-normalized allocation-only counterfactual with same gross returns.
  key=['code','entry_date','exit_date','phase','reason']
  Q=T.merge(U[key+['gross_ratio','entry_weight','pnl','pre_equity']],on=key,suffixes=('_dyn','_fix'),validate='one_to_one').sort_values('entry_date').reset_index(drop=True)
  assert len(Q)>0 and np.max(abs(Q.gross_ratio_dyn-Q.gross_ratio_fix))<1e-9
  bps=SCENARIOS[scenario][0]/10000
  r=Q.gross_ratio_dyn.to_numpy(float)*(1-bps)/(1+bps)-1
  wd=Q.entry_weight_dyn.to_numpy(float);wf=Q.entry_weight_fix.to_numpy(float)
  ld=np.log1p(wd*r);lf=np.log1p(wf*r);delta=ld-lf
  actual_d=np.log1p(Q.pnl_dyn/Q.pre_equity_dyn).to_numpy();actual_f=np.log1p(Q.pnl_fix/Q.pre_equity_fix).to_numpy()
  actual_delta=actual_d-actual_f
  win=r>0;loss=r<0
  # On log wealth scale, winner and loser allocation effects add exactly.
  win_d=float(delta[win].sum());loss_d=float(delta[loss].sum())
  result=dict(period=label,seed=seed,scenario=scenario,mode=mode,matched=len(Q),dynamic_closed=len(T),fixed_closed=len(U),coverage=len(Q)/len(T),fixed_coverage=len(Q)/len(U),win_count=int(win.sum()),loss_count=int(loss.sum()),win_mean_weight_dyn=float(wd[win].mean()) if win.any() else None,win_mean_weight_fix=float(wf[win].mean()) if win.any() else None,loss_mean_weight_dyn=float(wd[loss].mean()) if loss.any() else None,loss_mean_weight_fix=float(wf[loss].mean()) if loss.any() else None,win_log_increment=win_d,loss_log_increment=loss_d,log_increment=float(delta.sum()),actual_common_log_increment=float(actual_delta.sum()),normalized_common_return_dyn=float(np.expm1(ld.sum())),normalized_common_return_fix=float(np.expm1(lf.sum())),unmatched_dynamic_log=float(np.log1p(T.pnl/T.pre_equity).sum()-actual_d.sum()),unmatched_fixed_log=float(np.log1p(U.pnl/U.pre_equity).sum()-actual_f.sum()))
  assert abs(result['log_increment']-win_d-loss_d)<1e-10
  decomp_rows.append(result);print('CAP7_DECOMP '+json.dumps(result,allow_nan=False),flush=True)
  # Remove identical historical completed trades from both normalized paths.
  # Largest winning account contributions and largest positive incremental contributions separately.
  for rule,score in [('WINNER',ld),('INCREMENT',delta)]:
   idx=np.argsort(-score,kind='stable')
   idx=idx[score[idx]>0]
   for k0 in (0,1,3,5):
    keep=np.ones(len(Q),bool);keep[idx[:k0]]=False
    row=dict(period=label,seed=seed,scenario=scenario,mode=mode,rule=rule,removed=int(min(k0,len(idx))),requested=k0,remaining=int(keep.sum()),dynamic_return=float(np.expm1(ld[keep].sum())),fixed_return=float(np.expm1(lf[keep].sum())),log_increment=float(delta[keep].sum()))
    tail_rows.append(row)
    if k0 in (3,5):print('CAP7_TAIL '+json.dumps(row,allow_nan=False),flush=True)
  # Realized account-trade contributions on each original frozen path.
  # Terminal mark and all unmatched trades remain explicitly separate, not rerun.
  l=np.log1p(T.pnl/T.pre_equity).to_numpy();ix=np.argsort(-l,kind='stable');ix=ix[l[ix]>0]
  for k0 in (0,1,3,5):
   keep=np.ones(len(T),bool);keep[ix[:k0]]=False
   tail_rows.append(dict(period=label,seed=seed,scenario=scenario,mode=mode,rule='DYNAMIC_ALL_CLOSED',requested=k0,removed=int(min(k0,len(ix))),remaining=int(keep.sum()),dynamic_return=float(np.expm1(l[keep].sum())),fixed_return=None,log_increment=None))
  if label=='NEAR10Y':
   year=Q.entry_date.str[:4].astype(int).to_numpy()
   for era,mask in [('2017-20',year<=2020),('2021-24',(year>=2021)&(year<=2024)),('2025-26',year>=2025)]:
    if mask.any():
     er=dict(seed=seed,scenario=scenario,mode=mode,era=era,matched=int(mask.sum()),win_log_increment=float(delta[mask&win].sum()),loss_log_increment=float(delta[mask&loss].sum()),log_increment=float(delta[mask].sum()),dynamic_return=float(np.expm1(ld[mask].sum())),fixed_return=float(np.expm1(lf[mask].sum())))
     era_rows.append(er);print('CAP7_ERA '+json.dumps(er,allow_nan=False),flush=True)
  Q.to_csv(OUT/f'{label}_{seed}_{scenario}_{mode}_common.csv.gz',index=False,compression='gzip')
 for scenario in SCENARIOS:
  for seed in SEEDS:
   for mode in MODES:
    result,A,T=run(scenario,mode,seed);name=f'{label}_{seed}_{scenario}_{mode}'
    if mode in CONTROLS:
     q=reference[(reference.period==label)&(reference.seed==seed)&(reference.scenario==scenario)&(reference['mode']==mode)]
     assert len(q)==1,(name,len(q))
     parent=pd.read_csv(findone('cap6_ref',name+'_nav.csv.gz'))
     assert list(pd.to_datetime(parent.date))==list(A.date)
     err=float(np.max(abs(parent.nav.to_numpy()-A.nav.to_numpy())))
     assert err<max(1e-5,seed*1e-10) and int(q.iloc[0].closed)==len(T),(name,err)
     result['parent_nav_error']=err
    save(result,A,T,name)
    print('CAP7_ACCOUNT '+json.dumps(result,allow_nan=False),flush=True)
    if mode.startswith('FIX'):continue
    v,B,U=matched_fixed(scenario,seed,result['mean_exposure'])
    v.update(mode='MATCH_'+mode,match_target=mode,exposure_error=v['mean_exposure']-result['mean_exposure'])
    save(v,B,U,name+'_matched_fixed')
    row=dict(period=label,seed=seed,scenario=scenario,mode=mode,return_dynamic=result['total_return'],mdd=result['mdd'],exposure=result['mean_exposure'],closed=result['closed'],fixed_fraction=v['fixed'],return_fixed=v['total_return'],fixed_mdd=v['mdd'],fixed_closed=v['closed'],exposure_error=v['exposure_error'])
    pair_rows.append(row);print('CAP7_PAIR '+json.dumps(row,allow_nan=False),flush=True)
    decompose(mode,scenario,seed,T,U)
 return
print('CAP7_PROTOCOL '+json.dumps(dict(scope='development-only sizing mechanism audit; no sealed data or live changes',modes=MODES,seeds=SEEDS,scenarios=SCENARIOS,gap='unchanged gap multiplier: >=5 sessions 1, 3-4 .5, 1-2 .25; first observed 1; applied to 25/50% fixed and R25/R50 ADV rank targets; no parameter search',decomposition='exact common trade keys; proportional fee normalized log(1+w*r); winner/loser contributions sum; actual fee-inclusive common and unmatched log reported separately; terminal marks excluded',tail='remove top1/3/5 dynamic log winners and separately top incremental winners on common frozen paths; same dates excluded from both, not tradable backtest; all dynamic completed trades also audited',matching='retrospective fixed exposure calibration only, no return optimization; chronological eras nonindependent of development history',limitations='integer lots, minimum fees and path changes matter; no actual auction depth or governance pause')),flush=True)
for label,y,start in [('RECENT',2025,'2025-01-01'),('FIVEY',2021,'2021-09-24'),('NEAR10Y',2017,'2017-01-01')]:
 study(label,y,start)
 gc.collect()
pd.DataFrame(all_results).to_csv(OUT/'accounts.csv',index=False)
pd.DataFrame(pair_rows).to_csv(OUT/'matched_controls.csv',index=False)
pd.DataFrame(decomp_rows).to_csv(OUT/'decomposition.csv',index=False)
pd.DataFrame(tail_rows).to_csv(OUT/'tail_audit.csv',index=False)
pd.DataFrame(era_rows).to_csv(OUT/'era_audit.csv',index=False)
assert len(all_results)==324 and len(pair_rows)==144 and len(decomp_rows)==144 and len(tail_rows)==1728 and sum('parent_nav_error' in q for q in all_results)==108
print('CAP7_COMPLETE '+json.dumps(dict(accounts=len(all_results),matched_controls=len(pair_rows),decomposition=len(decomp_rows),tail_tests=len(tail_rows),era_tests=len(era_rows),parent_parity=108,max_parent_error=max(q.get('parent_nav_error',0) for q in all_results),no_sealed_data=True)),flush=True)
