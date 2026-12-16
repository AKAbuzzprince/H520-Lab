import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc
OUT=Path('consensus_exit_adv02');OUT.mkdir(exist_ok=True)
def findone(root,name):
 p=list(Path(root).rglob(name));assert len(p)==1,(root,name,p);return p[0]
def read(n,t):
 return pd.read_csv(findone(f'fs{n}',t+'.csv')).query("period=='FULL'")
MA=findone('MA','dev.parquet')
assert hashlib.file_digest(open(MA,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
all_results=[];year_rows=[];signal_rows=[];event_rows=[];pair_rows=[]
reference=pd.read_csv(findone('cap7_ref','accounts.csv'))
frozen=pd.read_csv(findone('exec_ref','signals.csv'),dtype={'F_top':str,'S_top':str})
MODES=('FIX25','R25_ADV','R25_ADV_GAP')
FACTORS=('ADV','RELADV','FLOAT','TURN','ATR','PRICE')
POLICIES=('E00','T2','T3','T4','G20','G60','M20','G20_LEAD')
SCENARIOS={'BASE50':(50,False,False),'COMBINED75':(75,True,True)}
EPS=1e-12
paired=[];tails=[];annual=[];opportunity=[]
gap_rows=[]
def roundcap(x):
 return min(20,max(2,int(math.floor(x+.5))))
def gap_caps(gaps):
 # Only completed signal-to-signal intervals through this decision close.
 # No first-signal sentinel, no filled-trade filtering, no future gap.
 g=np.asarray(gaps,float)
 assert np.isfinite(g).all() and (g>=1).all()
 if len(g)<10:return dict(G20=5,G60=5,M20=5,G20_LEAD=5)
 return dict(G20=roundcap(np.mean(g[-20:])),G60=roundcap(np.mean(g[-60:])),M20=roundcap(np.median(g[-20:])),G20_LEAD=roundcap(np.mean(g[-20:])-1))
def timecap(policy,fc):
 if policy=='E00':return 5
 if policy in ('T2','T3','T4'):return int(policy[1:])
 return fc[policy]
def decision(policy,day,gross,peak,ma5,ma10,scale):
 return 'STOP' if gross<=-.04+EPS else None
assert gap_caps([1]*9)==dict(G20=5,G60=5,M20=5,G20_LEAD=5)
assert gap_caps([6]*10)==dict(G20=6,G60=6,M20=6,G20_LEAD=5)
assert gap_caps([1]*10)==dict(G20=2,G60=2,M20=2,G20_LEAD=2)
assert gap_caps([100]*10)==dict(G20=20,G60=20,M20=20,G20_LEAD=20)
assert gap_caps([2]*40+[8]*20)==dict(G20=8,G60=4,M20=8,G20_LEAD=7)
assert decision('T2',1,-.04,0,False,False,.03)=='STOP'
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
 ma=roll(x,5);ma10=roll(x,10);atr=roll(np.maximum((h-l)*f,np.maximum(abs(h*f-prev),abs(l*f-prev))),14)/x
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
 features={};weights={};history={f:[] for f in FACTORS};last=None;gaps=[]
 for k in range(a,N):
  F,S=ranks[k]
  if not F or not S or F[0]!=S[0]:continue
  n=F[0];gap=k-last if last is not None else 99999
  if last is not None:gaps.append(gap)
  last=k
  vals=dict(ADV=adv[k,n],RELADV=relative[k,n],FLOAT=floatproxy[k,n],TURN=turn20[k,n],ATR=atr[k,n],PRICE=c[k,n])
  ft=dict(date=str(pd.Timestamp(D[k]).date()),code=C[n],k=k,n=n,gap=gap,market20=market20[k],breadth20=breadth20[k],**vals)
  ranks0={}
  for fac_name,v0 in vals.items():
   past=np.array(history[fac_name][-60:],float);past=past[np.isfinite(past)]
   ranks0[fac_name]=float((np.sum(past<v0)+.5*np.sum(past==v0))/len(past)) if len(past)>=20 and np.isfinite(v0) else .5
   history[fac_name].append(float(v0))
  assert all(0<=p0<=1 for p0 in ranks0.values())
  ft.update({f+'_rank':v0 for f,v0 in ranks0.items()});ft.update(gap_caps(gaps));features[k]=ft;weights[k]=ranks0
  gap_rows.append(dict(period=label,date=ft['date'],code=C[n],gap=gap if len(gaps) else None,history_n=len(gaps),mean20=float(np.mean(gaps[-20:])) if gaps else None,mean60=float(np.mean(gaps[-60:])) if gaps else None,median20=float(np.median(gaps[-20:])) if gaps else None,**gap_caps(gaps)))
 del h,l,v,t,u,prev,turn20,relative,floatproxy
 print('CAP_INPUT '+json.dumps({'period':label,'sessions':int(N-a),'signals':len(ss),'codes':len(C)}),flush=True)
 print('GAP_SUMMARY '+json.dumps(dict(period=label,n=len(gaps),mean=float(np.mean(gaps)),median=float(np.median(gaps)),q25=float(np.quantile(gaps,.25)),q75=float(np.quantile(gaps,.75)),le4=float(np.mean(np.array(gaps)<=4)),max=int(max(gaps)))),flush=True)
 up=np.floor(p*110+.50000001)/100;dn=np.floor(p*np.where((s==1)&(D.values[:,None]<np.datetime64('2026-07-06')),95,90)+.50000001)/100
 known=(z==1)&(o>0)&(p>0)&(f>0)&np.isin(s,[0,1])

 # State includes entry quantity, actual paid amount, last valid mark, peak close net/gross and pending reason.
 # Preserve parent's adjusted-value proxy and time-cap blocked-open fallback exactly.
 def newpos(n,qty,e,policy):
  px=o[e,n]*f[e,n];cost=qty*o[e,n];paid=cost+fee(cost)
  return dict(n=n,qty=qty,e=e,px=px,cost=cost,paid=paid,mark=cost,pending=None,peak_net=-np.inf,peak_gross=-np.inf,signal_atr=atr[e-1,n],atr_scale=atr[e-1,n]*x[e-1,n]/px,cap=timecap(policy,features[e-1]))
 def step(P,k,policy,delay,strict):
  n,qty,e,px,paid,cost=(P[z0] for z0 in ('n','qty','e','px','paid','cost'))
  cap=P['cap'];day=k-e+1;sell=None;reason=None;phase=None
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
   return dict(code=C[n],entry=e,exit=k,entry_date=str(D[e].date()),exit_date=str(D[k].date()),qty=qty,paid=paid,net=net,pnl=net-paid,net_return=rr,exit_fee=exit_fee,reason=reason,phase=phase,holding_sessions=day,planned_cap=cap,peak_close_net=float(P['peak_net']) if np.isfinite(P['peak_net']) else None,peak_close_gross=float(P['peak_gross']) if np.isfinite(P['peak_gross']) else None)
  if not P['pending']:
   if day>=cap:P['pending']='TIME_DELAY' if delay else 'TIME_BLOCKED'
   elif s[k,n]==1:P['pending']='ST'
   elif ok[k,n] and np.isfinite(x[k,n]):
    nr=(P['mark']-fee(P['mark'],1))/paid-1;gr=x[k,n]/px-1
    P['pending']=decision(policy,day,gr,P['peak_gross'],bool(np.isfinite(ma[k,n]) and x[k,n]<ma[k,n]),bool(np.isfinite(ma10[k,n]) and x[k,n]<ma10[k,n]),P['atr_scale'])

  return None
 def run(scenario,mode,seed,policy):
  global EPS,cost_floor
  EPS=1e-12
  bps,delay,strict=SCENARIOS[scenario];cost_floor=bps/10000
  cash=float(seed);pos=None;order=None;rows=[];fills=[];last_signal=None;entries=[];dispositions=[]
  planned=blocked=unaffordable=slot_blocked=signal_count=buys=0;fees=0.;participation=[]
  liq={'ADV01':.001,'ADV05':.005,'ADV10':.01}.get(mode.replace('GAP_',''))
  for k in range(a,N):
   if order is not None:
    n,qty,cap,eq,g,adv0,budget=order;order=None
    if known[k,n] and s[k,n]==0 and (o[k,n]<=up[k,n]-.02+1e-8 if strict else o[k,n]<up[k,n]-1e-8) and o[k,n]<=cap+1e-8:
     assert pos is None
     pos=newpos(n,qty,k,policy);entries.append((n,qty,k));assert pos['paid']<=cash+1e-7
     pos.update(pre_equity=eq,signal_gap=g,signal_adv=adv0,decision_budget=budget)
     cash-=pos['paid'];fees+=fee(pos['cost']);buys+=1;participation.append(pos['cost']/adv0)
    else:blocked+=1
   if pos is not None:
    fill=step(pos,k,policy,delay,strict)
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
   if pos is not None:slot_blocked+=1;dispositions.append((k,'OCCUPIED'));continue
   n=F[0];cap=math.floor(c[k,n]*110+.50000001)/100
   w=.25 if mode=='FIX25' else .125+.25*weights[k]['ADV']
   if mode=='R25_ADV_GAP':w*=1. if gap>=5 else .5 if gap>=3 else .25
   budget=cash*w
   adv0=adv[k,n]
   if liq is not None:budget=min(budget,liq*adv0) if np.isfinite(adv0) else 0.
   qty=int(budget/(100*cap))*100 if np.isfinite(cap) and cap>0 else 0
   while qty and qty*cap+fee(qty*cap)>budget:qty-=100
   if qty:order=(n,qty,cap,equity,gap,adv0,budget);planned+=1;dispositions.append((k,'PLANNED'))
   else:unaffordable+=1;dispositions.append((k,'UNAFFORDABLE'))
  A=pd.DataFrame(rows,columns=['date','nav','cash','exposure'])
  T=pd.DataFrame(fills,columns=['code','entry','exit','entry_date','exit_date','qty','paid','net','pnl','net_return','exit_fee','reason','phase','holding_sessions','planned_cap','peak_close_net','peak_close_gross','pre_equity','signal_gap','signal_adv','decision_budget','entry_cost','entry_weight','gross_ratio'])
  assert planned==buys+blocked and buys==len(T)+int(pos is not None)
  assert abs(equity-seed-T.pnl.sum()-(pos['mark']-pos['paid'] if pos else 0))<max(1e-5,seed*1e-10)
  nv=np.r_[seed,A.nav.to_numpy(float)];mdd=float((1-nv/np.maximum.accumulate(nv)).max());years=(D[-1]-D[a]).days/365.2425;cagr=float((equity/seed)**(1/years)-1)
  result=dict(period=label,seed=seed,scenario=scenario,mode=mode,policy=policy,final=float(equity),total_return=float(equity/seed-1),cagr=cagr,mdd=mdd,calmar=cagr/mdd if mdd else None,mean_exposure=float(A.exposure.mean()),closed=len(T),open=int(pos is not None),planned=planned,blocked=blocked,unaffordable=unaffordable,slot_blocked=slot_blocked,fees=float(fees),adv_part_p90=float(np.quantile(participation,.9)) if participation else None)
  ret=T.net_return
  giveback=(T.peak_close_net-ret).clip(lower=0).dropna()
  result.update(mean_holding=float(T.holding_sessions.mean()) if len(T) else None,mean_planned_cap=float(T.planned_cap.mean()) if len(T) else None,win=float((ret>0).mean()) if len(T) else None,mean_trade=float(ret.mean()) if len(T) else None,profit_to_loss=int(((T.peak_close_net>0)&(ret<0)).sum()),giveback_pp=float(giveback.mean()*100) if len(giveback) else None,capital_efficiency=float(np.log(equity/seed)/A.exposure.sum()) if A.exposure.sum()>0 else None)
  return result,A,T,entries,dict(dispositions)
 def isolated(entries,policy,scenario):
  global cost_floor
  bps,delay,strict=SCENARIOS[scenario];cost_floor=bps/10000
  out=[]
  for n,qty,e in entries:
   P=newpos(n,qty,e,policy);fill=None
   for k in range(e,N):
    fill=step(P,k,policy,delay,strict)
    if fill is not None:break
   if fill is None:fill=dict(code=C[n],entry=e,entry_date=str(D[e].date()),exit_date=None,net_return=np.nan,holding_sessions=N-e,planned_cap=P['cap'],peak_close_net=float(P['peak_net']) if np.isfinite(P['peak_net']) else None)
   out.append(fill)
  return pd.DataFrame(out)
 for scenario in SCENARIOS:
  for mode in MODES:
   base=None
   for policy in POLICIES:
    v,A,T,entries,disp=run(scenario,mode,20000,policy)
    name=f'{label}_20000_{scenario}_{mode}_{policy}'
    if policy=='E00':
     parent=pd.read_csv(findone('cap7_ref',f'{label}_20000_{scenario}_{mode}_nav.csv.gz'))
     assert list(pd.to_datetime(parent.date))==list(A.date)
     err=float(np.max(abs(parent.nav.to_numpy()-A.nav.to_numpy())))
     q=reference[(reference.period==label)&(reference.seed==20000)&(reference.scenario==scenario)&(reference['mode']==mode)]
     assert len(q)==1 and err<1e-5 and int(q.iloc[0].closed)==len(T),(name,err)
     v['parent_nav_error']=err
     baseline=isolated(entries,policy,scenario)
     assert np.allclose(baseline.net_return.dropna(),T.net_return,atol=1e-12)
     base=(v,A,T,entries,disp,baseline)
    bv,BA,BT,be,bd,B=base
    if policy!='E00':
     U=isolated(be,policy,scenario);assert list(B.entry)==list(U.entry) and list(B.code)==list(U.code)
     both=B.net_return.notna()&U.net_return.notna();delta=(U.loc[both,'net_return']-B.loc[both,'net_return']).to_numpy(float)
     idx=B.loc[both,'entry'].to_numpy(int)-a
     num=np.zeros(N-a);den=np.zeros(N-a);np.add.at(num,idx,delta);np.add.at(den,idx,1)
     rng=np.random.default_rng(5201616);L=60;starts=rng.integers(0,N-a,size=(2000,math.ceil((N-a)/L)))
     ids=((starts[:,:,None]+np.arange(L))%(N-a)).reshape(2000,-1)[:,:N-a];dd=den[ids].sum(1);nn=num[ids].sum(1);z0=nn[dd>0]/dd[dd>0]
     pair=dict(period=label,scenario=scenario,mode=mode,policy=policy,n=len(delta),baseline_entries=len(B),base_only=int((B.net_return.notna()&~U.net_return.notna()).sum()),alt_only=int((~B.net_return.notna()&U.net_return.notna()).sum()),mean_delta=float(delta.mean()) if len(delta) else None,ci95=[float(t) for t in np.quantile(z0,[.025,.975])] if len(z0) else None)
     paired.append(pair);print('EXIT_PAIR '+json.dumps(pair,allow_nan=False),flush=True)
     U.to_csv(OUT/(name+'_paired.csv.gz'),index=False,compression='gzip')
     alt_entries={(n,e) for n,qty,e in entries};base_entries={(n,e) for n,qty,e in be}
     opportunity.append(dict(period=label,scenario=scenario,mode=mode,policy=policy,base_only_fills=len(base_entries-alt_entries),alt_only_fills=len(alt_entries-base_entries),extra_occupied=sum(d=='OCCUPIED' and bd.get(k)!='OCCUPIED' for k,d in disp.items()),less_occupied=sum(d=='OCCUPIED' and disp.get(k)!='OCCUPIED' for k,d in bd.items())))
    log=np.log1p(T.pnl/T.pre_equity).to_numpy(float);order=np.argsort(-log,kind='stable');order=order[log[order]>0]
    for top in (1,3,5):
     keep=np.ones(len(log),bool);keep[order[:top]]=False
     tails.append(dict(period=label,scenario=scenario,mode=mode,policy=policy,removed=top,closed_log_return=float(np.expm1(log[keep].sum()))))
    for yr,g in A.groupby(A.date.dt.year):
     pre=A[A.date<g.date.iloc[0]];prev_nav=float(pre.nav.iloc[-1]) if len(pre) else 20000.
     annual.append(dict(period=label,scenario=scenario,mode=mode,policy=policy,year=int(yr),return_pct=float(g.nav.iloc[-1]/prev_nav-1)))
    A.to_csv(OUT/(name+'_nav.csv.gz'),index=False,compression='gzip');T.to_csv(OUT/(name+'_trades.csv.gz'),index=False,compression='gzip')
    all_results.append(v);print('EXIT_ACCOUNT '+json.dumps(v,allow_nan=False),flush=True)
 return
print('EXIT_ADV02_PROTOCOL '+json.dumps(dict(policies=POLICIES,scope='development only; exact CAP07 parent; no sealed data; no optimization',fixed='E00=5; T2/T3/T4 fixed holding cap; day of entry counts as 1; T+1 minimum 2',gap='all strict consensus signals; intervals measured in exchange sessions; current completed interval included; expanding warmup minimum 10 intervals else 5; mean trailing20/60 and median20; G20_LEAD mean20 minus 1; round half up and clamp 2..20; cap frozen at signal close',stop='-4% close trigger through day before scheduled cap; next eligible open; scheduled exit priority unchanged',limits='COMBINED75 same delayed scheduled exit and strict quote limits; blocked exits can exceed cap; adjusted value proxy; no auction depth or prospective governance pause')),flush=True)
for label,y,start in [('RECENT',2025,'2025-01-01'),('FIVEY',2021,'2021-09-24'),('NEAR10Y',2017,'2017-01-01')]:
 study(label,y,start);gc.collect()
for name,rows in [('accounts',all_results),('paired',paired),('tail',tails),('annual',annual),('opportunity',opportunity),('signal_gaps',gap_rows)]:pd.DataFrame(rows).to_csv(OUT/(name+'.csv'),index=False)
assert len(all_results)==144 and len(paired)==126 and len(tails)==432 and len(opportunity)==126 and len(gap_rows)==648 and sum('parent_nav_error' in r for r in all_results)==18
print('EXIT_ADV02_COMPLETE '+json.dumps(dict(accounts=len(all_results),paired=len(paired),tail=len(tails),opportunity=len(opportunity),parent_parity=18,max_parent_error=max(r.get('parent_nav_error',0) for r in all_results))),flush=True)
