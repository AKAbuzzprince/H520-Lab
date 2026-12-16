import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc
OUT=Path('consensus_capacity04');OUT.mkdir(exist_ok=True)
def findone(root,name):
 p=list(Path(root).rglob(name));assert len(p)==1,(root,name,p);return p[0]
def read(n,t):
 return pd.read_csv(findone(f'fs{n}',t+'.csv')).query("period=='FULL'")
MA=findone('MA','dev.parquet')
assert hashlib.file_digest(open(MA,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
all_results=[];year_rows=[];signal_rows=[];event_rows=[];pair_rows=[]
reference=pd.read_csv(findone('cap2_ref','accounts.csv'))
frozen=pd.read_csv(findone('exec_ref','signals.csv'),dtype={'F_top':str,'S_top':str})
MODES=('FULL','CORE90','CORE80','CORE70','ADD2','ADDATR','WEAK_SPLIT','GAP','RELAY','ADV01','ADV05','ADV10')
SEEDS=(20000,50000,100000,200000,500000,1000000)
LARGE_SEEDS=(2000000,5000000,10000000)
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
 def run(scenario,mode,seed):
  global EPS,cost_floor
  EPS=1e-12
  bps,delay,strict=SCENARIOS[scenario];cost_floor=bps/10000
  cash=float(seed);positions=[];order=None;relay=None;rows=[];fills=[];events=[]
  buys=planned=blocked=unaffordable=slot_blocked=duplicate=signal_count=0
  adds=trims=trim_blocked=relay_used=relay_expired=0
  fees=0.;participation=[];max_overlap=0;last_signal=None
  core={'CORE90':.9,'CORE80':.8,'CORE70':.7}.get(mode)
  liq={'ADV01':.001,'ADV05':.005,'ADV10':.01}.get(mode)
  def quantity(budget,cap):
   if not np.isfinite(cap) or cap<=0 or budget<=0:return 0
   qty=int(budget/(100*cap))*100
   while qty and qty*cap+fee(qty*cap)>budget:qty-=100
   return qty
  def buyable(k,n,cap):
   return bool(known[k,n] and s[k,n]==0 and (o[k,n]<=up[k,n]-.02+1e-8 if strict else o[k,n]<up[k,n]-1e-8) and o[k,n]<=cap+1e-8)
  def trim_ok(k,P):
   n=P['n']
   return k>P['e'] and not P['pending'] and known[k,n] and s[k,n]==0 and (o[k,n]>=dn[k,n]+.02-1e-8 if strict else o[k,n]>dn[k,n]+1e-8)
  def submit(n,budget,cap,kind,an=None,tq=0):
   nonlocal order,planned,unaffordable
   qty=quantity(min(cash,budget),cap)
   if not qty:unaffordable+=1;return False
   order=(n,qty,cap,kind,an,tq,budget);planned+=1;return True
  for k in range(a,N):
   deferred=None
   if order is not None:
    n,qty,cap,kind,an,tq,target=order;order=None
    if kind=='TRIM':
     A=next((P for P in positions if P['n']==an),None)
     if A is None or not trim_ok(k,A) or tq>=A['qty'] or tq<=0:
      trim_blocked+=1;blocked+=1
     else:
      ratio=tq/A['qty'];gross=tq*o[A['e'],an]*(o[k,an]*f[k,an])/A['px']
      exitfee=fee(gross,1);net=gross-exitfee;paid=A['paid']*ratio
      cash+=net;fees+=exitfee;trims+=1
      fills.append(dict(code=C[an],entry=A['e'],exit=k,entry_date=str(D[A['e']].date()),exit_date=str(D[k].date()),qty=tq,paid=paid,net=net,pnl=net-paid,net_return=net/paid-1,exit_fee=exitfee,reason='WEAK_TRIM',phase='OPEN',holding_sessions=k-A['e']+1))
      for field in ('paid','cost','mark'):A[field]*=(1-ratio)
      A['qty']-=tq;A['role']='HALF'
      deferred=(n,cap,target)
      events.append(dict(date=str(D[k].date()),event='TRIM',code=C[an],qty=tq,target=C[n]))
    elif kind=='ADD':
     A=next((P for P in positions if P['n']==n),None)
     if A is None or A['pending'] or A.get('added') or k-A['e']+1>4 or not buyable(k,n,cap):
      blocked+=1
     else:
      P=newpos(n,qty,k)
      if P['paid']>cash+1e-7:blocked+=1
      else:
       # Add lot inherits first entry STOP4 anchor and TIME5 clock. Earliest exit is next session.
       # Original leg value = adjusted units times adjusted mark; separate lot acquisition cost.
       A['units']=A['cost']/A['px']+P['cost']/P['px']
       A['qty']+=qty;A['cost']+=P['cost'];A['paid']+=P['paid'];A['mark']+=P['cost'];A['added']=True
       cash-=P['paid'];fees+=fee(P['cost']);adds+=1;participation.append(P['cost']/adv[k-1,n])
       events.append(dict(date=str(D[k].date()),event='ADD',code=C[n],qty=qty,target=kind))
    else:
     if qty>0 and len(positions)<2 and all(P['n']!=n for P in positions) and buyable(k,n,cap):
      P=newpos(n,qty,k)
      if P['paid']<=cash+1e-7:
       P['role']=kind;cash-=P['paid'];fees+=fee(P['cost']);buys+=1;positions.append(P)
       participation.append(P['cost']/adv[k-1,n])
       events.append(dict(date=str(D[k].date()),event='BUY',code=C[n],qty=qty,target=kind))
      else:blocked+=1
     else:blocked+=1
   max_overlap=max(max_overlap,len(positions))
   remain=[]
   for P in positions:
    fill=step(P,k,'STOP4',delay,strict)
    if fill is None:remain.append(P)
    else:
     cash+=fill['net'];fees+=fill['exit_fee'];fills.append(fill)
   positions=remain
   value=sum(P['mark'] for P in positions);equity=cash+value
   assert cash>=-1e-6 and equity>0 and len(positions)<=2
   rows.append([D[k],equity,cash,value/equity,len(positions)])
   if k==N-1:continue
   F,S=ranks[k];has=bool(F and S and F[0]==S[0])
   gap=k-last_signal if last_signal is not None else 99999
   if has:signal_count+=1;last_signal=k
   if deferred is not None:
    n,cap,target=deferred
    if all(P['n']!=n for P in positions) and len(positions)<2:
     submit(n,min(equity*.5,target),cap,'HALF')
    if has:slot_blocked+=1
    continue
   if relay is not None:
    n,cap,t=relay
    # Original signal valid through t+3 open; no reuse of unconfirmed cash.
    # Newer signal supersedes stored one, never select with future prices.
    if has or k>t+2:relay_expired+=1;relay=None
    elif not positions and 1<=k-t<=2:
     relay_used+=int(submit(n,cash,cap,'FULL'));relay=None;continue
    elif k>=t+2:relay_expired+=1;relay=None
   if mode in ('ADD2','ADDATR') and len(positions)==1:
    A=positions[0];an=A['n'];age=k-A['e']+1
    threshold=.02 if mode=='ADD2' else A['signal_atr']
    if not A['pending'] and not A.get('added') and 1<=age<=3 and ok[k,an] and np.isfinite(threshold) and np.isfinite(x[k,an]) and x[k,an]/A['px']-1>=threshold:
     cap=math.floor(c[k,an]*110+.50000001)/100
     if submit(an,cash,cap,'ADD'):
      if has:slot_blocked+=1
      continue
   if not has:continue
   n=F[0];cap=math.floor(c[k,n]*110+.50000001)/100
   if any(P['n']==n for P in positions):duplicate+=1;continue
   if not positions:
    w=core if core is not None else .5 if mode in ('ADD2','ADDATR') else (1 if gap>=5 else .5 if gap>=3 else .25) if mode=='GAP' else 1.
    budget=cash*w
    if liq is not None:budget=min(budget,liq*adv[k,n]) if np.isfinite(adv[k,n]) else 0.
    submit(n,budget,cap,'CORE' if core is not None else 'FULL')
    continue
   if len(positions)>=2:slot_blocked+=1;continue
   A=positions[0];an=A['n'];age=k-A['e']+1
   if A['pending']:slot_blocked+=1;continue
   if core is not None and A['role']=='CORE' and age<5:
    submit(n,equity*(1-core),cap,'OPPORTUNITY')
   elif mode=='WEAK_SPLIT' and A['role']=='FULL' and age<=3 and np.isfinite(x[k,an]) and x[k,an]/A['px']-1<0:
    tq=(A['qty']//200)*100;target=equity*.5
    # Decide trim only if estimated conservative proceeds can buy a round lot.
    est=A['mark']*tq/A['qty']*.9 if tq else 0.
    if tq and quantity(min(target,cash+max(0.,est-fee(est,1))),cap):
     order=(n,0,cap,'TRIM',an,tq,target);planned+=1
    else:unaffordable+=1
   elif mode=='RELAY' and age==4:
    relay=(n,cap,k)
   else:slot_blocked+=1
  A=pd.DataFrame(rows,columns=['date','nav','cash','exposure','holdings'])
  T=pd.DataFrame(fills,columns=['code','entry','exit','entry_date','exit_date','qty','paid','net','pnl','net_return','exit_fee','reason','phase','holding_sessions'])
  assert abs(equity-seed-T.pnl.sum()-sum(P['mark']-P['paid'] for P in positions))<max(1e-5,seed*1e-10)
  closed=int((T.reason!='WEAK_TRIM').sum());assert buys==closed+len(positions)
  nv=np.r_[seed,A.nav.to_numpy(float)];dd=1-nv/np.maximum.accumulate(nv)
  mdd=float(dd.max());years=(D[-1]-D[a]).days/365.2425;cagr=float((equity/seed)**(1/years)-1)
  pp=np.array(participation,float);assert np.isfinite(pp).all()
  result=dict(period=label,seed=seed,scenario=scenario,mode=mode,final=float(equity),total_return=float(equity/seed-1),cagr=cagr,mdd=mdd,calmar=cagr/mdd if mdd else None,mean_exposure=float(A.exposure.mean()),closed=closed,open=len(positions),buys=buys,signals=signal_count,planned=planned,blocked=blocked,unaffordable=unaffordable,slot_blocked=slot_blocked,duplicate=duplicate,adds=adds,trims=trims,trim_blocked=trim_blocked,relay_used=relay_used,relay_expired=relay_expired,fees=float(fees),max_overlap=max_overlap,overlap_days=int((A.holdings>=2).sum()),adv_part_p90=float(np.quantile(pp,.9)) if len(pp) else None,adv_part_max=float(pp.max()) if len(pp) else None)
  if mode=='FULL' and seed in SEEDS:
   q=reference[(reference.period==label)&(reference.seed==seed)&(reference.scenario==scenario)&(reference.slots==1)&(reference.total_budget==1.)]
   assert len(q)==1
   parent=pd.read_csv(findone('cap2_ref',f'{label}_{seed}_{scenario}_N1_B100_nav.csv.gz'))
   assert list(pd.to_datetime(parent.date))==list(A.date)
   err=float(np.max(abs(parent.nav.to_numpy()-A.nav.to_numpy())))
   assert err<max(1e-5,seed*1e-10) and int(q.iloc[0].closed)==closed,(result,err)
   result['parent_nav_error']=err
  name=f'{label}_{seed}_{scenario}_{mode}'
  A.to_csv(OUT/(name+'_nav.csv.gz'),index=False,compression='gzip')
  T.to_csv(OUT/(name+'_trades.csv.gz'),index=False,compression='gzip')
  pd.DataFrame(events).to_csv(OUT/(name+'_events.csv.gz'),index=False,compression='gzip')
  all_results.append(result)
  if seed in (20000,100000,1000000,2000000,5000000,10000000):print('CAP4_ACCOUNT '+json.dumps(result,allow_nan=False),flush=True)
 for scenario in SCENARIOS:
  for seed in SEEDS:
   for mode in MODES:run(scenario,mode,seed)
  for seed in LARGE_SEEDS:
   for mode in ('FULL','ADV01','ADV05','ADV10'):run(scenario,mode,seed)
 return
print('CAP4_PROTOCOL '+json.dumps({'scope':'six experimental families, frozen historical consensus dates, repaired STOP4 and TIME5; no sealed data, no live changes','modes':MODES,'seeds':SEEDS,'large_seeds_adv_only':LARGE_SEEDS,'scenarios':SCENARIOS,'core':'first position 90/80/70%; opportunity 10/20/30% only while original core alive; no trim, no survivor topup','add':'initial 50%; once close gain >=2% or signal ATR on holding days 1-3, next open cash add, first entry anchor and original TIME5; no same-day sell of add','weak':'full first, trim half only if first leg gross loss and holding day <=3 without pending exit; buy B next session after sale confirmation, retain original cap; no repeated trim or survivor refill','gap':'all signal gaps including missed dates; >=5 full, 3-4 half, 1-2 quarter; first observed full','relay':'day4 B; after confirmed A exit, buy t+2 or t+3 open with original cap; no newer signal; expire after t+3; delay stress may require t+3','adv':'single full target limited to .1/.5/1 percent of decision-date trailing ADV, buy cap includes fees; no size-dependent market impact','limits':'all fills remain daily bar proxies, adjusted-value accounting, no governance pause; historical exploratory comparisons'}),flush=True)
for label,y,start in [('RECENT',2025,'2025-01-01'),('FIVEY',2021,'2021-09-24'),('NEAR10Y',2017,'2017-01-01')]:
 study(label,y,start)
 gc.collect()
pd.DataFrame(all_results).to_csv(OUT/'accounts.csv',index=False)
assert len(all_results)==504 and sum('parent_nav_error' in q for q in all_results)==36
print('CAP4_COMPLETE '+json.dumps({'accounts':len(all_results),'parent_parity':36,'max_parent_error':max(q.get('parent_nav_error',0) for q in all_results),'no_sealed_data':True}),flush=True)
