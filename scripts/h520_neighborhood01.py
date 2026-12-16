import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc, os
OUT=Path('consensus_neighborhood01');OUT.mkdir(exist_ok=True)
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
SCENARIOS={'BASE50':(50,False,False),'COMBINED75':(75,True,True)}
EPS=1e-12
# Frozen symmetric perturbations. No return-based selection.
BASE=dict(turn=4.,gmax=3.,vr=.8,cool=20,fast=5,slow=20,room=60,turn_q=.5,room_q=.5,atr=14,peak_a=35,peak_b=10,trough=5)
SEL={'BASE':{}}
for key,values in [('turn',(3.5,4.5)),('gmax',(2.5,3.5)),('vr',(.7,.9)),('cool',(15,25)),('fast',(4,6)),('slow',(18,22)),('room',(50,70)),('turn_q',(.4,.6)),('room_q',(.4,.6)),('atr',(12,16)),('peak_a',(30,40)),('peak_b',(8,12)),('trough',(4,6))]:
 for val in values:SEL[f'{key}_{val}']={key:val}
assert len(SEL)==27
EXEC={'BASE':(5,.04,.25,60,20,(3,5),(.25,.5))}
from collections import Counter
vote_rows=[];model_rows=[];agreement_rows=[];annual=[];tails=[];paired=[];parity=[]
event_rows=[];event_pairs=[];vote_bins=[]
def elect(ballots,k,majority):
 counts=Counter(m[k] for m in ballots if k in m)
 if not counts:return None,0,0,0
 top=counts.most_common()
 n,v=top[0]
 runner=top[1][1] if len(top)>1 else 0
 # Abstaining models remain in the denominator; a tie never trades.
 win=n if v>runner and (not majority or 2*v>len(ballots)) else None
 return win,v,runner,sum(counts.values())
assert elect([{1:3},{1:3},{1:4}],1,True)==(3,2,1,3)
assert elect([{1:3},{1:4},{}],1,False)==(None,1,1,2)
assert elect([{1:3},{},{}],1,True)==(None,1,0,1)
assert elect([{1:3},{},{}],1,False)==(3,1,0,1)
def roll(x,n,func='mean'):
 return getattr(pd.DataFrame(x).rolling(n),func)().values
def lag(x,n=1):
 a=np.roll(x,n,axis=0);a[:n]=np.nan;return a
cost_floor=.005
def fee(x,s=0):
 return max(cost_floor*x,max(5,.0003*x)+x*(.00051+.0005*s))
def study(label,y,start):
 global cost_floor
 df=duckdb.sql(f"""select * from '{MA}' where d between '{y-1}-09-01' and '2026-09-24' """).df()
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
 x=np.where(good,c*f,np.nan);prev=lag(x);ok=good&(s==0)
 br=(abs(p*f/prev-1)>.005)&good&(lag(z)==1)
 quality=ok&(roll((good&~br)*1.,21)==1)
 g=100*(x/lag(x,5)-1);turn=roll(t,20);adv=roll(u,20);vr=roll(v,5)/roll(v,20)
 # Full-universe rolling features cached once; keep parent semantics exactly.
 ma={n:roll(x,n) for n in (4,5,6,18,20,22)}
 trange=np.maximum((h-l)*f,np.maximum(abs(h*f-prev),abs(l*f-prev)))
 atrs={n:roll(trange,n)/x for n in (12,14,16)}
 hi=np.where(good&np.isfinite(prev)&~br&(t>0),h*f,np.nan)
 rooms={n:lag(roll(hi,n,'max'))/x-1 for n in (50,60,70)}
 clean=ok&~br&np.isfinite(prev)&(t>0)
 # Precompute consecutive clean run length, exactly equivalent to clean61.
 streak=np.zeros(clean.shape,np.int16)
 for k in range(N):streak[k]=np.where(clean[k],1+(streak[k-1] if k else 0),0)
 del h,l,v,t,u,prev,br,trange,hi,clean
 gc.collect()
 # Same calendar; data validation and universe unchanged. Rank all cooled candidates.
 def select(key,changes):
  cfg=BASE|changes
  raw=quality&(ma[cfg['fast']]<ma[cfg['slow']])&(g>0)&(g<cfg['gmax'])&(x>ma[cfg['fast']])&(turn>=cfg['turn'])&(vr>=cfg['vr'])
  last=np.full(len(C),-100);result={};counts=dict(raw=0,cooled=0,days=0,consensus=0)
  for k in range(a,N):
   r=np.flatnonzero(raw[k]);b=r[k-last[r]>=cfg['cool']];last[b]=k
   counts['raw']+=len(r);counts['cooled']+=len(b)
   if not len(b):continue
   counts['days']+=1
   q=b[turn[k,b]>=np.quantile(turn[k,b],cfg['turn_q'])];q=q[np.isfinite(rooms[cfg['room']][k,q])]
   if len(q):q=q[rooms[cfg['room']][k,q]<np.quantile(rooms[cfg['room']][k,q],cfg['room_q'])]
   depth={}
   for n in b:
    depth[n]=np.inf
    if streak[k,n]>=61:
     peak=k-cfg['peak_a']+np.argmax(x[k-cfg['peak_a']:k-cfg['peak_b']+1,n])
     depth[n]=1-np.min(x[peak+1:k-cfg['trough']+1,n])/x[peak,n]
   def order(pool,score):return sorted(pool,key=lambda n:(score(n),-turn[k,n],-adv[k,n],n))
   F=order(q,lambda n:-atrs[cfg['atr']][k,n]);S=order(b,depth.get)
   n=F[0] if F and S and F[0]==S[0] else None
   if n is not None:result[k]=int(n);counts['consensus']+=1
  del raw
  return result,counts
 parent=frozen[(frozen.period==label)&(frozen.consensus==True)]
 expected={(str(d),str(code)) for d,code in zip(parent.date,parent.F_top)}
 base,basecounts=select('BASE',{})
 observed={(str(D[k].date()),str(C[n])) for k,n in base.items()}
 assert expected==observed,(label,len(expected),len(observed),list(expected-observed)[:10],list(observed-expected)[:10])
 up=np.floor(p*110+.50000001)/100;dn=np.floor(p*np.where((s==1)&(D.values[:,None]<np.datetime64('2026-07-06')),95,90)+.50000001)/100
 known=(z==1)&(o>0)&(p>0)&(f>0)&np.isin(s,[0,1])
 # State includes entry quantity, actual paid amount, last valid mark, peak close net/gross and pending reason.
 # Preserve parent's adjusted-value proxy and time-cap blocked-open fallback exactly.
 def newpos(n,qty,e,policy):
  px=o[e,n]*f[e,n];cost=qty*o[e,n];paid=cost+fee(cost)
  return dict(n=n,qty=qty,e=e,px=px,cost=cost,paid=paid,mark=cost,pending=None,peak_net=-np.inf,peak_gross=-np.inf,cap=policy[0])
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
    P['pending']='STOP' if gr<=-policy[1]+EPS else None

  return None
 def run(scenario,mode,seed,policy,ranks,lo=a,hi=N):
  global EPS,cost_floor
  EPS=1e-12
  bps,delay,strict=SCENARIOS[scenario];cost_floor=bps/10000
  cash=float(seed);pos=None;order=None;rows=[];fills=[];last_signal=None;entries=[];dispositions=[]
  planned=blocked=unaffordable=slot_blocked=signal_count=buys=0;fees=0.;participation=[]
  liq={'ADV01':.001,'ADV05':.005,'ADV10':.01}.get(mode.replace('GAP_',''))
  history=[]
  for k in range(lo,hi):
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
   if k==hi-1:continue
   if k not in ranks:continue
   n=ranks[k];gap=k-last_signal if last_signal is not None else 99999;last_signal=k;signal_count+=1
   past=np.array(history[-policy[3]:],float);past=past[np.isfinite(past)];adv0=adv[k,n]
   p0=float((np.sum(past<adv0)+.5*np.sum(past==adv0))/len(past)) if len(past)>=policy[4] and np.isfinite(adv0) else .5
   history.append(float(adv0))
   if pos is not None:slot_blocked+=1;dispositions.append((k,'OCCUPIED'));continue
   cap=math.floor(c[k,n]*110+.50000001)/100
   w=.25 if mode=='FIX25' else (.125+.25*p0 if policy[2]==.25 else .25+policy[2]*(p0-.5))
   if mode=='R25_ADV_GAP':w*=1. if gap>=policy[5][1] else policy[6][1] if gap>=policy[5][0] else policy[6][0]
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
  nv=np.r_[seed,A.nav.to_numpy(float)];mdd=float((1-nv/np.maximum.accumulate(nv)).max());years=(D[hi-1]-D[lo]).days/365.2425;cagr=float((equity/seed)**(1/years)-1)
  result=dict(period=label,seed=seed,scenario=scenario,mode=mode,final=float(equity),total_return=float(equity/seed-1),cagr=cagr,mdd=mdd,calmar=cagr/mdd if mdd else None,mean_exposure=float(A.exposure.mean()),closed=len(T),open=int(pos is not None),planned=planned,blocked=blocked,unaffordable=unaffordable,slot_blocked=slot_blocked,fees=float(fees),adv_part_p90=float(np.quantile(participation,.9)) if participation else None)
  ret=T.net_return
  giveback=(T.peak_close_net-ret).clip(lower=0).dropna()
  result.update(mean_holding=float(T.holding_sessions.mean()) if len(T) else None,mean_planned_cap=float(T.planned_cap.mean()) if len(T) else None,win=float((ret>0).mean()) if len(T) else None,mean_trade=float(ret.mean()) if len(T) else None,profit_to_loss=int(((T.peak_close_net>0)&(ret<0)).sum()),giveback_pp=float(giveback.mean()*100) if len(giveback) else None,capital_efficiency=float(np.log(equity/seed)/A.exposure.sum()) if A.exposure.sum()>0 else None)
  return result,A,T,entries,dict(dispositions)
 def save(v,A,T,category,key,base_ref=None):
  v.update(category=category,variant=key)
  log=np.log1p(T.pnl/T.pre_equity).to_numpy(float);ix=np.argsort(-log,kind='stable');ix=ix[log[ix]>0]
  for top in (1,3,5):
   keep=np.ones(len(log),bool);keep[ix[:top]]=False
   tails.append(dict(period=v['period'],scenario=v['scenario'],mode=v['mode'],category=category,variant=key,removed=top,closed_log_return=float(np.expm1(log[keep].sum()))))
  if base_ref is not None:
   Q=T.merge(base_ref[['code','entry_date','net_return','entry_weight','pnl','pre_equity']],on=['code','entry_date'],suffixes=('_alt','_base'),validate='one_to_one')
   paired.append(dict(period=v['period'],scenario=v['scenario'],mode=v['mode'],category=category,variant=key,common=len(Q),base_only=len(base_ref)-len(Q),alt_only=len(T)-len(Q),mean_trade_delta=float((Q.net_return_alt-Q.net_return_base).mean()) if len(Q) else None,common_log_increment=float((np.log1p(Q.pnl_alt/Q.pre_equity_alt)-np.log1p(Q.pnl_base/Q.pre_equity_base)).sum())))
  for yr,g0 in A.groupby(A.date.dt.year):
   pre=A[A.date<g0.date.iloc[0]];prev_nav=float(pre.nav.iloc[-1]) if len(pre) else 20000.
   annual.append(dict(period=v['period'],scenario=v['scenario'],mode=v['mode'],category=category,variant=key,year=int(yr),return_pct=float(g0.nav.iloc[-1]/prev_nav-1)))
  name=f"{v['period']}_{v['scenario']}_{v['mode']}_{category}_{key}"
  A.to_csv(OUT/(name+'_nav.csv.gz'),index=False,compression='gzip');T.to_csv(OUT/(name+'_trades.csv.gz'),index=False,compression='gzip')
  all_results.append(v)
  print('NEIGHBOR_ACCOUNT '+json.dumps(v,allow_nan=False),flush=True)
 # Independent full-universe selection, including independent candidate cooldown.
 ballots={}
 for key,changes in SEL.items():
  ranks,counts=(base,basecounts) if key=='BASE' else select(key,changes)
  ballots[key]=ranks
  model_rows.append(dict(period=label,variant=key,**counts))
 streams={'BASE':base,'MAJORITY':{},'PLURALITY':{}}
 ordered=list(ballots.values())
 for k in range(a,N):
  n,v,r,active=elect(ordered,k,False)
  m,_,_,_=elect(ordered,k,True)
  if n is not None:streams['PLURALITY'][k]=n
  if m is not None:streams['MAJORITY'][k]=m
  counts=Counter(t[k] for t in ordered if k in t)
  for code,num in sorted(counts.items(),key=lambda t:(-t[1],t[0])):
   vote_rows.append(dict(period=label,date=str(D[k].date()),code=str(C[code]),votes=num,active=active,denominator=27,base_code=str(C[base[k]]) if k in base else None,plurality=(n==code),majority=(m==code),margin=v-r))
  if not counts:
   vote_rows.append(dict(period=label,date=str(D[k].date()),code=None,votes=0,active=0,denominator=27,base_code=None,plurality=False,majority=False,margin=0))
 # Jackknife whole symmetric axes rather than one highly correlated vote.
 names=list(SEL)
 for which in ('MAJORITY','PLURALITY'):
  ref=streams[which];ref_set=set(ref.items())
  for i0 in range(1,len(names),2):
   omit=names[i0:i0+2];pool=[ballots[n] for n in names if n not in omit]
   alt={}
   for k in range(a,N):
    n,_,_,_=elect(pool,k,which=='MAJORITY')
    if n is not None:alt[k]=n
   q=set(alt.items());u=len(q|ref_set)
   agreement_rows.append(dict(period=label,stream=which,omitted='|'.join(omit),signals=len(q),original_signals=len(ref_set),common=len(q&ref_set),jaccard=len(q&ref_set)/u if u else None))
  q=set(ref.items());bs=set(base.items());u=len(q|bs)
  row=dict(period=label,stream=which,signals=len(q),base_signals=len(bs),common_exact=len(q&bs),common_dates=len(set(ref)&set(base)),same_date_changed=len(set(ref)&set(base))-len(q&bs),new_dates=len(set(ref)-set(base)),lost_dates=len(set(base)-set(ref)),jaccard=len(q&bs)/u if u else None)
  print('NEIGHBOR_SIGNALS '+json.dumps(row,allow_nan=False),flush=True)
 # Account-independent, fixed-budget event diagnostics. Next open admissibility
 # and minimum lot commission are identical to the parent. No future outcomes
 # enter election, vote strength, or sizing. All blocked/unmatured events kept.
 def event(k,n,scenario):
  global cost_floor
  bps,delay,strict=SCENARIOS[scenario];cost_floor=bps/10000
  e=k+1
  counts=Counter(t[k] for t in ordered if k in t)
  row=dict(period=label,scenario=scenario,date=str(D[k].date()),k=k,code=str(C[n]),votes=int(counts[n]),base=(base.get(k)==n),plurality=(streams['PLURALITY'].get(k)==n),majority=(streams['MAJORITY'].get(k)==n),status='NO_NEXT_SESSION',net_return=None)
  if e>=N:return row
  cap=math.floor(c[k,n]*110+.50000001)/100
  qty=int(5000/(100*cap))*100 if np.isfinite(cap) and cap>0 else 0
  while qty and qty*cap+fee(qty*cap)>5000:qty-=100
  if not qty:row['status']='UNAFFORDABLE';return row
  if not (known[e,n] and s[e,n]==0 and (o[e,n]<=up[e,n]-.02+1e-8 if strict else o[e,n]<up[e,n]-1e-8) and o[e,n]<=cap+1e-8):
   row['status']='ENTRY_BLOCKED';return row
  P=newpos(n,qty,e,EXEC['BASE'])
  for j0 in range(e,N):
   fill=step(P,j0,EXEC['BASE'],delay,strict)
   if fill is not None:
    row.update(status='CLOSED',net_return=fill['net_return'],holding_sessions=fill['holding_sessions'],qty=qty,entry_date=fill['entry_date'],exit_date=fill['exit_date']);return row
  row['status']='OPEN_AT_END';return row
 def interval(delta,ix):
  if not len(delta):return None
  num=np.zeros(N-a);den=np.zeros(N-a);np.add.at(num,ix,delta);np.add.at(den,ix,1)
  rng=np.random.default_rng(5201617);L=60;starts=rng.integers(0,N-a,size=(2000,math.ceil((N-a)/L)))
  ids=((starts[:,:,None]+np.arange(L))%(N-a)).reshape(2000,-1)[:,:N-a]
  dd=den[ids].sum(1);nn=num[ids].sum(1);z0=nn[dd>0]/dd[dd>0]
  return [float(t) for t in np.quantile(z0,[.025,.975])] if len(z0) else None
 for scenario in SCENARIOS:
  cache={}
  # All elected events, including dates where original strategy abstains.
  for stream in streams.values():
   for k,n in stream.items():
    if (k,n) not in cache:cache[k,n]=event(k,n,scenario)
  event_rows.extend(cache.values())
  for which in ('MAJORITY','PLURALITY'):
   alt=streams[which]
   for subgroup in ('ALL_COMMON_DATES','CHANGED_CODE'):
    days=[k for k in sorted(set(base)&set(alt)) if subgroup=='ALL_COMMON_DATES' or base[k]!=alt[k]]
    x0=[];y0=[];idx=[]
    for k in days:
     B=cache[k,base[k]];U=cache[k,alt[k]]
     if B['status']=='CLOSED' and U['status']=='CLOSED':
      x0.append(B['net_return']);y0.append(U['net_return']);idx.append(k-a)
    delta=np.array(y0)-np.array(x0)
    row=dict(period=label,scenario=scenario,stream=which,subgroup=subgroup,common_dates=len(days),both_closed=len(delta),base_mean=float(np.mean(x0)) if len(delta) else None,alt_mean=float(np.mean(y0)) if len(delta) else None,mean_delta=float(delta.mean()) if len(delta) else None,ci95=interval(delta,np.array(idx,int)))
    event_pairs.append(row);print('NEIGHBOR_EVENT_PAIR '+json.dumps(row,allow_nan=False),flush=True)
  # Descriptive confidence bins on plurality dates, not a threshold search.
  for lo,hi in ((1,8),(9,13),(14,27)):
   ev=[cache[k,n] for k,n in streams['PLURALITY'].items() if lo<=cache[k,n]['votes']<=hi]
   rr=[q['net_return'] for q in ev if q['status']=='CLOSED']
   row=dict(period=label,scenario=scenario,bin=f'{lo}-{hi}',events=len(ev),closed=len(rr),mean_net=float(np.mean(rr)) if rr else None,median_net=float(np.median(rr)) if rr else None,win=float(np.mean(np.array(rr)>0)) if rr else None)
   vote_bins.append(row);print('NEIGHBOR_VOTE_BIN '+json.dumps(row,allow_nan=False),flush=True)
 baseline={}
 for scenario in SCENARIOS:
  for mode in MODES:
   v,A,T,_,_=run(scenario,mode,20000,EXEC['BASE'],base)
   parentnav=pd.read_csv(findone('cap7_ref',f'{label}_20000_{scenario}_{mode}_nav.csv.gz'))
   assert list(pd.to_datetime(parentnav.date))==list(A.date)
   err=float(np.max(abs(parentnav.nav.to_numpy()-A.nav.to_numpy())))
   assert err<1e-5,(label,mode,scenario,err)
   parity.append(err);baseline[scenario,mode]=T;v['parent_nav_error']=err;save(v,A,T,'BASE','BASE')
   for which in ('MAJORITY','PLURALITY'):
    v,A,T,_,_=run(scenario,mode,20000,EXEC['BASE'],streams[which]);save(v,A,T,'NEIGHBOR',which,baseline[scenario,mode])
 return
print('NEIGHBOR_PROTOCOL '+json.dumps(dict(models=SEL,base=BASE,primary='strict majority >=14 of27, unique winner; abstentions in denominator',diagnostic='unique plurality any positive votes; no ties, no threshold search; not promotion candidate',execution=EXEC['BASE'],scope='historical structural diagnostics only; no sealed data, no forward admission, no parameter search',selection='each member has own causal cooldown; equal votes; strict F60/SHALLOW agreement',event='same-date original versus elected code, fixed nominal budget 5000 including minimum fees; both closed only; attrition separately, 60-session circular bootstrap unadjusted',jackknife='omit both neighbors along one predeclared parameter axis, retain base, recompute majority over 25',limitations='votes correlated; voting fraction is not probability of profit; no actual auction depth; inherited adjusted-value proxy, no governance pause')),flush=True)
periods=[('RECENT',2025,'2025-01-01'),('FIVEY',2021,'2021-09-24'),('NEAR10Y',2017,'2017-01-01')]
chosen=os.environ.get('ROBUST_PERIOD','ALL')
periods=[p for p in periods if chosen in ('ALL',p[0])]
assert periods
for label,y,start in periods:
 study(label,y,start);gc.collect()
for name,rows in [('accounts',all_results),('votes',vote_rows),('models',model_rows),('jackknife',agreement_rows),('tail',tails),('annual',annual),('common_entry',paired),('events',event_rows),('event_pairs',event_pairs),('vote_bins',vote_bins)]:pd.DataFrame(rows).to_csv(OUT/(name+'.csv'),index=False)
assert len(all_results)==18*len(periods) and len(parity)==6*len(periods) and len(model_rows)==27*len(periods) and len(agreement_rows)==26*len(periods)
print('NEIGHBOR_COMPLETE '+json.dumps(dict(accounts=len(all_results),parent_parity=len(parity),max_parent_error=max(parity),models=len(model_rows),jackknife=len(agreement_rows),event_rows=len(event_rows),event_pairs=len(event_pairs),tail=len(tails))),flush=True)
