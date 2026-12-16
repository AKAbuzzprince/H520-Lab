import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc, os
OUT=Path('consensus_orth01');OUT.mkdir(exist_ok=True)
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
  return dict(n=n,qty=qty,e=e,px=px,cost=cost,paid=paid,mark=cost,pending=None,peak_net=-np.inf,peak_gross=-np.inf,cap=policy[0],exit_style=policy[7] if len(policy)>7 else 'TIME',atr_entry=(atrs[14][e-1,n]*x[e-1,n]/px if e>0 else np.nan))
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
    if gr<=-policy[1]+EPS:P['pending']='STOP'
    elif P['exit_style']=='STATE' and (x[k,n]>=ma[20][k,n] or x[k,n]<ma[5][k,n]):P['pending']='STATE_REPAIRED' if x[k,n]>=ma[20][k,n] else 'STATE_FAILED'
    elif P['exit_style']=='ATR' and np.isfinite(P['atr_entry']) and P['atr_entry']>0 and P['peak_gross']>=2*P['atr_entry'] and P['peak_gross']-gr>=2*P['atr_entry']:P['pending']='ATR_TRAIL'

  return None
 def run(scenario,mode,seed,policy,ranks,lo=a,hi=N,score_override=None,weight_override=None):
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
   if score_override is not None:p0=score_override[k]
   if pos is not None:slot_blocked+=1;dispositions.append((k,'OCCUPIED'));continue
   cap=math.floor(c[k,n]*110+.50000001)/100
   w=.25 if mode=='FIX25' else (.125+.25*p0 if policy[2]==.25 else .25+policy[2]*(p0-.5))
   if mode=='R25_ADV_GAP':w*=1. if gap>=policy[5][1] else policy[6][1] if gap>=policy[5][0] else policy[6][0]
   if weight_override is not None:w=weight_override[k]
   assert 0<=w<=1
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



 # Factorial policy weights reconstructed from the frozen causal signal stream.
 policy=EXEC['BASE'];scores={};gaps={};mature={};past=[];last=None;weights={m:{} for m in ('FIX','ADV','GAP','BOTH')}
 for k,n in sorted(base.items()):
  adv0=adv[k,n];hist=np.asarray(past[-policy[3]:],float);hist=hist[np.isfinite(hist)]
  ready=len(hist)>=policy[4] and np.isfinite(adv0)
  scores[k]=float((np.sum(hist<adv0)+.5*np.sum(hist==adv0))/len(hist)) if ready else .5
  mature[k]=bool(ready);gaps[k]=k-last if last is not None else 99999;last=k;past.append(float(adv0))
  p0=scores[k];gap=gaps[k];m=1. if gap>=policy[5][1] else policy[6][1] if gap>=policy[5][0] else policy[6][0]
  weights['FIX'][k]=.25;weights['ADV'][k]=.125+.25*p0;weights['GAP'][k]=.25*m;weights['BOTH'][k]=weights['ADV'][k]*m
 # A prospective, outcome-free exposure control: replace each signal weight by its trailing
 # mean across 60 preceding signals (neutral .25 until 20 exist). No ex post scaling.
 controls={}
 for name in ('ADV','GAP','BOTH'):
  hist=[];q={}
  for k,w in weights[name].items():
   q[k]=float(np.mean(hist[-60:])) if len(hist)>=20 else .25
   hist.append(w)
  controls[name]=q
 # Shift GAP multipliers within each year, preserving year-level empirical distribution.
 groups={}
 for k in scores:groups.setdefault(D[k].year,[]).append(k)
 rng=np.random.default_rng(5201619);placebos=[]
 for j0 in range(199):
  z0={k:weights['GAP'][k]/.25 for k in scores}
  for yr,ks in groups.items():
   if len(ks)>1:
    ss=np.array([z0[k] for k in ks]);ss=np.roll(ss,int(rng.integers(0,len(ks))))
    z0.update(zip(ks,map(float,ss)))
  placebos.append(z0)
 for scenario in SCENARIOS:
  bps,delay,strict=SCENARIOS[scenario]
  cost_floor=bps/10000
  ev=[]
  for k,n in sorted(base.items()):
   e=k+1;cap=math.floor(c[k,n]*110+.50000001)/100
   qty=int(5000/(100*cap))*100 if np.isfinite(cap) and cap>0 else 0
   while qty and qty*cap+fee(qty*cap)>5000:qty-=100
   eligible=e<N and qty>0 and known[e,n] and s[e,n]==0 and (o[e,n]<=up[e,n]-.02+1e-8 if strict else o[e,n]<up[e,n]-1e-8) and o[e,n]<=cap+1e-8
   cohort='2017-2020' if D[k].year<=2020 else '2021-2024' if D[k].year<=2024 else '2025-2026'
   row=dict(period=label,scenario=scenario,k=k,signal_date=str(D[k].date()),code=str(C[n]),cohort=cohort,adv=float(adv[k,n]),adv_score=scores[k],mature=mature[k],gap=gaps[k],atr14=float(atrs[14][k,n]),turn20=float(turn[k,n]),gain5=float(g[k,n]),volume_ratio=float(vr[k,n]),status='ENTRY_BLOCKED_OR_UNAFFORDABLE',net_return=None)
   if e>=N:row['status']='NO_NEXT_SESSION'
   if eligible:
    P=newpos(n,qty,e,policy);row['status']='OPEN_AT_END'
    for j0 in range(e,N):
     fill=step(P,j0,policy,delay,strict)
     if fill is not None:
      row.update(status='CLOSED',net_return=fill['net_return'],holding_sessions=fill['holding_sessions'],reason=fill['reason'],entry_date=fill['entry_date'],exit_date=fill['exit_date']);break
   ev.append(row)
  event_rows.extend(ev)

  E=pd.DataFrame(ev)
  for cohort in ('ALL','2017-2020','2021-2024','2025-2026'):
   Q=E[(E.status=='CLOSED')&E.mature].copy()
   if cohort!='ALL':Q=Q[Q.cohort==cohort]
   Q['gap_group']=np.where(Q.gap>=5,'LONG',np.where(Q.gap>=3,'MID','SHORT'))
   Q['adv_group']=np.where(Q.adv_score>.5,'HIGH',np.where(Q.adv_score<.5,'LOW','MID'))
   for (ag,gg),U in Q.groupby(['adv_group','gap_group']):
    signal_rows.append(dict(scenario=scenario,cohort=cohort,adv_group=ag,gap_group=gg,count=len(U),mean=float(U.net_return.mean()),median=float(U.net_return.median()),right_tail_rate=float((U.net_return>=.10).mean()),loss_rate=float((U.net_return<0).mean())))
   # Frisch-Waugh-Lovell is descriptive; regression conditions on calendar year and ADV.
   ks=Q.k.to_numpy(int);y0=Q.net_return.to_numpy(float);p0=Q.adv_score.to_numpy(float)-.5
   m0=np.array([weights['GAP'][k]/.25 for k in ks],float)
   yr=pd.to_datetime(Q.signal_date).dt.year
   Y=pd.get_dummies(yr,drop_first=True,dtype=float).to_numpy()
   def coeff(m):
    X=np.column_stack([np.ones(len(Q)),p0,m,p0*m,Y])
    b=np.linalg.lstsq(X,y0,rcond=None)[0]
    return b[1:4],int(np.linalg.matrix_rank(X)),X.shape[1]
   beta,rank,dim=coeff(m0)
   null=np.array([coeff(np.array([z[k] for k in ks],float))[0] for z in placebos])
   pair_rows.append(dict(scenario=scenario,cohort=cohort,count=len(Q),adv_coef=float(beta[0]),gap_coef=float(beta[1]),interaction_coef=float(beta[2]),rank=rank,design_cols=dim,gap_null_rank_p=float((1+np.sum(null[:,1]>=beta[1]))/200),interaction_null_rank_p=float((1+np.sum(null[:,2]>=beta[2]))/200)))
  R={}
  for name in ('FIX','ADV','GAP','BOTH','ADV_CTRL','GAP_CTRL','BOTH_CTRL'):
   w=weights[name] if name in weights else controls[name.replace('_CTRL','')]
   v,A,T,_,_=run(scenario,'FIX25',20000,policy,base,weight_override=w)
   if name in ('FIX','ADV','BOTH'):
    mode={'FIX':'FIX25','ADV':'R25_ADV','BOTH':'R25_ADV_GAP'}[name]
    parentnav=pd.read_csv(findone('cap7_ref',f'{label}_20000_{scenario}_{mode}_nav.csv.gz'))
    assert list(pd.to_datetime(parentnav.date))==list(A.date)
    err=float(np.max(abs(parentnav.nav.to_numpy()-A.nav.to_numpy())))
    assert err<1e-5,(label,scenario,mode,err)
    parity.append(err);v['parent_nav_error']=err
   v['mode']=name;v['mean_target_weight']=float(np.mean(list(w.values())))
   save(v,A,T,'ORTH',name);R[name]=v
  # Exact 2x2 account log-return contrast, not a causal interaction under path dependence.
  L={k:float(np.log1p(v['total_return'])) for k,v in R.items()}
  agreement_rows.append(dict(scenario=scenario,adv_main_without_gap=L['ADV']-L['FIX'],gap_main_without_adv=L['GAP']-L['FIX'],gap_increment_with_adv=L['BOTH']-L['ADV'],adv_increment_with_gap=L['BOTH']-L['GAP'],interaction=L['BOTH']-L['ADV']-L['GAP']+L['FIX']))
  for name in ('GAP','BOTH'):
   for j0,z0 in enumerate(placebos):
    w={k:(.25 if name=='GAP' else weights['ADV'][k])*z0[k] for k in scores}
    v,A,T,_,_=run(scenario,'FIX25',20000,policy,base,weight_override=w)
    log=np.log1p(T.pnl/T.pre_equity).to_numpy(float);poslog=np.sort(log[log>0])[::-1]
    event_pairs.append(dict(scenario=scenario,mode=name,permutation=j0,total_return=v['total_return'],mdd=v['mdd'],closed=v['closed'],mean_exposure=v['mean_exposure'],mean_target_weight=float(np.mean(list(w.values()))),log_without_top5=float(log.sum()-poslog[:5].sum())))
 return
print('ORTH_PROTOCOL '+json.dumps(dict(scope='NEAR10Y frozen, no optimization or sealed observations',factorial='FIX .25; ADV frozen; GAP .25 times original multiplier; BOTH original product',control='prior 60 signal target mean, neutral .25 until 20 prior signals, no outcome or future exposure calibration; not exact realized exposure matching',null='199 fixed-seed within-year circular GAP shifts with ADV kept fixed; diagnostic not exact p values',event='mature fixed-budget closed events, calendar-year FE and ADV-score x GAP interaction; descriptive, rank gate reported',limits='nonlinear compounding, lot constraints, endogenous signal opportunity, nonexchangeability, historical selection; no causal orthogonality claimed')),flush=True)
study('NEAR10Y',2017,'2017-01-01');gc.collect()
for name,rows in [('accounts',all_results),('tail',tails),('annual',annual),('events',event_rows),('event_cells',signal_rows),('conditional_association',pair_rows),('factorial',agreement_rows),('gap_placebo_accounts',event_pairs)]:pd.DataFrame(rows).to_csv(OUT/(name+'.csv'),index=False)
assert len(all_results)==14 and len(parity)==6 and len(event_pairs)==796
print('ORTH_COMPLETE '+json.dumps(dict(accounts=len(all_results),parent_parity=len(parity),max_parent_error=max(parity),event_rows=len(event_rows),placebo_accounts=len(event_pairs))),flush=True)
