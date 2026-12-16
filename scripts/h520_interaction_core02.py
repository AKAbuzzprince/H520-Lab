import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc, os
OUT=Path('interaction_core02');OUT.mkdir(exist_ok=True)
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
 g=100*(x/lag(x,5)-1);turn5=roll(t,5);turn=roll(t,20);adv=roll(u,20);vr=roll(v,5)/roll(v,20)
 # Full-universe rolling features cached once; keep parent semantics exactly.
 ma={n:roll(x,n) for n in (3,4,5,6,10,18,20,22,40)}
 trange=np.maximum((h-l)*f,np.maximum(abs(h*f-prev),abs(l*f-prev)))
 atrs={n:roll(trange,n)/x for n in (12,14,16)}
 hi=np.where(good&np.isfinite(prev)&~br&(t>0),h*f,np.nan)
 rooms={n:lag(roll(hi,n,'max'))/x-1 for n in (50,60,70)}
 clean=ok&~br&np.isfinite(prev)&(t>0)
 # Precompute consecutive clean run length, exactly equivalent to clean61.
 streak=np.zeros(clean.shape,np.int16)
 for k in range(N):streak[k]=np.where(clean[k],1+(streak[k-1] if k else 0),0)

 print('PROGRESS features ready '+str(N-a)+' sessions',flush=True)
 del v,t,u,prev,br,trange,hi,clean
 gc.collect()
 # Same calendar; data validation and universe unchanged. Rank all cooled candidates.
 pool_base=np.zeros(x.shape,bool);cooled_base=np.zeros(x.shape,bool);cooled_current=np.zeros(x.shape,bool)
 def select(key,changes,raw_override=None,record_pool=False):
  cfg=BASE|changes
  raw=quality&(ma[cfg['fast']]<ma[cfg['slow']])&(g>0)&(g<cfg['gmax'])&(x>ma[cfg['fast']])&(turn>=cfg['turn'])&(vr>=cfg['vr'])
  if raw_override is not None:raw=raw_override
  if key=='BASE':pool_base[:]=raw
  cooled_current[:]=False
  last=np.full(len(C),-100);result={};f_rank={};s_rank={};rank_info={};counts=dict(raw=0,cooled=0,days=0,consensus=0)
  for k in range(a,N):
   r=np.flatnonzero(raw[k]);b=r[k-last[r]>=cfg['cool']];last[b]=k
   cooled_current[k,b]=True
   if key=='BASE':cooled_base[k,b]=True
   if record_pool or key=='BASE':
    ir=int(pool_base[k,r].sum());ic=int(cooled_base[k,b].sum())
    model_rows.append(dict(variant=key,date=str(D[k].date()),raw=len(r),cooled=len(b),base_raw=int(pool_base[k].sum()),base_cooled=int(cooled_base[k].sum()),raw_intersection=ir,cooled_intersection=ic))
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
   fr={n:j0+1 for j0,n in enumerate(F)};sr={n:j0+1 for j0,n in enumerate(S)}
   for nn in set(F[:1]+S[:1]):
    rank_info[k,int(nn)]=(fr.get(nn,0),sr.get(nn,0),bool(np.isfinite(depth[nn])),len(F),len(S))
   if F:f_rank[k]=int(F[0])
   if S:s_rank[k]=int(S[0])
   n=F[0] if F and S and F[0]==S[0] else None
   if n is not None:result[k]=int(n);counts['consensus']+=1
  del raw
  return result,counts,f_rank,s_rank,rank_info
 parent=frozen[(frozen.period==label)&(frozen.consensus==True)]
 expected={(str(d),str(code)) for d,code in zip(parent.date,parent.F_top)}
 base,basecounts,f_rank,s_rank,rank_info=select('BASE',{})
 observed={(str(D[k].date()),str(C[n])) for k,n in base.items()}
 assert expected==observed,(label,len(expected),len(observed),list(expected-observed)[:10],list(observed-expected)[:10])
 up=np.floor(p*110+.50000001)/100;dn=np.floor(p*np.where((s==1)&(D.values[:,None]<np.datetime64('2026-07-06')),95,90)+.50000001)/100
 known=(z==1)&(o>0)&(p>0)&(f>0)&np.isin(s,[0,1])
 # State includes entry quantity, actual paid amount, last valid mark, peak close net/gross and pending reason.
 # Preserve parent's adjusted-value proxy and time-cap blocked-open fallback exactly.
 def newpos(n,qty,e,policy):
  px=o[e,n]*f[e,n];cost=qty*o[e,n];paid=cost+fee(cost)
  return dict(n=n,qty=qty,e=e,px=px,cost=cost,paid=paid,mark=cost,pending=None,peak_net=-np.inf,peak_gross=-np.inf,cap=policy[0],exit_style=policy[7] if len(policy)>7 else 'TIME',atr_entry=(atrs[14][e-1,n]*x[e-1,n]/px if e>0 else np.nan))
 def step_parent(P,k,policy,delay,strict):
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

 # Fixed execution stress, not an exit-parameter grid. STOP4 remains close-confirmed,
 # never a guarantee of a 4% realised loss. OPEN and CLOSE fills use only their
 # own price and price-limit eligibility. Missing observations leave orders pending.
 def step(P,k,policy,delay,strict):
  variant=policy[7] if len(policy)>7 else 'PARENT'
  if variant=='PARENT':return step_parent(P,k,policy,delay,strict)
  n,qty,e,px,paid,cost=(P[z0] for z0 in ('n','qty','e','px','paid','cost'))
  day=k-e+1;cap=P['cap'];sell=None;reason=None;phase=None
  # Known ST state and carried orders only. Scheduled delayed TIME exits may be
  # submitted before the session opens after the fifth holding session.
  if k>e and (P['pending'] or s[k,n]==1) and known[k,n] and o[k,n]>dn[k,n]+1e-8:
   sell=o[k,n]*f[k,n];reason=P['pending'] or 'ST';phase='OPEN'
  # Open exits cannot use today's high, low, volume or close as a fill filter.
  # For the conservative repair, TIME5 always queues at close for next open.
  if phase!='OPEN' and np.isfinite(x[k,n]):
   P['mark']=x[k,n]/px*cost
   nr=(P['mark']-fee(P['mark'],1))/paid-1;gr=x[k,n]/px-1
   P['peak_net']=max(P['peak_net'],nr);P['peak_gross']=max(P['peak_gross'],gr)
  if sell is None:
   if not P['pending']:
    if s[k,n]==1:P['pending']='ST'
    elif ok[k,n] and np.isfinite(x[k,n]) and x[k,n]/px-1<=-policy[1]+EPS:P['pending']='STOP'
    elif day>=cap:P['pending']='TIME_DELAY'
    if P['pending']:
     P['trigger_k']=k;P['trigger_mark']=P['mark']
   return None
  # Fixed 10/25 bps adverse fill-price stress on top of the inherited fee floor;
  # clamp at the statutory lower price bound for the session. Not quote simulation.
  slip={'REPAIR':0.,'SLIP10':.001,'SLIP25':.0025}[variant]
  fill_raw=max(dn[k,n],sell/f[k,n]*(1-slip))
  proceeds=cost*fill_raw*f[k,n]/px;exit_fee=fee(proceeds,1);net=proceeds-exit_fee
  assert k>e and net>=0
  return dict(code=C[n],entry=e,exit=k,entry_date=str(D[e].date()),exit_date=str(D[k].date()),qty=qty,paid=paid,net=net,pnl=net-paid,net_return=net/paid-1,exit_fee=exit_fee,reason=reason,phase=phase,holding_sessions=day,planned_cap=cap,peak_close_net=float(P['peak_net']) if np.isfinite(P['peak_net']) else None,peak_close_gross=float(P['peak_gross']) if np.isfinite(P['peak_gross']) else None,trigger_k=P.get('trigger_k',k),trigger_mark=P.get('trigger_mark',cost))
 def run(scenario,mode,seed,policy,ranks,lo=a,hi=N,score_override=None):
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
     fill.setdefault('trigger_k',None);fill.setdefault('trigger_mark',None)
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
   w=.25 if mode in ('FIX25','FIX25_GAP') else (.125+.25*p0 if policy[2]==.25 else .25+policy[2]*(p0-.5))
   if mode in ('R25_ADV_GAP','FIX25_GAP'):w*=1. if gap>=policy[5][1] else policy[6][1] if gap>=policy[5][0] else policy[6][0]
   budget=cash*w
   adv0=adv[k,n]
   if liq is not None:budget=min(budget,liq*adv0) if np.isfinite(adv0) else 0.
   qty=int(budget/(100*cap))*100 if np.isfinite(cap) and cap>0 else 0
   while qty and qty*cap+fee(qty*cap)>budget:qty-=100
   if qty:order=(n,qty,cap,equity,gap,adv0,budget);planned+=1;dispositions.append((k,'PLANNED'))
   else:unaffordable+=1;dispositions.append((k,'UNAFFORDABLE'))
  A=pd.DataFrame(rows,columns=['date','nav','cash','exposure'])
  T=pd.DataFrame(fills,columns=['code','entry','exit','entry_date','exit_date','qty','paid','net','pnl','net_return','exit_fee','reason','phase','holding_sessions','planned_cap','peak_close_net','peak_close_gross','pre_equity','signal_gap','signal_adv','decision_budget','entry_cost','entry_weight','gross_ratio','trigger_k','trigger_mark'])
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
   tails.append(dict(period=v['period'],seed=v['seed'],scenario=v['scenario'],mode=v['mode'],category=category,variant=key,removed=top,closed_log_return=float(np.expm1(log[keep].sum()))))
  if base_ref is not None:
   Q=T.merge(base_ref[['code','entry_date','net_return','entry_weight','pnl','pre_equity']],on=['code','entry_date'],suffixes=('_alt','_base'),validate='one_to_one')
   paired.append(dict(period=v['period'],seed=v['seed'],scenario=v['scenario'],mode=v['mode'],category=category,variant=key,common=len(Q),base_only=len(base_ref)-len(Q),alt_only=len(T)-len(Q),mean_trade_delta=float((Q.net_return_alt-Q.net_return_base).mean()) if len(Q) else None,common_log_increment=float((np.log1p(Q.pnl_alt/Q.pre_equity_alt)-np.log1p(Q.pnl_base/Q.pre_equity_base)).sum())))
  for yr,g0 in A.groupby(A.date.dt.year):
   pre=A[A.date<g0.date.iloc[0]];prev_nav=float(pre.nav.iloc[-1]) if len(pre) else v['seed']
   annual.append(dict(period=v['period'],seed=v['seed'],scenario=v['scenario'],mode=v['mode'],category=category,variant=key,year=int(yr),return_pct=float(g0.nav.iloc[-1]/prev_nav-1)))
  name=f"{v['period']}_{v['seed']}_{v['scenario']}_{v['mode']}_{category}_{key}"
  A.to_csv(OUT/(name+'_nav.csv.gz'),index=False,compression='gzip');T.to_csv(OUT/(name+'_trades.csv.gz'),index=False,compression='gzip')
  all_results.append(v)
  print('NEIGHBOR_ACCOUNT '+json.dumps(v,allow_nan=False),flush=True)



 # Check each reconstructed component stream against the original frozen signal artifact.
 parent_all=frozen[frozen.period==label]
 for column,stream in [('F_top',f_rank),('S_top',s_rank)]:
  valid=parent_all[column].fillna('').astype(str).str.fullmatch(r'(sz[.]00[0-3]|sh[.]60[0135])[0-9]{3}')
  refset={(str(d),str(code)) for d,code in zip(parent_all.loc[valid,'date'],parent_all.loc[valid,column])}
  obsset={(str(D[k].date()),str(C[n])) for k,n in stream.items()}
  assert refset==obsset,(column,len(refset),len(obsset),list(refset-obsset)[:5],list(obsset-refset)[:5])
 consensus=base.copy()









 def ranking(k,b,cfg):
  if not len(b):return [],[],{}
  q=b[turn[k,b]>=np.quantile(turn[k,b],cfg['turn_q'])]
  q=q[np.isfinite(rooms[cfg['room']][k,q])]
  if len(q):q=q[rooms[cfg['room']][k,q]<np.quantile(rooms[cfg['room']][k,q],cfg['room_q'])]
  depth={}
  for n0 in b:
   depth[n0]=np.inf
   if streak[k,n0]>=61:
    peak=k-cfg['peak_a']+np.argmax(x[k-cfg['peak_a']:k-cfg['peak_b']+1,n0])
    depth[n0]=1-np.min(x[peak+1:k-cfg['trough']+1,n0])/x[peak,n0]
  def order(pool,score):return sorted(pool,key=lambda n0:(score(n0),-turn[k,n0],-adv[k,n0],n0))
  F=order(q,lambda n0:-atrs[cfg['atr']][k,n0]);S=order(b,depth.get)
  return F,S,depth
 def choose(kind,F,S,depth):
  if kind=='BASE':return F[0] if F and S and F[0]==S[0] else None
  if kind=='GLOBAL_GATE':return S[0] if S and S[0] in F and np.isfinite(depth[S[0]]) else None
  if kind=='INTERSECTION':return next((n0 for n0 in S if n0 in F and np.isfinite(depth[n0])),None)
  if kind=='F_ONLY':return F[0] if F else None
  if kind=='S_ONLY':return S[0] if S else None
  raise ValueError(kind)


 def fixed_rank(k,b):
  if not len(b):return np.array([],int),np.array([],int),np.array([],int)
  # Peak and trough windows exactly match frozen SHALLOW semantics.
  w=x[k-35:k-10+1,b];peak=np.argmax(w,axis=0)
  peakpx=w[peak,np.arange(len(b))]
  w2=x[k-34:k-5+1,b]
  mask=(np.arange(1,31)[:,None]>peak[None,:])
  depth=1-np.min(np.where(mask,w2,np.inf),axis=0)/peakpx
  assert np.isfinite(depth).all()
  ordered=b[np.lexsort((b,-adv[k,b],-turn[k,b],depth))]
  q=b[turn[k,b]>=np.median(turn[k,b])]
  q=q[rooms[60][k,q]<np.median(rooms[60][k,q])] if len(q) else q
  ff=q[np.lexsort((q,-adv[k,q],-turn[k,q],-atrs[14][k,q]))]
  return ff,ordered,ordered[:int(np.ceil(len(b)/4))]
 def eventmark(k,b,hold):
  if k+hold>=N:return np.full(len(b),np.nan)
  e=k+1;t0=k+hold
  entry=known[e,b]&(s[e,b]==0)&(o[e,b]<=up[e,b]-.02+1e-8)
  # Scheduled close marks are descriptive, conditional on observed exit mark.
  # A blocked sell is not treated as executable liquidation.
  r0=x[t0,b]/(o[e,b]*f[e,b])*(1-.0075)/(1+.0075)-1
  return np.where(entry&np.isfinite(r0),r0,np.nan)




 # Three economically signed dimensions. No return-based weights or thresholds.
 # Reference: pressure state and positive five-day repair; original upper gain,
 # absolute turnover and volume thresholds removed except explicit controls.
 # Midranks computed once per date BEFORE any cooldown or volume restriction.
 # Larger repair narrowing, smaller positive gain, greater turnover are favored.
 # Matched size is diagnostic and uses original C20 count (not standalone).
 specs={
 'RANK3_MATCH':('MEAN','MATCH',False,'SELECTED'),
 'RANK3_MATCH_VOL':('MEAN','MATCH',True,'SELECTED'),
 'RANK3_MATCH_MIN':('MIN','MATCH',False,'SELECTED'),
 'RANK2_MATCH':('TWO','MATCH',False,'SELECTED'),
 'RANK3_MATCH_COMMON':('MEAN','MATCH',False,'COMMON'),
 'RANK3_K5':('MEAN',5,False,'SELECTED'),
 'RANK3_K10':('MEAN',10,False,'SELECTED'),
 'RANK3_K20':('MEAN',20,False,'SELECTED'),
 'RANK3_K5_VOL':('MEAN',5,True,'SELECTED'),
 'RANK3_K5_MIN':('MIN',5,False,'SELECTED')}
 streams={'STRICT_ORIG':consensus.copy(),'BASE__LOCAL':{},'DROP_VOL__LOCAL':{}}
 for name in specs:streams[name]={}
 assert len(streams)==13
 last={name:np.full(len(C),-100,int) for name in specs}
 last_common=np.full(len(C),-100,int);last_drop=np.full(len(C),-100,int)
 poolrows=[];daily=[];signal_rows=[];scores=[];segments=[];pairs=[];stats=[]
 ref_prior=ma[5]/ma[20]
 # Cross-sectional score invariance to changes in measurement units.
 def pct(v0):
  assert np.isfinite(v0).all()
  return pd.Series(v0).rank(method='average',pct=True).to_numpy(float)
 assert np.array_equal(pct(np.array([1.,2.,2.,4.])),pct(np.array([11.,21.,21.,41.])))
 def choosepool(k,b):
  F,S,D0=ranking(k,b,BASE)
  return choose('GLOBAL_GATE',F,S,D0)
 def scoreevent(k,b,n0,hold):
  rr=eventmark(k,b,hold)
  if n0 is None:return np.nan,np.nan,np.nan
  i0=int(np.searchsorted(b,n0));assert b[i0]==n0
  oth=np.delete(rr,i0)
  r0=float(rr[i0])
  delta=r0-float(np.nanmean(oth)) if np.isfinite(r0) and np.isfinite(oth).any() else np.nan
  clip=np.clip(rr,-.1,.1);oth2=np.delete(clip,i0)
  cd=float(clip[i0]-np.nanmean(oth2)) if np.isfinite(clip[i0]) and np.isfinite(oth2).any() else np.nan
  return r0,delta,cd
 for k in range(a,N):
  if (k-a)%100==0:print('PROGRESS rank composition '+str(k-a)+'/'+str(N-a),flush=True)
  orig=np.flatnonzero(cooled_base[k]);drop=np.flatnonzero(quality[k]&(ma[5][k]<ma[20][k])&(x[k]>ma[5][k])&(g[k]>0)&(g[k]<3)&(turn[k]>=4))
  drop=drop[k-last_drop[drop]>=20];last_drop[drop]=k
  chosen={'BASE__LOCAL':(orig,choosepool(k,orig),len(orig)), 'DROP_VOL__LOCAL':(drop,choosepool(k,drop),len(drop))}
  # Use same quality universe as original. No additional 61-day filter; original
  # SHALLOW invalid-depth abstention and F finite-room rule retained exactly.
  narrowing=ref_prior[k]-ref_prior[k-1]
  b=np.flatnonzero(quality[k]&(ma[5][k]<ma[20][k])&(x[k]>ma[5][k])&(g[k]>0)&np.isfinite(g[k])&np.isfinite(turn[k])&np.isfinite(narrowing)&np.isfinite(vr[k]))
  common=b[k-last_common[b]>=20];last_common[common]=k
  if len(b):
   P=pct(narrowing[b]);G=pct(-g[k,b]);T=pct(turn[k,b])
   score={'MEAN':(P+G+T)/3,'MIN':np.minimum(np.minimum(P,G),T),'TWO':(G+T)/2}
   for name,(method,target,vol,clock) in specs.items():
    # All scores from the identical broad reference, not the surviving subset.
    take=len(orig) if target=='MATCH' else int(target)
    elig=(np.isin(b,common) if clock=='COMMON' else k-last[name][b]>=20)
    if vol:elig &= vr[k,b]>=.8
    ids=np.flatnonzero(elig)
    ordered=ids[np.lexsort((b[ids],-score[method][ids]))]
    bb=np.sort(b[ordered[:take]])
    if clock=='SELECTED':last[name][bb]=k
    chosen[name]=(bb,choosepool(k,bb),take)
  else:
   for name,(method,target,vol,clock) in specs.items():chosen[name]=(np.array([],int),None,len(orig) if target=='MATCH' else int(target))
  for name,(bb,n0,take) in chosen.items():
   if n0 is not None:streams[name][k]=int(n0)
   overlap=len(np.intersect1d(orig,bb))
   poolrows.append(dict(k=k,date=str(D[k].date()),variant=name,reference_count=len(b),target=take,actual=len(bb),original=len(orig),overlap=overlap,signal=n0 is not None))
   for hold in (5,10):
    ret,d,cd=scoreevent(k,bb,n0,hold)
    rr=eventmark(k,bb,hold)
    daily.append(dict(k=k,date=str(D[k].date()),year=int(D[k].year),variant=name,hold=hold,ret=ret,delta=d,clip_delta=cd,pool_mean=float(np.nanmean(rr)) if np.isfinite(rr).any() else np.nan,signal=n0 is not None,observed=np.isfinite(ret)))
 assert len(streams['BASE__LOCAL'])==428
 old=pd.read_csv(findone('simplify_ref','events.csv.gz'),dtype={'code':str});Q=old[old.variant=='GLOBAL_GATE']
 assert {(str(D[k].date()),str(C[n0])) for k,n0 in streams['BASE__LOCAL'].items()}==set(zip(Q.date,Q.code))
 DF=pd.DataFrame(daily);PF=pd.DataFrame(poolrows)
 def interval(vals,alpha=.05):
  vals=np.asarray(vals,float);L=len(vals)
  if np.isfinite(vals).sum()<30:return [None,None]
  rg=np.random.default_rng(52005)
  ix=((rg.integers(0,L,size=(1999,int(np.ceil(L/20))))[:,:,None]+np.arange(20))%L).reshape(1999,-1)[:,:L]
  yy=vals[ix];nn=np.isfinite(yy).sum(axis=1);vv=np.divide(np.nansum(yy,axis=1),nn,out=np.full(1999,np.nan),where=nn>0)
  return list(map(float,np.nanquantile(vv,[alpha/2,1-alpha/2])))
 for (name,hold),R in DF.groupby(['variant','hold']):
  for period,lo,hi in [('ALL',2017,2026),('2017-2020',2017,2020),('2021-2024',2021,2024),('2025-2026',2025,2026)]:
   Q=R[R.year.between(lo,hi)]
   for metric in ('ret','delta','clip_delta','pool_mean'):
    vv=Q[metric].to_numpy(float);good0=vv[np.isfinite(vv)]
    # Two predeclared primary diagnostics: matched and autonomous K5.
    alpha=.025 if name in ('RANK3_MATCH','RANK3_K5') and hold==5 and metric=='delta' else .05
    ci=interval(vv,alpha) if period=='ALL' else [None,None]
    row=dict(variant=name,hold=int(hold),period=period,metric=metric,days=len(good0),mean=float(good0.mean()) if len(good0) else None,ci_lo=ci[0],ci_hi=ci[1])
    stats.append(row)
    if hold==5 and (period=='ALL' or metric=='delta'):print('CORE02_EVENT '+json.dumps(row,allow_nan=False),flush=True)
  # Same-day comparison on common observed dates, separate signal coverage.
  Q=R.merge(DF[(DF.variant=='BASE__LOCAL')&(DF.hold==hold)][['k','ret','delta']],on='k',suffixes=('','_base'),validate='one_to_one')
  for metric in ('ret','delta'):
   vals=(Q[metric]-Q[metric+'_base']).to_numpy(float);good0=vals[np.isfinite(vals)];ci=interval(vals)
   row=dict(variant=name,hold=int(hold),metric=metric,days=len(good0),difference=float(good0.mean()) if len(good0) else None,ci_lo=ci[0],ci_hi=ci[1])
   pairs.append(row)
   if hold==5:print('CORE02_PAIRED '+json.dumps(row,allow_nan=False),flush=True)
 for name,Q in PF.groupby('variant'):
  row=dict(variant=name,dates=len(Q),pool_mean=float(Q.actual.mean()),target_mean=float(Q.target.mean()),size_match_rate=float((Q.actual==Q.original).mean()),target_met=float((Q.actual==Q.target).mean()),overlap=int(Q.overlap.sum()),pool_total=int(Q.actual.sum()),original_total=int(Q.original.sum()),signal_days=int(Q.signal.sum()))
  print('CORE02_POOL '+json.dumps(row),flush=True)
 for name,st in streams.items():
  print('CORE02_SIGNAL '+json.dumps(dict(variant=name,signals=len(st))),flush=True)
  for k,n0 in st.items():signal_rows.append(dict(variant=name,date=str(D[k].date()),code=str(C[n0])))
 # Stress: complete 2x2 ADV/GAP; normal: fixed and combined. The original
 # reference is replayed on exactly four previously verified configurations.
 envs=[('BASE50','PARENT',m) for m in ('FIX25','R25_ADV_GAP')]+[('COMBINED75','SLIP25',m) for m in ('FIX25','R25_ADV','FIX25_GAP','R25_ADV_GAP')]
 total=len(streams)*len(envs);done=0
 for scenario,execution,mode in envs:
  policy=EXEC['BASE']+(execution,)
  for name,st in streams.items():
   print('PROGRESS replay '+str(done+1)+'/'+str(total)+' '+scenario+' '+execution+' '+mode+' '+name,flush=True)
   v,A,T,_,_=run(scenario,mode,20000,policy,st)
   if name in ('STRICT_ORIG','BASE__LOCAL') and mode in ('FIX25','R25_ADV_GAP'):
    oldname='BASE' if name=='STRICT_ORIG' else 'GLOBAL_GATE'
    pn=pd.read_csv(findone('simplify_ref',f'{label}_20000_{scenario}_{mode}_{execution}_{oldname}_nav.csv.gz'))
    assert list(pd.to_datetime(pn.date))==list(A.date)
    err=float(np.max(abs(pn.nav.to_numpy()-A.nav.to_numpy())))
    assert err<1e-5,(name,scenario,mode,execution,err)
    parity.append(err)
   save(v,A,T,execution,name)
   logs=np.log1p(T.pnl/T.pre_equity).to_numpy(float);poslog=np.sort(logs[logs>0])[::-1]
   row=dict(scenario=scenario,mode=mode,execution=execution,variant=name,signals=len(st),total_return=v['total_return'],mdd=v['mdd'],closed=v['closed'],mean_exposure=v['mean_exposure'],removed5=float(np.expm1(logs.sum()-poslog[:5].sum())))
   scores.append(row);print('CORE02_ACCOUNT '+json.dumps(row,allow_nan=False),flush=True)
   for cohort,start,end in [('2017-2020','2017-01-01','2020-12-31'),('2021-2024','2021-01-01','2024-12-31'),('2025-2026','2025-01-01','2026-09-24')]:
    Q=A[(A.date>=start)&(A.date<=end)];before=A[A.date<start];initial=float(before.nav.iloc[-1]) if len(before) else 20000.
    if len(Q):
     z0=np.r_[initial,Q.nav.to_numpy(float)]
     row=dict(scenario=scenario,mode=mode,execution=execution,variant=name,cohort=cohort,return_pct=float(z0[-1]/initial-1),mdd=float((1-z0/np.maximum.accumulate(z0)).max()))
     segments.append(row)
     if scenario=='COMBINED75' and mode=='R25_ADV_GAP':print('CORE02_SEGMENT '+json.dumps(row),flush=True)
   done+=1


 ST=pd.DataFrame(stats);AC=pd.DataFrame(scores)
 # Autonomous architecture alone can be admitted as a research challenger;
 # matched-size diagnostic remains dependent on the original conditions.
 for name in ('RANK3_MATCH','RANK3_K5'):
  Q=ST[(ST.variant==name)&(ST.hold==5)&(ST.metric=='delta')]
  full=Q[Q.period=='ALL'];sub=Q[Q.period!='ALL']
  S=AC[(AC.scenario=='COMBINED75')&(AC.variant==name)&(AC['mode'].isin(['FIX25','R25_ADV_GAP']))]
  neighbors=('RANK3_K10','RANK3_K20') if name=='RANK3_K5' else ('RANK3_MATCH_MIN','RANK3_MATCH_COMMON')
  NE=AC[(AC.scenario=='COMBINED75')&(AC['mode']=='R25_ADV_GAP')&AC.variant.isin(neighbors)]
  tests=dict(adjusted_ci_positive=bool(len(full)==1 and pd.notna(full.ci_lo.iloc[0]) and full.ci_lo.iloc[0]>0),three_period_positive_min20=bool(len(sub)==3 and (sub.days>=20).all() and (sub['mean']>0).all()),stress_fixed_dynamic_positive=bool(len(S)==2 and (S.total_return>0).all()),tail_positive=bool(len(S)==2 and (S.removed5>0).all()),structural_neighbors_positive=bool(len(NE)==2 and (NE.total_return>0).all()))
  print('CORE02_GATE '+json.dumps(dict(variant=name,autonomous=name=='RANK3_K5',tests=tests,diagnostic_pass=all(tests.values()))),flush=True)
 for name,tab in [('coverage',PF),('daily_events',DF),('event_stats',ST),('paired',pd.DataFrame(pairs)),('signals',pd.DataFrame(signal_rows)),('scores',AC),('segments',pd.DataFrame(segments))]:tab.to_csv(OUT/(name+'.csv.gz'),index=False,compression='gzip')
 assert done==78 and len(parity)==8
 print('CORE02_COMPLETE '+json.dumps(dict(accounts=done,streams=len(streams),parent_parity=len(parity),max_parent_error=max(parity),pool_rows=len(poolrows),event_rows=len(daily))),flush=True)
print('PROTOCOL keep pressure and positive repair sign, no gain cap or turnover floor; daily midranks of narrowing MA gap, small positive gain, high turnover; equal weights, min and two-dimension controls; matched original cooled size diagnostic, autonomous fixed K5/10/20, volume challenge, selected and common C20 clocks; original local GLOBAL_GATE, original strict and drop-volume controls; same-day conditional marks and 78 accounts; no tuning, no OOS certification, no S25 change',flush=True)
study('NEAR10Y',2017,'2017-01-01');gc.collect()
for name,rows in [('accounts',all_results),('tail',tails),('annual',annual)]:pd.DataFrame(rows).to_csv(OUT/(name+'.csv'),index=False)
