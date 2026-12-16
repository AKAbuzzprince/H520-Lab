import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc, os
OUT=Path('soft_gate01');OUT.mkdir(exist_ok=True)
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


 # Freeze the original MA state, F gate and SHALLOW rule. Continuous qualification
 # uses three equally weighted bounded margins; only pre-existing perturbation
 # magnitudes define units. No estimates from realized returns.
 cfgs={'BASE':(5,0.,3.,4.,.8),'H4':(4,0.,3.,4.,.8),'H6':(6,0.,3.,4.,.8),
 'LOW_MINUS05':(5,-.5,3.,4.,.8),'LOW_PLUS05':(5,.5,3.,4.,.8),
 'gmax_2.5':(5,0.,2.5,4.,.8),'gmax_3.5':(5,0.,3.5,4.,.8),
 'turn_3.5':(5,0.,3.,3.5,.8),'turn_4.5':(5,0.,3.,4.5,.8),
 'vr_0.7':(5,0.,3.,4.,.7),'vr_0.9':(5,0.,3.,4.,.9)}
 cases={}
 for key,cfg in cfgs.items():
  for arch in ('HARD','MATCH','FIXED'):cases[arch+'__'+key]=(arch,key,cfg,1.,0.)
 for width in (.5,2.):
  for arch in ('MATCH','FIXED'):
   cases[arch+'__WIDTH'+str(width)]=(arch,'BASE',cfgs['BASE'],width,0.)
 for cutoff in (-.25,.25):
  cases['FIXED__CUT'+str(cutoff)]=('FIXED','BASE',cfgs['BASE'],1.,cutoff)
 assert len(cases)==39
 gg={4:100*(x/lag(x,4)-1),5:g,6:100*(x/lag(x,6)-1)}
 valid=quality&(ma[5]<ma[20])&(x>ma[5])&np.isfinite(turn)&np.isfinite(vr)
 def margin(k,b,cfg,width):
  horizon,lower,upper,t0,v0=cfg
  gain=gg[horizon][k,b]
  a0=np.minimum(gain-lower,upper-gain)/(.5*width)
  a1=(turn[k,b]-t0)/(.5*width)
  a2=(vr[k,b]-v0)/(.1*width)
  return np.vstack([a0,a1,a2])
 def getpool(k,cfg,arch,width,cutoff):
  horizon,lower,upper,t0,v0=cfg
  b=np.flatnonzero(valid[k]&np.isfinite(gg[horizon][k]))
  gain=gg[horizon][k,b]
  hard=b[(gain>lower)&(gain<upper)&(turn[k,b]>=t0)&(vr[k,b]>=v0)]
  if arch=='HARD':return hard,hard
  m=margin(k,b,cfg,width)
  # Safety envelope bounds compensation: no individual feature can violate
  # its original limit by more than one specified perturbation width.
  near=np.all(m>=-1.,axis=0)
  c0=b[near];score=np.tanh(m[:,near]).mean(axis=0)
  if arch=='MATCH':
   # Same-day raw count, including zero-count days; deterministic tie-break.
   # Matching is a diagnostic and remains anchored to original hard thresholds.
   assert len(c0)>=len(hard)
   order=np.lexsort((c0,-score))
   out=np.sort(c0[order[:len(hard)]])
   assert len(out)==len(hard)
  else:
   out=c0[score>=cutoff]
  return out,hard
 # Simple algebraic checks for score orientation and bounded compensation.
 assert np.tanh(np.array([-.5,.5,0.])).mean()==0.
 assert np.tanh(np.array([1.,1.,1.])).mean()>0.
 streams={};stats=[];daily=[];signal_rows=[];scores=[];segments=[]
 hard_raw={};hard_cool={}
 for j,(name,(arch,key,cfg,width,cutoff)) in enumerate(cases.items()):
  print('PROGRESS selection '+str(j+1)+'/39 '+name,flush=True)
  st={};last=np.full(len(C),-100);raw_count=cooled_count=raw_common=raw_union=cool_common=cool_union=0
  raw_by_day={};cool_by_day={}
  for k in range(a,N):
   if (k-a)%500==0:print('PROGRESS dates '+name+' '+str(k-a)+'/'+str(N-a),flush=True)
   raw,hard=getpool(k,cfg,arch,width,cutoff)
   if arch=='HARD':raw_by_day[k]=raw.copy()
   else:assert np.array_equal(hard,hard_raw[key][k])
   b=raw[k-last[raw]>=20];last[b]=k
   if arch=='HARD':cool_by_day[k]=b.copy();hc=b
   else:hc=hard_cool[key][k]
   raw_count+=len(raw);cooled_count+=len(b)
   ri=len(np.intersect1d(raw,hard,assume_unique=True));ci=len(np.intersect1d(b,hc,assume_unique=True))
   raw_common+=ri;raw_union+=len(raw)+len(hard)-ri
   cool_common+=ci;cool_union+=len(b)+len(hc)-ci
   F,S,depth=ranking(k,b,BASE)
   n0=choose('GLOBAL_GATE',F,S,depth)
   if n0 is not None:
    st[k]=int(n0);signal_rows.append(dict(variant=name,date=str(D[k].date()),code=str(C[n0])))
   daily.append(dict(variant=name,date=str(D[k].date()),raw=len(raw),hard_raw=len(hard),cooled=len(b),hard_cooled=len(hc),raw_common=ri,cool_common=ci,signal=int(n0 is not None)))
  if arch=='HARD':
   hard_raw[key]=raw_by_day;hard_cool[key]=cool_by_day
  streams[name]=st
  U=set(st.items());H=set(streams['HARD__'+key].items());O=set(streams[arch+'__BASE'].items())
  row=dict(variant=name,architecture=arch,configuration=key,width=width,cutoff=cutoff,signals=len(U),raw=raw_count,cooled=cooled_count,raw_jaccard_hard=raw_common/raw_union if raw_union else 1.,cooled_jaccard_hard=cool_common/cool_union if cool_union else 1.,signal_jaccard_hard=len(U&H)/len(U|H) if U|H else 1.,signal_jaccard_own=len(U&O)/len(U|O) if U|O else 1.)
  stats.append(row);print('SOFT_SIGNAL '+json.dumps(row),flush=True)
 assert stats[0]['raw']==13580 and stats[0]['cooled']==8835 and len(streams['HARD__BASE'])==428
 # Full signal parity on prior reference (BASE variant only; other configurations
 # are verified through account NAV parity against the matched robust run).
 old=pd.read_csv(findone('simplify_ref','events.csv.gz'),dtype={'code':str})
 q=old[old.variant=='GLOBAL_GATE']
 assert {(str(D[k].date()),str(C[n0])) for k,n0 in streams['HARD__BASE'].items()}==set(zip(q.date,q.code))
 print('PROGRESS prior signal parity passed',flush=True)
 total=len(streams)*8;done=0
 for scenario in SCENARIOS:
  for mode in ('FIX25','R25_ADV_GAP'):
   for execution in ('PARENT','SLIP25'):
    policy=EXEC['BASE']+(execution,);reftrades=None
    for name,st in streams.items():
     arch,key,cfg,width,cutoff=cases[name]
     print('PROGRESS replay '+str(done+1)+'/'+str(total)+' '+scenario+' '+mode+' '+execution+' '+name,flush=True)
     v,A,T,_,_=run(scenario,mode,20000,policy,st)
     if arch=='HARD':
      pn=pd.read_csv(findone('robust_ref',f'{label}_20000_{scenario}_{mode}_{execution}_GATE__{key}_nav.csv.gz'))
      assert list(pd.to_datetime(pn.date))==list(A.date)
      err=float(np.max(abs(pn.nav.to_numpy()-A.nav.to_numpy())))
      assert err<1e-5,(name,scenario,mode,execution,err)
      parity.append(err);v['parent_nav_error']=err
     if name=='HARD__BASE':reftrades=T.copy()
     v['signal_count']=len(st)
     save(v,A,T,execution,name,reftrades if name!='HARD__BASE' else None)
     logs=np.log1p(T.pnl/T.pre_equity).to_numpy(float);poslog=np.sort(logs[logs>0])[::-1]
     row=dict(scenario=scenario,mode=mode,execution=execution,variant=name,architecture=arch,configuration=key,width=width,cutoff=cutoff,total_return=v['total_return'],mdd=v['mdd'],closed=v['closed'],mean_exposure=v['mean_exposure'],removed5=float(np.expm1(logs.sum()-poslog[:5].sum())))
     scores.append(row);print('SOFT_ACCOUNT '+json.dumps(row),flush=True)
     for cohort,start,end in [('2017-2020','2017-01-01','2020-12-31'),('2021-2024','2021-01-01','2024-12-31'),('2025-2026','2025-01-01','2026-09-24')]:
      Q=A[(A.date>=start)&(A.date<=end)];before=A[A.date<start];initial=float(before.nav.iloc[-1]) if len(before) else 20000.
      if len(Q):
       z0=np.r_[initial,Q.nav.to_numpy(float)]
       row=dict(scenario=scenario,mode=mode,execution=execution,variant=name,cohort=cohort,return_pct=float(z0[-1]/initial-1),mdd=float((1-z0/np.maximum.accumulate(z0)).max()))
       segments.append(row)
       if key=='BASE' and width==1. and cutoff==0. and mode=='R25_ADV_GAP' and execution=='SLIP25':print('SOFT_SEGMENT '+json.dumps(row),flush=True)
     done+=1
 # Identical ten local perturbations for all three policies, extra width/cutoff
 # checks reported separately and never used to choose a winner.
 Q=pd.DataFrame(scores);S=pd.DataFrame(stats)
 for (scenario,mode,execution,arch),group in Q.groupby(['scenario','mode','execution','architecture']):
  baseline=group[group.variant==arch+'__BASE'].iloc[0]
  L=group[(group.configuration!='BASE')&(group.width==1.)&(group.cutoff==0.)]
  V=S[(S.architecture==arch)&(S.configuration!='BASE')&(S.width==1.)&(S.cutoff==0.)]
  assert len(L)==10 and len(V)==10
  d=np.log1p(L.total_return)-np.log1p(baseline.total_return)
  row=dict(scenario=scenario,mode=mode,execution=execution,architecture=arch,n=len(L),positive=int((L.total_return>0).sum()),median_return=float(L.total_return.median()),worst_return=float(L.total_return.min()),median_abs_log_deviation=float(np.median(abs(d))),median_jaccard=float(V.signal_jaccard_own.median()),negative_tail=int((L.removed5<0).sum()))
  print('SOFT_ROBUST '+json.dumps(row),flush=True)
 for name,rows in [('scores',scores),('pool_stats',stats),('pool_daily',daily),('signals',signal_rows),('segments',segments)]:
  pd.DataFrame(rows).to_csv(OUT/(name+'.csv'),index=False)
 assert done==312 and len(parity)==88
 print('SOFT_GATE_COMPLETE '+json.dumps(dict(accounts=done,variants=len(cases),parent_parity=len(parity),max_parent_error=max(parity))),flush=True)
print('PROTOCOL primary MATCH count-matched soft score vs HARD; FIXED score zero is structural challenger without count anchor; equal tanh margins, prior perturbation widths, bounded compensation; ten matched one-axis perturbations and six width/cutoff checks, 312 paths; unchanged ranking, cooling, execution and sizing; no selection, same dev sample, no sealed data or S25 change',flush=True)
study('NEAR10Y',2017,'2017-01-01');gc.collect()
for name,rows in [('accounts',all_results),('tail',tails),('annual',annual),('paired',paired)]:pd.DataFrame(rows).to_csv(OUT/(name+'.csv'),index=False)
