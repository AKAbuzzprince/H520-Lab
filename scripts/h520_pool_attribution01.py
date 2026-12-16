import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc, os
OUT=Path('consensus_pool_attribution01');OUT.mkdir(exist_ok=True)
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

 # Each family contains equally weighted, predeclared parameter combinations.
 # Shared features in different windows use only trailing observations.
 pairs=[(4,20),(5,18),(5,20),(5,22),(6,20)]
 mv=np.zeros(x.shape,np.uint8);md=np.zeros(x.shape,np.uint8)
 for ff,ss in pairs:
  b0=(ma[ff]<ma[ss])&(x>ma[ff]);mv+=b0
  if (ff,ss)!=(5,20):md+=b0
 gv=np.zeros(x.shape,np.uint8);gd=np.zeros(x.shape,np.uint8)
 tv=np.zeros(x.shape,np.uint8);td=np.zeros(x.shape,np.uint8)
 vv=np.zeros(x.shape,np.uint8);vd=np.zeros(x.shape,np.uint8)
 for n0 in (4,5,6):
  z0=g if n0==5 else 100*(x/lag(x,n0)-1)
  for threshold in (2.5,3.,3.5):
   b0=(z0>0)&(z0<threshold);gv+=b0
   if n0!=5:gd+=b0
  del z0
 for n0 in (18,20,22):
  z0=turn if n0==20 else roll(t,n0)
  for threshold in (3.5,4.,4.5):
   b0=z0>=threshold;tv+=b0
   if n0!=20:td+=b0
  del z0
 for ff,ss in ((4,18),(5,20),(6,22)):
  z0=vr if (ff,ss)==(5,20) else roll(v,ff)/roll(v,ss)
  for threshold in (.7,.8,.9):
   b0=z0>=threshold;vv+=b0
   if (ff,ss)!=(5,20):vd+=b0
  del z0
 # FULL primary uses family-majority AND, not optimisation over 3645 strategies.
 # Joint majority is a stricter dependence check, not an alternate winner.
 pool_full=quality&(mv>=3)&(gv>=5)&(tv>=5)&(vv>=5)
 pool_ma=quality&(mv>=3)&(g>0)&(g<3)&(turn>=4)&(vr>=.8)
 pool_joint=quality&(mv.astype(np.uint16)*gv*tv*vv>3645/2)
 pool_drop=quality&(md>=3)&(gd>=4)&(td>=4)&(vd>=4)
 assert not np.any(pool_joint&~pool_full)
 # Factorial masks are generated on demand rather than holding all 16 full matrices.
 hard=[(ma[5]<ma[20])&(x>ma[5]),(g>0)&(g<3),(turn>=4),(vr>=.8)]
 soft=[mv>=3,gv>=5,tv>=5,vv>=5]
 assert np.array_equal(pool_full,quality&soft[0]&soft[1]&soft[2]&soft[3])
 assert np.array_equal(pool_ma,quality&soft[0]&hard[1]&hard[2]&hard[3])
 del mv,md,gv,gd,tv,td,vv,vd,b0,pool_joint,pool_drop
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







 # 2^4 complete factorial of frozen hard-vs-family-majority filters.
 # Include all combinations; no selection based on historical returns.
 import itertools
 factors=('M','G','T','V')
 names={bits:('BASE' if not any(bits) else ''.join(factors[i] for i,b in enumerate(bits) if b)) for bits in itertools.product((0,1),repeat=4)}
 streams={'BASE':consensus};bits_for={'BASE':(0,0,0,0)}
 stage_rows=[];factor_rows=[];interaction_rows=[]
 baseF=f_rank.copy();baseS=s_rank.copy()
 def mask_for(bits):
  mask=quality.copy()
  for i,b in enumerate(bits):mask &= (soft[i] if b else hard[i])
  return mask
 assert np.array_equal(mask_for((0,0,0,0)),pool_base)
 # Classify lost BASE signals in chronological stages. Reverse classifications
 # apply to newly selected variant signals, using BASE raw and cooled masks.
 def stage(name,raw,st,fr,sr):
  old=set(consensus.items());new=set(st.items())
  def category(k,n,rm,cm,ff,ss):
   if not rm[k,n]:return 'RAW_EXCLUDED'
   if not cm[k,n]:return 'COOLDOWN_EXCLUDED'
   if ff.get(k)!=n and ss.get(k)!=n:return 'BOTH_TOP_CHANGED'
   if ff.get(k)!=n:return 'F_TOP_CHANGED'
   if ss.get(k)!=n:return 'S_TOP_CHANGED'
   return 'UNEXPECTED'
  for k,n in sorted(old-new):
   why=category(k,n,raw,cooled_current,fr,sr)
   assert why!='UNEXPECTED'
   stage_rows.append(dict(variant=name,direction='BASE_LOST',date=str(D[k].date()),code=str(C[n]),reason=why))
  for k,n in sorted(new-old):
   why=category(k,n,pool_base,cooled_base,baseF,baseS)
   assert why!='UNEXPECTED'
   stage_rows.append(dict(variant=name,direction='VARIANT_ADDED',date=str(D[k].date()),code=str(C[n]),reason=why))
 for bits,name in names.items():
  if name=='BASE':continue
  raw=mask_for(bits);st,cnt,fr,sr,_=select(name,{},raw_override=raw,record_pool=True)
  streams[name]=st;bits_for[name]=bits
  stage(name,raw,st,fr,sr)
  print('ATTR_POOL '+json.dumps(dict(variant=name,signals=len(st),**cnt)),flush=True)
 # Same raw masks with different cooldown. Diagnostic only, not tuning.
 for root,bits in [('BASE',(0,0,0,0)),('MGTV',(1,1,1,1))]:
  for days in (15,25):
   name=f'{root}_COOL{days}';raw=mask_for(bits)
   st,cnt,fr,sr,_=select(name,{'cool':days},raw_override=raw,record_pool=True)
   streams[name]=st;bits_for[name]=bits;stage(name,raw,st,fr,sr)
   print('ATTR_POOL '+json.dumps(dict(variant=name,signals=len(st),**cnt)),flush=True)
 assert len(streams)==20
 prev_signals=pd.read_csv(findone('pool_ref','signals.csv'),dtype={'code':str})
 for here,there in [('BASE','BASE'),('M','MA_POOL'),('MGTV','FULL_POOL'),('MGTV_COOL15','FULL_COOL15'),('MGTV_COOL25','FULL_COOL25')]:
  Q=prev_signals[prev_signals.variant==there]
  expected0=set(zip(Q.date,Q.code))
  seen0={(str(D[k].date()),str(C[n])) for k,n in streams[here].items()}
  assert expected0==seen0,(here,there,len(expected0),len(seen0))
 B=set(consensus.items())
 for name,st in streams.items():
  U=set(st.items())
  agreement_rows.append(dict(variant=name,signals=len(U),common_base=len(U&B),added_vs_base=len(U-B),removed_vs_base=len(B-U),jaccard_base=len(U&B)/len(U|B) if U|B else 1.))
  for k,n0 in sorted(st.items()):vote_rows.append(dict(variant=name,date=str(D[k].date()),code=str(C[n0])))
 # Complete account replay, identical ADV/GAP and execution semantics.
 # Previous POOL-ROBUST paths are explicit parity controls.
 pool_parity=[]
 for scenario in SCENARIOS:
  for mode in ('FIX25','R25_ADV_GAP'):
   for execution in ('PARENT','SLIP25'):
    policy=EXEC['BASE']+(execution,);reftrades=None
    vals={};metrics={}
    for name,st in streams.items():
     v,A,T,_,_=run(scenario,mode,20000,policy,st)
     if name=='BASE':
      reftrades=T.copy()
      if execution=='PARENT':pn=pd.read_csv(findone('cap7_ref',f'{label}_20000_{scenario}_{mode}_nav.csv.gz'))
      else:pn=pd.read_csv(findone('exec_repair_ref',f'{label}_20000_{scenario}_{mode}_EXEC_REPAIR_SLIP25_nav.csv.gz'))
      assert list(pd.to_datetime(pn.date))==list(A.date)
      err=float(np.max(abs(pn.nav.to_numpy()-A.nav.to_numpy())))
      assert err<1e-5,(scenario,mode,execution,err)
      parity.append(err);v['parent_nav_error']=err
     prev_name={'BASE':'BASE','M':'MA_POOL','MGTV':'FULL_POOL','MGTV_COOL15':'FULL_COOL15','MGTV_COOL25':'FULL_COOL25'}.get(name)
     if prev_name:
      pn=pd.read_csv(findone('pool_ref',f'{label}_20000_{scenario}_{mode}_{execution}_{prev_name}_nav.csv.gz'))
      assert list(pd.to_datetime(pn.date))==list(A.date)
      err=float(np.max(abs(pn.nav.to_numpy()-A.nav.to_numpy())))
      assert err<1e-5,(scenario,mode,execution,name,err)
      pool_parity.append(err);v['pool_nav_error']=err
     v['signal_count']=len(st)
     save(v,A,T,execution,name,reftrades if name!='BASE' else None)
     log=np.log1p(T.pnl/T.pre_equity).to_numpy(float)
     poslog=np.sort(log[log>0])[::-1]
     if name in names.values():
      bits=bits_for[name];vals[bits]=float(np.log1p(v['total_return']))
      metrics[bits]=dict(log_return=vals[bits],mdd=v['mdd'],closed=v['closed'],mean_exposure=v['mean_exposure'],trim5_log=float(log.sum()-poslog[:5].sum()))
     for cohort,start,end in [('2017-2020','2017-01-01','2020-12-31'),('2021-2024','2021-01-01','2024-12-31'),('2025-2026','2025-01-01','2026-09-24')]:
      Q=A[(A.date>=start)&(A.date<=end)];before=A[A.date<start];initial=float(before.nav.iloc[-1]) if len(before) else 20000.
      if len(Q):
       z0=np.r_[initial,Q.nav.to_numpy(float)]
       event_pairs.append(dict(scenario=scenario,mode=mode,execution=execution,variant=name,cohort=cohort,return_pct=float(z0[-1]/initial-1),mdd=float((1-z0/np.maximum.accumulate(z0)).max()),mean_exposure=float(Q.exposure.mean())))
    assert len(vals)==16
    # Marginal effects averaged equally over all eight factorial backgrounds;
    # Shapley attribution of full-minus-base log return, not statistical causality.
    shap=[]
    for i,fac in enumerate(factors):
     diffs=[];phi=0.
     for bits in vals:
      if bits[i]:continue
      other=list(bits);other[i]=1;other=tuple(other);j=sum(bits)
      diff=vals[other]-vals[bits]
      diffs.append(diff);phi+=math.factorial(j)*math.factorial(3-j)/math.factorial(4)*diff
     shap.append(phi)
     one=tuple(int(j==i) for j in range(4));omit=tuple(int(j!=i) for j in range(4))
     factor_rows.append(dict(scenario=scenario,mode=mode,execution=execution,factor=fac,main_effect=float(np.mean(diffs)),min_effect=float(min(diffs)),max_effect=float(max(diffs)),positive_contexts=int(sum(d>0 for d in diffs)),base_to_single=vals[one]-vals[(0,0,0,0)],omit_to_full=vals[(1,1,1,1)]-vals[omit],shapley_log=phi))
    assert abs(sum(shap)-(vals[(1,1,1,1)]-vals[(0,0,0,0)]))<1e-10
    for i,j in itertools.combinations(range(4),2):
     dd=[]
     for bits in vals:
      if bits[i] or bits[j]:continue
      p0=list(bits);p0[i]=1;p1=list(bits);p1[j]=1;p2=p0.copy();p2[j]=1
      dd.append(vals[tuple(p2)]-vals[tuple(p0)]-vals[tuple(p1)]+vals[bits])
     interaction_rows.append(dict(scenario=scenario,mode=mode,execution=execution,factor_a=factors[i],factor_b=factors[j],mean_interaction=float(np.mean(dd)),min_interaction=float(min(dd)),max_interaction=float(max(dd))))
 assert len(pool_parity)==40
 print('ATTR_POOL_PARITY '+json.dumps(dict(count=len(pool_parity),max_error=max(pool_parity))),flush=True)
 # Print concise machine-readable attribution and stage aggregates to job logs,
 # so numerical results remain inspectable even if artifact downloads are unavailable.
 for row in factor_rows:print('ATTR_FACTOR '+json.dumps(row),flush=True)
 for row in interaction_rows:print('ATTR_INTERACTION '+json.dumps(row),flush=True)
 for row in agreement_rows:print('ATTR_OVERLAP '+json.dumps(row),flush=True)
 for row in pd.DataFrame(stage_rows).groupby(['variant','direction','reason']).size().reset_index(name='count').to_dict('records'):print('ATTR_STAGE '+json.dumps(row),flush=True)
 for row in pd.DataFrame(model_rows).groupby('variant')[['raw','cooled','base_raw','base_cooled','raw_intersection','cooled_intersection']].sum().reset_index().to_dict('records'):print('ATTR_POOL_AGG '+json.dumps(row),flush=True)
 pd.DataFrame(stage_rows).to_csv(OUT/'stage_attribution.csv',index=False)
 pd.DataFrame(factor_rows).to_csv(OUT/'factor_effects.csv',index=False)
 pd.DataFrame(interaction_rows).to_csv(OUT/'pair_interactions.csv',index=False)
 return
print('POOL_ATTRIBUTION_PROTOCOL '+json.dumps(dict(primary='complete 16-cell hard versus previous family-majority factorial, descriptive attribution only',controls='four cooldown variants; exact previous BASE, MA_POOL, FULL_POOL and FULL_COOL15/25 signal and NAV parity',attribution='average marginal log-return effects, four-factor Shapley, pair interaction averaged over remaining contexts; sequential lost/added signal attribution to raw, cooldown and F/S ranks',execution='two costs, two execution assumptions, FIX25 and ADV-GAP, 20k; frozen downstream parameters',limits='not causal, correlated repeated historical paths, order-dependent stage attribution, same development data, no winner selection or sealed data; no S25 change')),flush=True)
study('NEAR10Y',2017,'2017-01-01');gc.collect()
for name,rows in [('accounts',all_results),('tail',tails),('annual',annual),('signal_overlap',agreement_rows),('pool_daily',model_rows),('signals',vote_rows),('segments',event_pairs),('paired',paired)]:pd.DataFrame(rows).to_csv(OUT/(name+'.csv'),index=False)
assert len(all_results)==160 and len(parity)==8
print('POOL_ATTRIBUTION_COMPLETE '+json.dumps(dict(accounts=len(all_results),parent_parity=len(parity),max_parent_error=max(parity))),flush=True)
