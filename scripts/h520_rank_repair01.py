import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc, os
OUT=Path('consensus_rank_repair01');OUT.mkdir(exist_ok=True)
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
  last=np.full(len(C),-100);result={};f_rank={};s_rank={};rank_info={};counts=dict(raw=0,cooled=0,days=0,consensus=0)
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



 # Check each reconstructed component stream against the original frozen signal artifact.
 parent_all=frozen[frozen.period==label]
 for column,stream in [('F_top',f_rank),('S_top',s_rank)]:
  valid=parent_all[column].fillna('').astype(str).str.fullmatch(r'(sz[.]00[0-3]|sh[.]60[0135])[0-9]{3}')
  refset={(str(d),str(code)) for d,code in zip(parent_all.loc[valid,'date'],parent_all.loc[valid,column])}
  obsset={(str(D[k].date()),str(C[n])) for k,n in stream.items()}
  assert refset==obsset,(column,len(refset),len(obsset),list(refset-obsset)[:5],list(obsset-refset)[:5])
 consensus=base.copy()


 # Freeze rank-repair family before seeing any outcome. Only union of daily top picks
 # can be promoted. Preserve ALL original consensus dates, including inherited edge cases.
 policy=EXEC['BASE'];universe={};common={};ready={};native={};hist=[]
 streams={'F60':f_rank,'SHALLOW':s_rank,'CONSENSUS':consensus}
 for name,stream in streams.items():
  prev=[]
  for k,n in sorted(stream.items()):
   val=adv[k,n];h0=np.asarray(prev[-60:],float);h0=h0[np.isfinite(h0)]
   ok0=len(h0)>=20 and np.isfinite(val)
   native[name,k,n]=(float((np.sum(h0<val)+.5*np.sum(h0==val))/len(h0)) if ok0 else .5,ok0)
   prev.append(float(val))
 for k in sorted(set(f_rank)|set(s_rank)):
  ns=sorted(set(n for n in (f_rank.get(k),s_rank.get(k)) if n is not None))
  h0=np.asarray([v0 for day in hist[-60:] for v0 in day],float);h0=h0[np.isfinite(h0)]
  for n in ns:
   val=adv[k,n];key=(k,n);ok0=len(hist)>=20 and len(h0)>0 and np.isfinite(val)
   ready[key]=bool(ok0);common[key]=float((np.sum(h0<val)+.5*np.sum(h0==val))/len(h0)) if ok0 else .5
   universe[key]='C' if consensus.get(k)==n else 'F' if f_rank.get(k)==n else 'S'
  hist.append([float(adv[k,n]) for n in ns])
 assert len(universe)==len(f_rank)+len(s_rank)-len(consensus)
 repaired={'STRICT':consensus.copy()}
 for limit in (2,3,4):
  stream=consensus.copy()
  for k in sorted(set(f_rank)|set(s_rank)):
   if k in consensus:continue
   candidates=[]
   for n in set(nn for nn in (f_rank.get(k),s_rank.get(k)) if nn is not None):
    fr,sr,finite,nf,ns=rank_info[k,n]
    if fr>0 and sr>0 and finite and max(fr,sr)<=limit:candidates.append((max(fr,sr),n))
   candidates.sort()
   if candidates and (len(candidates)==1 or candidates[0][0]<candidates[1][0]):stream[k]=candidates[0][1]
  assert all(stream[k]==n for k,n in consensus.items())
  repaired[f'TOP{limit}']=stream
 for name,stream in repaired.items():
  agreement_rows.append(dict(variant=name,signals=len(stream),added=len(stream)-len(consensus)))
 for scenario in SCENARIOS:
  bps,delay,strict=SCENARIOS[scenario];cost_floor=bps/10000
  ev=[]
  for (k,n),src in sorted(universe.items()):
   e=k+1;cap=math.floor(c[k,n]*110+.50000001)/100
   qty=int(5000/(100*cap))*100 if np.isfinite(cap) and cap>0 else 0
   while qty and qty*cap+fee(qty*cap)>5000:qty-=100
   eligible=e<N and qty>0 and known[e,n] and s[e,n]==0 and (o[e,n]<=up[e,n]-.02+1e-8 if strict else o[e,n]<up[e,n]-1e-8) and o[e,n]<=cap+1e-8
   cohort='2017-2020' if D[k].year<=2020 else '2021-2024' if D[k].year<=2024 else '2025-2026'
   name={'C':'CONSENSUS','F':'F60','S':'SHALLOW'}[src]
   pnative,rnative=native[name,k,n]
   # ADV / turnover fraction approximates traded float value, not audited market cap.
   cap_proxy=adv[k,n]*100/turn[k,n] if turn[k,n]>0 else np.nan
   fr,sr,valid_depth,nf,ns=rank_info[k,n]
   eligible_rank=fr>0 and sr>0 and valid_depth
   worst=max(fr,sr) if eligible_rank else 0
   group='STRICT' if src=='C' else 'NEAR2' if worst==2 else 'NEAR3' if worst==3 else 'FAR' if worst>=4 else 'INELIGIBLE'
   row=dict(rank_group=group,f_rank=fr,s_rank=sr,depth_valid=valid_depth,f_pool=nf,s_pool=ns,scenario=scenario,k=k,signal_date=str(D[k].date()),code=str(C[n]),cohort=cohort,source=src,consensus=int(src=='C'),adv=float(adv[k,n]),p_common=common[k,n],common_ready=ready[k,n],p_native=pnative,native_ready=rnative,atr14=float(atrs[14][k,n]),turn20=float(turn[k,n]),gain5=float(g[k,n]),volume_ratio=float(vr[k,n]),log_float_proxy=float(np.log(cap_proxy)),log_price=float(np.log(c[k,n])),status='ENTRY_BLOCKED_OR_UNAFFORDABLE',net_return=None)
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
  covariates=['atr14','turn20','gain5','volume_ratio','log_float_proxy','log_price']
  # Group gradient, with all event dispositions preserved and common score.
  for cohort in ('ALL','2017-2020','2021-2024','2025-2026'):
   G=E if cohort=='ALL' else E[E.cohort==cohort]
   Q=G[(G.status=='CLOSED')&G.common_ready].dropna(subset=covariates+['net_return']).copy()
   Q=Q[np.isfinite(Q[covariates+['net_return']]).all(axis=1)]
   Q['band']=Q.rank_group.replace({'NEAR2':'NEAR','NEAR3':'NEAR'})
   for group,U in G.groupby('rank_group'):
    V=Q[Q.rank_group==group]
    for scoregroup,W in [('ALL',V),('LOW',V[V.p_common<.5]),('HIGH',V[V.p_common>.5])]:
     signal_rows.append(dict(scenario=scenario,cohort=cohort,rank_group=group,scoregroup=scoregroup,all_events=len(U),closed=int((U.status=='CLOSED').sum()),count=len(W),mean=float(W.net_return.mean()),median=float(W.net_return.median()),tail_rate=float((W.net_return>=.10).mean())))
   for model in ('CONTROLLED','CONTROLLED_TRIM'):
    V=Q.copy()
    # Ineligible names are reported separately, not assigned a fake low rank.
    V=V[V.band.isin(['STRICT','NEAR','FAR'])]
    if model=='CONTROLLED_TRIM':
     ix=[]
     for _,U in V.groupby('band'):ix.extend(U[U.net_return>0].nlargest(5,'net_return').index)
     V=V.drop(index=ix)
    if len(V)<30 or V.band.nunique()!=3:continue
    p0=V.p_common.to_numpy(float)-.5;near=(V.band=='NEAR').to_numpy(float);st=(V.band=='STRICT').to_numpy(float);S0=(V.source=='S').to_numpy(float)
    Y=pd.get_dummies(pd.to_datetime(V.signal_date).dt.year,drop_first=True,dtype=float).to_numpy()
    Z=V[covariates].to_numpy(float);sd=Z.std(axis=0);sd[sd==0]=1.
    X=np.column_stack([np.ones(len(V)),p0,near,near*p0,st,st*p0,S0,S0*p0,Y,(Z-Z.mean(axis=0))/sd])
    yy=V.net_return.to_numpy(float);w=1/V.groupby('k').k.transform('size').to_numpy(float)
    X=X*np.sqrt(w[:,None]);yy=yy*np.sqrt(w)
    rank=int(np.linalg.matrix_rank(X));dim=X.shape[1]
    if rank!=dim:
     pair_rows.append(dict(scenario=scenario,cohort=cohort,model=model,status='RANK_DEFICIENT',count=len(V),rank=rank,dim=dim));continue
    contrast=lambda b:np.array([b[3],b[5]-b[3],b[5],b[1],b[1]+b[3],b[1]+b[5]])
    point=contrast(np.linalg.lstsq(X,yy,rcond=None)[0])
    kk=V.k.to_numpy(int);lo=int(kk.min());length=int(kk.max())-lo+1
    XX=np.zeros((length,dim,dim));XY=np.zeros((length,dim))
    np.add.at(XX,kk-lo,X[:,:,None]*X[:,None,:]);np.add.at(XY,kk-lo,X*yy[:,None])
    rng=np.random.default_rng(5201621);boot=[]
    for j0 in range(499):
     starts=rng.integers(0,length,size=math.ceil(length/60));ids=((starts[:,None]+np.arange(60))%length).ravel()[:length]
     cc=np.bincount(ids,minlength=length);xx=np.tensordot(cc,XX,axes=1);xy=cc@XY
     if np.linalg.matrix_rank(xx)==dim:boot.append(contrast(np.linalg.lstsq(xx,xy,rcond=None)[0]))
    ci=np.quantile(np.asarray(boot),[.025,.975],axis=0) if len(boot)>=100 else np.full((2,6),np.nan)
    for j0,name in enumerate(('NEAR_minus_FAR','STRICT_minus_NEAR','STRICT_minus_FAR','FAR_slope','NEAR_slope','STRICT_slope')):
     pair_rows.append(dict(scenario=scenario,cohort=cohort,model=model,status='OK',count=len(V),rank=rank,dim=dim,contrast=name,estimate=float(point[j0]),ci_lo=float(ci[0,j0]),ci_hi=float(ci[1,j0]),valid_boot=len(boot)))
  # Main repair candidate TOP3. TOP2/TOP4 are frozen boundary checks, never a grid search.
  for mode in MODES:
   for name,stream in repaired.items():
    v,A,T,_,_=run(scenario,mode,20000,policy,stream)
    if name=='STRICT':
     parentnav=pd.read_csv(findone('cap7_ref',f'{label}_20000_{scenario}_{mode}_nav.csv.gz'))
     assert list(pd.to_datetime(parentnav.date))==list(A.date)
     err=float(np.max(abs(parentnav.nav.to_numpy()-A.nav.to_numpy())))
     assert err<1e-5,(scenario,mode,err)
     parity.append(err);v['parent_nav_error']=err
    v['signal_count']=len(stream);v['added_signals']=len(stream)-len(consensus)
    save(v,A,T,'RANK_REPAIR',name)
    for group,start,end in [('2017-2020','2017-01-01','2020-12-31'),('2021-2024','2021-01-01','2024-12-31'),('2025-2026','2025-01-01','2026-09-24')]:
     Q=A[(A.date>=start)&(A.date<=end)];before=A[A.date<start];initial=float(before.nav.iloc[-1]) if len(before) else 20000.
     if len(Q):
      vv=np.r_[initial,Q.nav.to_numpy(float)]
      event_pairs.append(dict(scenario=scenario,mode=mode,variant=name,cohort=group,return_pct=float(vv[-1]/initial-1),mdd=float((1-vv/np.maximum.accumulate(vv)).max()),mean_exposure=float(Q.exposure.mean())))
 return
print('RANK_REPAIR_PROTOCOL '+json.dumps(dict(primary='TOP3 frozen repair vs original STRICT; TOP2 and TOP4 sensitivity only, never select best',selection='keep all original consensus; on nonconsensus days only consider union of original F/S top picks with finite SHALLOW depth and eligibility in both rankings; minimum worst rank, ties abstain',diagnostic='rank bands 1,2,3,>=4,ineligible; pooled near rank2-3 vs far and strict; common prior 60 signal-day ADV; covariates unchanged; 499 date-block draws; top5 per band trim',execution='native ADV on each policy signal stream, unchanged GAP and exit, 20000 accounts, two cost scenarios',cohorts='nonoverlapping calendar segments of full-path NAV, not independent restarted accounts',limits='same historical research set, correlated events, rank groups selected, no true PIT float cap, no sealed data, no parameter search; expansion can raise opportunity and tail risk')),flush=True)
study('NEAR10Y',2017,'2017-01-01');gc.collect()
for name,rows in [('accounts',all_results),('tail',tails),('annual',annual),('events',event_rows),('rank_bins',signal_rows),('rank_interactions',pair_rows),('stream_counts',agreement_rows),('segments',event_pairs)]:pd.DataFrame(rows).to_csv(OUT/(name+'.csv'),index=False)
assert len(all_results)==24 and len(parity)==6
print('RANK_REPAIR_COMPLETE '+json.dumps(dict(accounts=len(all_results),parent_parity=len(parity),max_parent_error=max(parity),event_rows=len(event_rows),contrasts=len(pair_rows))),flush=True)
