import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc, os
OUT=Path('consensus_mechanism01');OUT.mkdir(exist_ok=True)
def findone(root,name):
 p=list(Path(root).rglob(name));assert len(p)==1,(root,name,p);return p[0]
def read(n,t):
 return pd.read_csv(findone(f'fs{n}',t+'.csv')).query("period=='FULL'")
MA=findone('MA','dev.parquet')
assert hashlib.file_digest(open(MA,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
all_results=[];year_rows=[];signal_rows=[];event_rows=[];pair_rows=[]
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


 print('PROGRESS data and features ready '+str(N-a)+' sessions',flush=True)
 common=quality&(ma[5]<ma[20])&(x>ma[5])&(turn>=4)&(vr>=.8)&np.isfinite(g)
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
   if (k-a)%250==0:print('PROGRESS rank '+key+' '+str(k-a)+'/'+str(N-a),flush=True)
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

 # Link to independent prior event output, with parity on full raw membership.
 E=pd.read_csv(findone('event_ref','events.csv.gz'),dtype={'code':str})
 E['date']=pd.to_datetime(E.date)
 E['n']=pd.Index(C).get_indexer(E.code)
 assert (E.n>=0).all() and np.array_equal(D[E.k].values,E.date.values)
 ix=E.k.to_numpy(int);nn=E.n.to_numpy(int)
 assert common[ix,nn].all() and len(E)==int(common[a:].sum())
 assert not E.duplicated(['k','code']).any()
 assert E.base.sum()==13580 and np.array_equal(E.base.to_numpy(bool),((g[ix,nn]>0)&(g[ix,nn]<3)))
 print('PROGRESS event parity passed '+str(len(E)),flush=True)

 # Frozen BASE pool only. All permutations and deletions are diagnostics, never signals.
 # Reconstruct full eligibility sets and preserve parent tie-breaking exactly.
 def rank(k,b):
  if not len(b):return [],[],[]
  q=b[turn[k,b]>=np.quantile(turn[k,b],BASE['turn_q'])]
  q=q[np.isfinite(rooms[60][k,q])]
  if len(q):q=q[rooms[60][k,q]<np.quantile(rooms[60][k,q],BASE['room_q'])]
  depth={}
  for n0 in b:
   depth[n0]=np.inf
   if streak[k,n0]>=61:
    peak=k-35+np.argmax(x[k-35:k-10+1,n0])
    depth[n0]=1-np.min(x[peak+1:k-5+1,n0])/x[peak,n0]
  def order(pool,score):return sorted(pool,key=lambda n0:(score(n0),-turn[k,n0],-adv[k,n0],n0))
  F=order(q,lambda n0:-atrs[14][k,n0]);S=order(b,depth.get)
  # S permutation preserves the set of candidates with valid depths, unless none valid.
  valid=[n0 for n0 in S if np.isfinite(depth[n0])]
  return F,S,valid if valid else S
 R=E[cooled_base[ix,nn]].copy()
 assert len(R)==8835
 R['ret']=R.net5
 returns={(int(k),int(n0)):float(v0) for k,n0,v0 in zip(R.k,R.n,R.ret)}
 def ret(k,n0):return returns.get((k,n0),np.nan)
 def delta(k,n0,b,clipped=False):
  y=np.array([ret(k,j) for j in b if j!=n0],float);v0=ret(k,n0)
  if not np.isfinite(v0) or not np.isfinite(y).any():return np.nan
  if clipped:v0=np.clip(v0,-.1,.1);y=np.clip(y,-.1,.1)
  return float(v0-np.nanmean(y))
 daydata={};delrows=[];observed_rows=[]
 for k in range(a,N):
  if (k-a)%250==0:print('PROGRESS reconstruct/delete '+str(k-a)+'/'+str(N-a),flush=True)
  b=np.flatnonzero(cooled_base[k]);F,S,Svalid=rank(k,b)
  assert (F[0] if F else None)==f_rank.get(k) and (S[0] if S else None)==s_rank.get(k)
  if not F or not S:continue
  f0,s0=F[0],S[0];winner=f0 if f0==s0 else None
  daydata[k]=(b,F,Svalid,f0,s0,winner)
  if winner is not None:
   assert base[k]==winner
   d0=delta(k,winner,b);dc=delta(k,winner,b,True)
   observed_rows.append(dict(k=k,date=str(D[k].date()),code=str(C[winner]),pool=len(b),f_eligible=len(F),delta=d0,clip_delta=dc,ret=ret(k,winner)))
  # Exhaustive removal of one candidate, AFTER cooling; not re-running prior history.
  # Separate removal of the winner from irrelevant-competitor deletion.
  for removed in b:
   bb=b[b!=removed];FF,SS,_=rank(k,bb)
   new=FF[0] if FF and SS and FF[0]==SS[0] else None
   delrows.append(dict(k=k,date=str(D[k].date()),original=None if winner is None else str(C[winner]),removed=str(C[removed]),removed_winner=bool(winner==removed),new=None if new is None else str(C[new]),same=bool(winner is not None and winner==new),new_signal=bool(winner is None and new is not None)))
 O=pd.DataFrame(observed_rows);Z=pd.DataFrame(delrows)
 assert len(O)==354 and O.delta.notna().sum()==352
 assert abs(O.delta.mean()-.01758609212355922)<1e-9
 print('PROGRESS baseline parity '+str(len(O))+' signals, '+str(len(Z))+' single deletions',flush=True)
 # Fixed-date random selection: choose uniformly from observed-return candidates
 # on the original strict dates. Conditioning on observed marks is explicit.
 # Report both full pool and F-eligible & S-valid intersection; the latter may
 # have only one possible stock, hence report size and nontrivial subset.
 rng=np.random.default_rng(52001);B=999
 fixed=[];draws=[]
 for name in ['POOL','FEASIBLE_INTERSECTION']:
  for nontrivial in [False,True]:
   daily=[];real=[];sizes=[]
   for k in O.k:
    b,F,Svalid,f0,s0,winner=daydata[k]
    cand=list(b) if name=='POOL' else sorted(set(F)&set(Svalid))
    cand=[n0 for n0 in cand if np.isfinite(delta(k,n0,b))]
    d0=delta(k,winner,b)
    if not np.isfinite(d0) or not cand or (nontrivial and len(cand)<2):continue
    assert winner in cand
    daily.append(np.array([delta(k,n0,b) for n0 in cand]))
    real.append(d0);sizes.append(len(cand))
   if not daily:continue
   null=np.mean(np.column_stack([v0[rng.integers(len(v0),size=B)] for v0 in daily]),axis=1)
   obs=float(np.mean(real))
   row=dict(test=name,nontrivial_only=nontrivial,days=len(real),mean_choices=float(np.mean(sizes)),singleton_days=int(np.sum(np.array(sizes)==1)),observed=obs,null_mean=float(null.mean()),null_lo=float(np.quantile(null,.025)),null_hi=float(np.quantile(null,.975)),p_upper=float((1+np.sum(null>=obs))/(B+1)))
   fixed.append(row);print('CONS_FIXED '+json.dumps(row),flush=True)
   for j,v0 in enumerate(null):draws.append(dict(test=name,nontrivial_only=nontrivial,rep=j,mean_delta=float(v0)))
 # All-day random ranking: retain actual F or S ordering on one side; shuffle
 # the other within the eligible set. Also shuffle both. Outcome availability
 # does not affect whether a simulated agreement occurs.
 nullrows=[]
 for j,mode in enumerate(['RANDOM_S','RANDOM_F','RANDOM_BOTH']):
  print('PROGRESS rank permutation '+str(j+1)+'/3 '+mode,flush=True)
  counts=np.zeros(B,int);obs_counts=np.zeros(B,int);sums=np.zeros(B);csums=np.zeros(B)
  expected=0.
  for k,(b,F,Svalid,f0,s0,winner) in daydata.items():
   fs=np.array(F,int);ss=np.array(Svalid,int)
   if mode=='RANDOM_S':
    u=np.full(B,f0);v0=ss[rng.integers(len(ss),size=B)];expected+=float(f0 in Svalid)/len(ss)
   elif mode=='RANDOM_F':
    u=fs[rng.integers(len(fs),size=B)];v0=np.full(B,s0);expected+=float(s0 in F)/len(fs)
   else:
    u=fs[rng.integers(len(fs),size=B)];v0=ss[rng.integers(len(ss),size=B)];expected+=len(set(F)&set(Svalid))/(len(fs)*len(ss))
   eq=u==v0;counts+=eq
   for n0 in np.unique(u[eq]):
    d0=delta(k,int(n0),b);dc=delta(k,int(n0),b,True);hit=eq&(u==n0)
    if np.isfinite(d0):obs_counts+=hit;sums[hit]+=d0;csums[hit]+=dc
  means=np.divide(sums,obs_counts,out=np.full(B,np.nan),where=obs_counts>0)
  clips=np.divide(csums,obs_counts,out=np.full(B,np.nan),where=obs_counts>0)
  row=dict(test=mode,reps=B,expected_signals=expected,mean_signals=float(counts.mean()),signals_lo=float(np.quantile(counts,.025)),signals_hi=float(np.quantile(counts,.975)),mean_delta=float(np.nanmean(means)),delta_lo=float(np.nanquantile(means,.025)),delta_hi=float(np.nanquantile(means,.975)),mean_clip=float(np.nanmean(clips)),p_delta_upper=float((1+np.sum(means>=O.delta.mean()))/(B+1)),p_count_upper=float((1+np.sum(counts>=len(O)))/(B+1)))
  print('CONS_RANK '+json.dumps(row),flush=True)
  for rep in range(B):nullrows.append(dict(test=mode,rep=rep,signals=int(counts[rep]),observed=int(obs_counts[rep]),mean_delta=means[rep],mean_clip=clips[rep]))
 # Equal-date survival under one uniformly chosen nonwinner deletion.
 W=Z[Z.original.notna()&~Z.removed_winner]
 survival=W.groupby('k').same.mean()
 change=Z[Z.original.isna()].groupby('k').new_signal.mean()
 stats=dict(strict_dates=len(O),nonwinner_deletions=len(W),eligible_dates=len(survival),equal_day_survival=float(survival.mean()),all_deletions_survive=int((survival==1).sum()),any_deletion_survives=int((survival>0).sum()),no_signal_dates_with_rank_sets=len(change),equal_day_new_signal=float(change.mean()))
 print('CONS_DELETE '+json.dumps(stats),flush=True)
 J=O.merge(survival.rename('survival'),left_on='k',right_index=True,how='left')
 # Stability cohorts fixed at all vs not-all surviving; no new selection rule.
 for key,Q in [('ALL_SURVIVE',J[J.survival==1]),('NOT_ALL_SURVIVE',J[J.survival<1])]:
  row=dict(group=key,signals=len(Q),observed=int(Q.delta.notna().sum()),mean_delta=float(Q.delta.mean()) if Q.delta.notna().any() else None,mean_clip=float(Q.clip_delta.mean()) if Q.clip_delta.notna().any() else None)
  print('CONS_STABILITY '+json.dumps(row),flush=True)
 for name,tab in [('observed',O),('deletions',Z),('fixed_null',pd.DataFrame(draws)),('rank_null',pd.DataFrame(nullrows)),('stability',J)]:
  tab.to_csv(OUT/(name+'.csv.gz'),index=False,compression='gzip')
 print('CONSENSUS_MECHANISM_COMPLETE '+json.dumps(dict(baseline_signals=len(O),observed=int(O.delta.notna().sum()),deletions=len(Z),permutation_reps=B,eligible_rank_dates=len(daydata))),flush=True)
print('PROTOCOL fixed original candidate pool and cooling; fixed-date full-pool and feasible-intersection placebos, all-day rank permutations, exhaustive one-candidate deletion conditional on original cooling; no parameter selection; event returns only, no new live signal; nulls are descriptive and conditional on historical universe; rank-placebo dates differ; same development sample; no S25 change',flush=True)
study('NEAR10Y',2017,'2017-01-01')
