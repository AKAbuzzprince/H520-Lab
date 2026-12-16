import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc, os
OUT=Path('gain_interaction01');OUT.mkdir(exist_ok=True)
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
 def summarize(df,kind):
  q=df[df.kind==kind] if kind!='ALL_POOL' else df
  r=q.net5.dropna()
  return dict(events=len(q),observed=len(r),mean=float(r.mean()) if len(r) else None,win=float((r>0).mean()) if len(r) else None)
 def bootstrap(y,seed):
  yy=np.asarray(y,float);L=len(yy)
  if np.isfinite(yy).sum()<30:return [None,None]
  rng=np.random.default_rng(seed)
  ii=((rng.integers(0,L,size=(999,int(np.ceil(L/20))))[:,:,None]+np.arange(20))%L).reshape(999,-1)[:,:L]
  a0=yy[ii];den=np.isfinite(a0).sum(axis=1)
  b0=np.divide(np.nansum(a0,axis=1),den,out=np.full(999,np.nan),where=den>0)
  return list(map(float,np.nanquantile(b0,[.025,.975])))
 results=[];contrasts=[];records=[];all_daily=[]
 cases=[('CORE_C20',common&(g>0)&(g<3),20),('CORE_C0',common&(g>0)&(g<3),0),('ALL_C20',common,20),('ALL_C0',common,0)]
 for j,(name,raw,cool) in enumerate(cases):
  print('PROGRESS case '+str(j+1)+'/4 '+name,flush=True)
  st,cnt,fr,sr,info=select(name,{'cool':cool},raw_override=raw)
  if name=='CORE_C20':assert st==base
  if name=='ALL_C20':assert len(st)==368
  Q=E[cooled_current[ix,nn]].copy()
  Q['f_top']=Q.k.map(fr).eq(Q.n);Q['s_top']=Q.k.map(sr).eq(Q.n)
  Q['kind']=np.select([Q.f_top&Q.s_top,Q.f_top,Q.s_top],['STRICT','F_ONLY','S_ONLY'],default='OTHER')
  assert int((Q.kind=='STRICT').sum())==len(st)
  Q['variant']=name
  Q['pool_size']=Q.groupby('k').k.transform('size')
  Q['s_depth_valid']=[info.get((k,n),(0,0,False,0,0))[2] for k,n in zip(Q.k,Q.n)]
  Q[['variant','date','code','k','base','kind','pool_size','s_depth_valid','net5','sellable5']].to_csv(OUT/(name+'_events.csv.gz'),index=False,compression='gzip')
  for period,lo,hi in [('ALL',2017,2026),('2017-2020',2017,2020),('2021-2024',2021,2024),('2025-2026',2025,2026)]:
   R=Q[Q.year.between(lo,hi)&Q.mature5]
   for kind in ['ALL_POOL','STRICT','F_ONLY','S_ONLY','OTHER']:
    row=dict(variant=name,period=period,kind=kind,**summarize(R,kind));results.append(row)
   # On the same date, compare selected stock against remaining candidates.
   # STRICT with invalid shallow depth and singleton pools are separately visible.
   for kind in ['STRICT','F_ONLY','S_ONLY']:
    for outcome in ['net5','clip10']:
     T=R.copy()
     T['ret']=T.net5 if outcome=='net5' else T.net5.clip(-.1,.1)
     selected=T[T.kind==kind].groupby('k').ret.mean()
     others=T[T.kind!=kind].groupby('k').ret.mean()
     delta=(selected-others).dropna()
     grid=np.flatnonzero((D.year>=lo)&(D.year<=hi)&(np.arange(N)>=a)&(np.arange(N)+5<N))
     yy=delta.reindex(grid).to_numpy(float)
     ci=bootstrap(yy,52001+j) if period=='ALL' else [None,None]
     row=dict(variant=name,period=period,kind=kind,outcome=outcome,days=len(delta),mean=float(delta.mean()) if len(delta) else None,ci_lo=ci[0],ci_hi=ci[1]);contrasts.append(row)
     if period=='ALL' and kind=='STRICT' and outcome=='net5':
      for k,d in delta.items():all_daily.append(dict(variant=name,date=str(D[k].date()),delta=float(d)))
  P=Q[Q.kind=='STRICT']
  record=dict(variant=name,signals=len(st),raw=cnt['raw'],cooled=cnt['cooled'],invalid_depth=int((~P.s_depth_valid).sum()),singleton=int((P.pool_size==1).sum()))
  records.append(record)
  print('RANK_CASE '+json.dumps(record),flush=True)
  print('PROGRESS completed '+str(j+1)+'/4',flush=True)
 for name,rows in [('summary',results),('contrasts',contrasts),('cases',records),('daily',all_daily)]:pd.DataFrame(rows).to_csv(OUT/(name+'.csv'),index=False)
 for row in results:
  if row['kind'] in ('STRICT','ALL_POOL'):print('RANK_SUMMARY '+json.dumps(row,allow_nan=False),flush=True)
 for row in contrasts:
  if row['kind']=='STRICT' or row['period']=='ALL':print('RANK_CONTRAST '+json.dumps(row,allow_nan=False),flush=True)
 print('RANK_INTERACTION_COMPLETE '+json.dumps(dict(cases=len(records),events=len(E),baseline_signals=len(base))),flush=True)
print('PROTOCOL fixed 2x2 gain filter and cooldown; original rank rules; no optimization; conditional same-date mark returns; pointwise block intervals; same development data only',flush=True)
study('NEAR10Y',2017,'2017-01-01')
