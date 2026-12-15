import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc
OUT=Path('consensus_gate');OUT.mkdir(exist_ok=True)
def findone(root,name):
 p=list(Path(root).rglob(name));assert len(p)==1,(root,name,p);return p[0]
def read(n,t):
 return pd.read_csv(findone(f'fs{n}',t+'.csv')).query("period=='FULL'")
MA=findone('MA','dev.parquet')
assert hashlib.file_digest(open(MA,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
B=pd.read_csv(findone('base','events.csv.gz'),compression='gzip',usecols=['date','code','N_drawdown']).set_index(['date','code']).N_drawdown.to_dict()
all_results=[];year_rows=[];signal_rows=[];random_results=[]
reference=pd.read_csv(findone('consensus_ref','accounts.csv'))
SEED=5201503;DRAWS=200
panel=read(1,'fs_signal_panel').set_index('date')
nav=read(2,'nav')
def roll(x,n,func='mean'):
 return getattr(pd.DataFrame(x).rolling(n),func)().values
def lag(x,n=1):
 a=np.roll(x,n,axis=0);a[:n]=np.nan;return a
cost_floor=.005
def fee(x,s=0):
 return max(cost_floor*x,max(5,.0003*x)+x*(.00051+.0005*s))
def study(label,y,start):
 global cost_floor
 recent=label=='RECENT'
 df=duckdb.sql(f"""select * from '{MA}' where d between '{y-1}-09-01' and '2026-09-24' """).df()
 i,D=pd.factorize(df.d,sort=True);j,C=pd.factorize(df.code,sort=True)
 N=len(D);a=np.searchsorted(D,pd.Timestamp(start))
 assert not df.duplicated(['code','d']).any()
 def m(k):
  x=np.full((N,len(C)),np.nan);x[i,j]=df[k];return x
 o,h,l,c,p,v,t,u,z,s,f=map(m,'op hi lo cl pc vol tr amt ts st fac'.split())
 del df,i,j
 good=(z==1)&(o>0)&(c>0)&(p>0)&(h>=np.maximum(o,c))&(l<=np.minimum(o,c))&(l>0)&(v>0)&(u>0)&(t>=0)&(t<=100)&(f>0)
 x=np.where(good,c*f,np.nan);prev=lag(x)
 br=(abs(p*f/prev-1)>.005)&good&(lag(z)==1)
 ok=good&(s==0)
 ma=roll(x,5);g=100*(x/lag(x,5)-1)
 tr=roll(t,20);amt=roll(u,20)
 raw=ok&(roll((good&~br)*1.,21)==1)&(ma<roll(x,20))&(g>0)&(g<3)&(x>ma)&(tr>=4)&(roll(v,5)/roll(v,20)>=.8)
 atr=roll(np.maximum((h-l)*f,np.maximum(abs(h*f-prev),abs(l*f-prev))),14)/x
 room=lag(roll(np.where(good&np.isfinite(prev)&~br&(t>0),h*f,np.nan),60,'max'))/x-1
 clean=ok&~br&np.isfinite(prev)&(t>0)
 del ma,g,h,l,v,t,u,br,prev
 last=np.full(len(C),-100);ranks={};stats=np.zeros(8,int);agree_count=0;both_count=0
 for k in range(a,N):
  d=str(D[k].date());r=np.flatnonzero(raw[k]);b=r[k-last[r]>=20];last[b]=k
  if k<N-1 and not len(b):stats[0]+=len(r)
  if not len(b):ranks[k]=([],[]);continue
  q=b[tr[k,b]>=np.median(tr[k,b])];q=q[np.isfinite(room[k,q])]
  if len(q):q=q[room[k,q]<np.median(room[k,q])]
  Dd={}
  for m0 in b:
   key=(d,C[m0]);Dd[m0]=np.inf
   present=clean[k-60:k+1,m0].all()
   if present != (key in B):print("mask difference",key,present)
   if present:
    peak=k-35+np.argmax(x[k-35:k-9,m0]);Dd[m0]=1-np.min(x[peak+1:k-4,m0])/x[peak,m0]
    stats[7]+=int(not abs(B.get(key,np.nan)-Dd[m0])<1e-8)
  def order(b,score):return sorted(b,key=lambda n:(score(n),-tr[k,n],-amt[k,n],n))
  F=order(q,lambda n:-atr[k,n]);S=order(b,Dd.get);ranks[k]=(F,S)
  agree=bool(F and S and F[0]==S[0]);agree_count+=int(agree);both_count+=int(bool(F and S))
  signal_rows.append({'period':label,'date':d,'n_B02':len(b),'n_F':len(F),'F_top':C[F[0]] if F else '', 'S_top':C[S[0]] if S else '', 'consensus':agree,'next_session_in_sample':k<N-1})
  if k<N-1:
   stats[:5]+=[len(r),len(b),len(F),1,bool(F)]
   if recent:
    stats[5]+=int(d not in panel.index or panel.loc[d,'s_code']!=C[S[0]])
    stats[6]+=int(bool(F) and (d not in panel.index or panel.loc[d,'f_code']!=C[F[0]]))
 print('LONG_UNIVERSE '+json.dumps({'period':label,'start':str(D[a].date()),'end':str(D[-1].date()),'sessions':int(N-a),'codes':len(C),'raw_cooled_F60_B02dates_Fdates_Smismatch_Fmismatch_maskmismatch':stats.tolist()}),flush=True)
 up=np.floor(p*110+.50000001)/100;dn=np.floor(p*np.where((s==1)&(D.values[:,None]<np.datetime64('2026-07-06')),95,90)+.50000001)/100
 known=(z==1)&(o>0)&(p>0)&(f>0)&np.isin(s,[0,1])
 def run(mode,bps,seed=20000,gate=None,draw_id=None):
  global cost_floor
  cost_floor=bps/10000
  delay=False;strict=False
  random_mode=mode in ('RANDOM_F','RANDOM_S')
  solo=mode in ('F_solo','S_solo','F_top','S_top','consensus') or random_mode
  cash=np.array([float(seed),0.]) if solo else np.ones(2)*seed/2
  pos=[None,None];orders=[None,None];rows=[];fills=[];fees=0.;buys=0;planned=0;blocked=0;unaffordable=0;signal_while_held=0
  for k in range(a,N):
   value=np.zeros(2);held=['','']
   for b in range(2):
    if orders[b]:
     n,qty,cap=orders[b];orders[b]=None
     if known[k,n] and s[k,n]==0 and o[k,n]<up[k,n]-1e-8-.01*strict and o[k,n]<=cap+1e-8:
      cost=qty*o[k,n];paid=cost+fee(cost);cash[b]-=paid;fees+=fee(cost);buys+=1
      pos[b]=[n,qty,k,o[k,n]*f[k,n],paid,False,cost]
     else:blocked+=1
    if not pos[b]:continue
    n,qty,e,px,paid,pending,mark=pos[b];held[b]=C[n]
    sell=None
    if k>e and (pending or s[k,n]==1) and known[k,n] and o[k,n]>dn[k,n]+1e-8+.01*strict:sell=o[k,n]*f[k,n]
    if np.isfinite(x[k,n]):mark=x[k,n]/px*qty*o[e,n]
    if sell is None and k>=e+4 and not delay and good[k,n] and c[k,n]>dn[k,n]+1e-8+.01*strict:sell=x[k,n]
    if sell is not None:
     proceeds=qty*o[e,n]*sell/px;net=proceeds-fee(proceeds,1);fees+=fee(proceeds,1)
     cash[b]+=net;fills.append([b,C[n],e,k,qty,paid,net,net-paid]);pos[b]=None
    else:
     value[b]=mark;pos[b][6]=mark;pos[b][5]=pending or k>=e+4 or (ok[k,n] and x[k,n]/px-1<=-.08) or s[k,n]==1
   E=cash+value;total=sum(E);delta=0
   if mode=='bal' and k<N-1 and None in pos:
    delta=np.clip((E[1]-E[0])/2,-cash[0],cash[1]);cash+=np.array([delta,-delta]);E=cash+value
   assert min(cash)>-1e-6 and abs(sum(E)-total)<1e-6
   rows.append([D[k],total,*E,*held,delta,sum(value)/total])
   if k==N-1:break
   F,S=ranks[k]
   if solo:
    if random_mode:choices=((F[:1] if mode=='RANDOM_F' else S[:1]) if k in gate else [],[])
    elif mode=='consensus': choices=([F[0]] if F and S and F[0]==S[0] else [],[])
    elif mode=='F_solo':choices=(F,[])
    elif mode=='S_solo':choices=(S,[])
    elif mode=='F_top':choices=(F[:1],[])
    else:choices=(S[:1],[])
   else:choices=(F,S)
   for b in range(2):
    if pos[b]:
     signal_while_held+=int(bool(choices[b]));continue
    budget=min(E[b],10000 if mode=='fixed' else E[b])
    for n in choices[b]:
     cap=math.floor(c[k,n]*110+.50000001)/100;qty=int(budget/(100*cap))*100
     while qty and qty*cap+fee(qty*cap)>budget:qty-=100
     if qty:orders[b]=(n,qty,cap);planned+=1;break
    if choices[b] and orders[b] is None:unaffordable+=1
  A=pd.DataFrame(rows,columns='date nav F S Fcode Scode transfer exposure'.split());T=pd.DataFrame(fills,columns='b code entry exit qty paid net pnl'.split())
  assert abs(total-seed-T.pnl.sum()-sum(w[6]-w[4] for w in pos if w))<1e-5
  name=f'{label}_{mode}_{bps}'
  if not random_mode:
   A.to_csv(OUT/(name+'_nav.csv'),index=False);T.to_csv(OUT/(name+'_trades.csv'),index=False)
  a_nav=np.r_[float(seed),A.nav.to_numpy(float)]
  dd=1-a_nav/np.maximum.accumulate(a_nav)
  r=a_nav[1:]/a_nav[:-1]-1
  years=max((pd.Timestamp(D[-1])-pd.Timestamp(D[a])).days/365.2425,1/365.2425)
  cagr=(float(total)/seed)**(1/years)-1
  mdd=float(dd.max())
  result={'period':label,'start':str(D[a].date()),'end':str(D[-1].date()),'sessions':int(N-a),'mode':mode,'bps':bps,'initial':seed,'final':float(total),'return':float(total/seed-1),'cagr':float(cagr),'mdd':mdd,'calmar':float(cagr/mdd) if mdd else None,'annualized_daily_vol':float(np.std(r,ddof=1)*np.sqrt(252)),'mean_exposure':float(A.exposure.mean()),'buys':buys,'closed':len(T),'open':sum(w is not None for w in pos),'fees':float(fees),'win_rate':float((T.pnl>0).mean()) if len(T) else None,'min_equity':float(a_nav.min()),'transfer_abs':float(abs(A.transfer).sum())}
  trade_r=T.pnl/T.paid
  gains=float(T.loc[T.pnl>0,'pnl'].sum());loss=-float(T.loc[T.pnl<0,'pnl'].sum())
  result.update(mean_trade_net=float(trade_r.mean()) if len(T) else None,median_trade_net=float(trade_r.median()) if len(T) else None,trade_sd=float(trade_r.std(ddof=1)) if len(T)>1 else None,trade_loss8=float((trade_r<=-.08).mean()) if len(T) else None,trade_gain10=float((trade_r>=.10).mean()) if len(T) else None,profit_factor=gains/loss if loss>0 else None,planned=planned,blocked=blocked,unaffordable=unaffordable,signal_while_held=signal_while_held,agreement_days=int(agree_count),both_signal_days=int(both_count))
  assert planned==buys+blocked
  prior=A[A.date.dt.year<2025];prior_nav=np.r_[float(seed),prior.nav.to_numpy(float)]
  result.update(pre2025_return=float(prior_nav[-1]/seed-1) if len(prior) else None,pre2025_mdd=float((1-prior_nav/np.maximum.accumulate(prior_nav)).max()) if len(prior) else None,draw=draw_id,gate_days=len(gate) if random_mode else int(sum(bool(F and S and F[0]==S[0]) for k,(F,S) in ranks.items() if k<N-1)))
  if random_mode:
   random_results.append(result);return result
  ref=reference[(reference.period==label)&(reference['mode']==mode)&(reference.bps==bps)]
  assert len(ref)==1 and abs(float(ref.iloc[0]['final'])-float(total))<1e-5 and abs(float(ref.iloc[0]['mdd'])-mdd)<1e-10,(label,mode,bps,result)
  result['parent_parity']=True
  if recent and not solo:
   ref=nav[(nav.bps==bps)&(nav.arm==dict(fixed='FIXED_MIX',ind='INDEPENDENT_COMPOUND',bal='BALANCED_COMPOUND')[mode])].nav.to_numpy()
   assert len(ref)==len(A),(len(ref),len(A))
   err=float(abs(A.nav.to_numpy()-ref).max())
   result['recent_nav_max_abs_error']=err
   assert err<.01,(name,err)
  if label=='NEAR10Y' and mode=='bal' and bps==50:
   assert abs(result['return']-(-.9375))<.0001,(name,result['return'])
  for y,g in A.groupby(A.date.dt.year):
   prev=A[A.date<g.date.iloc[0]]
   base=float(prev.nav.iloc[-1]) if len(prev) else float(seed)
   year_rows.append({'period':label,'mode':mode,'bps':bps,'year':int(y),'start_nav':base,'end_nav':float(g.nav.iloc[-1]),'return':float(g.nav.iloc[-1]/base-1)})
  print('LONG_ACCOUNT '+json.dumps(result,allow_nan=False),flush=True)
  all_results.append(result)
 # One primary 50bp experiment. Random schedules are offline conditional benchmarks,
 # not executable calendar-advance policies. No outcome or affordability selection.
 run('consensus',50)
 groups={}
 for k,(F,S) in ranks.items():
  if k>=N-1 or not F or not S:continue
  row=next(r for r in signal_rows[::-1] if r['period']==label and r['date']==str(D[k].date()))
  n=row['n_B02'];g=(D[k].year,0 if n<=4 else (1 if n<=8 else 2))
  groups.setdefault(g,[]).append(k)
 actual_gate={k for k,(F,S) in ranks.items() if k<N-1 and F and S and F[0]==S[0]}
 counts={g:sum(k in actual_gate for k in ks) for g,ks in groups.items()}
 assert sum(counts.values())==len(actual_gate)
 rng=np.random.default_rng(SEED)
 for draw in range(DRAWS):
  gate=set()
  for g,ks in sorted(groups.items()):
   gate.update(int(i) for i in rng.choice(ks,counts[g],replace=False))
  assert len(gate)==len(actual_gate)
  for mode in ('RANDOM_F','RANDOM_S'):run(mode,50,gate=gate,draw_id=draw)
  if (draw+1)%50==0:print('GATE_PROGRESS '+json.dumps({'period':label,'draws':draw+1}),flush=True)
 ref=all_results[-1]
 for mode in ('RANDOM_F','RANDOM_S'):
  v=pd.DataFrame([r for r in random_results if r['period']==label and r['mode']==mode])
  z={'period':label,'mode':mode,'draws':len(v),'joint_dates':sum(map(len,groups.values())),'gate_days':len(actual_gate),'strata':len(groups),'consensus_return':ref['return'],'consensus_mdd':ref['mdd'],'consensus_closed':ref['closed'],'consensus_exposure':ref['mean_exposure']}
  for key in ('return','mdd','closed','mean_exposure','fees','mean_trade_net','pre2025_return','pre2025_mdd'):
   q=v[key].dropna().to_numpy(float)
   if len(q):
    z[key+'_quantiles']=[float(x) for x in np.quantile(q,[.025,.5,.975])]
    z[key+'_consensus_percentile']=float(np.mean(q<ref[key]))
  print('GATE_RESULT '+json.dumps(z,allow_nan=False),flush=True)
 # Matched index benchmark, buy-and-hold first close to last close (gross, no fees).
 p_ix=findone('MA','ix.parquet')
 z=duckdb.sql(f"""select baostock_code,trade_date,close from '{p_ix}' where trade_date between '{str(D[a].date())}' and '{str(D[-1].date())}' and baostock_code in ('sh.000852','sh.000905') order by trade_date""").df()
 for code,g in z.groupby('baostock_code'):
  q=g.set_index('trade_date').close.reindex(pd.DatetimeIndex(D[a:])).to_numpy(float)
  if len(q)!=N-a or not np.isfinite(q).all() or np.min(q)<=0:
   print('LONG_BENCHMARK '+json.dumps({'period':label,'code':code,'status':'missing'}),flush=True);continue
  b=q/q[0]
  print('LONG_BENCHMARK '+json.dumps({'period':label,'code':code,'return':float(b[-1]-1),'mdd':float((1-b/np.maximum.accumulate(b)).max()),'status':'gross_close_to_close'}),flush=True)
 return
print('GATE_PROTOCOL '+json.dumps({'scope':'existing development only, no sealed dates; no optimization','periods':{'RECENT':'2025-01-01..2026-09-24','FIVEY':'2021-09-24..2026-09-24','NEAR10Y':'2017-01-01..2026-09-24 (~9.73y)'},'modes':'frozen consensus versus 200 paired random gate schedules, strict F top and S top; year x B02 count bins <=4/5-8/9+, same number gate days, no replacement, same seed and engine. Realized fills/exposure not forced equal; no selection on outcomes. Offline descriptive null, not formal p-value','cost_floors_bps':[50],'seed':20000,'engine':'pinned Astra independent reconstruction; exact recent NAV parity required, near10 primary check against prior reported -93.75%; not certified full parent parity for older history','limitations':'source independent reconstruction uses daily adjusted-value proxies, historical identity/delist and blocked exit semantics not fully equivalent to parent; exact recent parity does not certify historical fills. Same data already explored; 5y clean reset, no annual cash reset, historical pressure only; no exact 10-year access beyond previously studied start.'}),flush=True)
for label,y,start in [('RECENT',2025,'2025-01-01'),('FIVEY',2021,'2021-09-24'),('NEAR10Y',2017,'2017-01-01')]:
 study(label,y,start)
 gc.collect()
pd.DataFrame(all_results).to_csv(OUT/'accounts.csv',index=False)
pd.DataFrame(year_rows).to_csv(OUT/'annual_continuous.csv',index=False)
pd.DataFrame(signal_rows).to_csv(OUT/'signal_agreement.csv',index=False)
pd.DataFrame(random_results).to_csv(OUT/'random_accounts.csv',index=False)
assert len(all_results)==3 and len(random_results)==3*2*DRAWS
print('GATE_COMPLETE '+json.dumps({'consensus_accounts':len(all_results),'random_accounts':len(random_results),'parent_parity':sum(x['parent_parity'] for x in all_results),'no_sealed_data':True}),flush=True)
