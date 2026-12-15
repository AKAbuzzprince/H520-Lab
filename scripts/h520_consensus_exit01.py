import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc
OUT=Path('consensus_exit01');OUT.mkdir(exist_ok=True)
def findone(root,name):
 p=list(Path(root).rglob(name));assert len(p)==1,(root,name,p);return p[0]
def read(n,t):
 return pd.read_csv(findone(f'fs{n}',t+'.csv')).query("period=='FULL'")
MA=findone('MA','dev.parquet')
assert hashlib.file_digest(open(MA,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
B=pd.read_csv(findone('base','events.csv.gz'),compression='gzip',usecols=['date','code','N_drawdown']).set_index(['date','code']).N_drawdown.to_dict()
all_results=[];year_rows=[];signal_rows=[];event_rows=[];pair_rows=[]
reference=pd.read_csv(findone('consensus_ref','accounts.csv'))
POLICIES=['BASE','T3','T10','STOP4','BE8','TRAIL8_4','TP8','MA5','STALL3','ATR_TRAIL','EXTEND5']
# Close-confirmed decisions only. A scheduled time cap is known in advance.
CAP={p:5 for p in POLICIES};CAP.update(T3=3,T10=10,EXTEND5=10)
def trigger(policy,day,gross,net,peak_net,peak_gross,ma_break,signal_atr):
 if gross<=(-.04 if policy=='STOP4' else -.08):return 'STOP'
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
 del g,h,l,v,t,u,br,prev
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

 # State includes entry quantity, actual paid amount, last valid mark, peak close net/gross and pending reason.
 # Preserve parent's adjusted-value proxy and time-cap blocked-open fallback exactly.
 def newpos(n,qty,e):
  px=o[e,n]*f[e,n];cost=qty*o[e,n];paid=cost+fee(cost)
  return dict(n=n,qty=qty,e=e,px=px,cost=cost,paid=paid,mark=cost,pending=None,peak_net=-np.inf,peak_gross=-np.inf,signal_atr=atr[e-1,n])
 def step(P,k,policy):
  n,qty,e,px,paid,cost=(P[z0] for z0 in ('n','qty','e','px','paid','cost'))
  cap=CAP[policy];day=k-e+1;sell=None;reason=None;phase=None
  if k>e and (P['pending'] or s[k,n]==1) and known[k,n] and o[k,n]>dn[k,n]+1e-8:
   sell=o[k,n]*f[k,n];reason=P['pending'] or 'ST';phase='OPEN'
  # Scheduled exits are known in advance. Never use a dynamic close condition to fill at that close.
  if sell is None and day>=cap and good[k,n] and c[k,n]>dn[k,n]+1e-8:
   sell=x[k,n];reason='TIME';phase='CLOSE'
  # Do not count the close of a day on which we already exited at the open.
  if phase!='OPEN' and np.isfinite(x[k,n]):
   P['mark']=x[k,n]/px*qty*o[e,n]
   nr=(P['mark']-fee(P['mark'],1))/paid-1;gr=x[k,n]/px-1
   P['peak_net']=max(P['peak_net'],nr);P['peak_gross']=max(P['peak_gross'],gr)
  if sell is not None:
   gross_proceeds=qty*o[e,n]*sell/px;exit_fee=fee(gross_proceeds,1);net=gross_proceeds-exit_fee
   rr=net/paid-1
   return dict(code=C[n],entry=e,exit=k,entry_date=str(D[e].date()),exit_date=str(D[k].date()),qty=qty,paid=paid,net=net,pnl=net-paid,net_return=rr,exit_fee=exit_fee,reason=reason,phase=phase,holding_sessions=day,peak_close_net=float(P['peak_net']) if np.isfinite(P['peak_net']) else None,peak_close_gross=float(P['peak_gross']) if np.isfinite(P['peak_gross']) else None)
  if not P['pending']:
   if day>=cap:P['pending']='TIME_BLOCKED'
   elif s[k,n]==1:P['pending']='ST'
   elif ok[k,n] and np.isfinite(x[k,n]):
    nr=(P['mark']-fee(P['mark'],1))/paid-1;gr=x[k,n]/px-1
    P['pending']=trigger(policy,day,gr,nr,P['peak_net'],P['peak_gross'],bool(np.isfinite(ma[k,n]) and x[k,n]<ma[k,n]),P['signal_atr'])
  return None
 def run(policy,bps,seed=20000):
  global cost_floor
  cost_floor=bps/10000
  cash=float(seed);pos=None;order=None;rows=[];fills=[];entries=[];fees=0.;buys=0;planned=0;blocked=0;unaffordable=0
  for k in range(a,N):
   if order is not None:
    n,qty,cap=order;order=None
    if known[k,n] and s[k,n]==0 and o[k,n]<up[k,n]-1e-8 and o[k,n]<=cap+1e-8:
     pos=newpos(n,qty,k);cash-=pos['paid'];fees+=fee(pos['cost']);buys+=1;entries.append((n,qty,k))
    else:blocked+=1
   held='' if pos is None else C[pos['n']]
   if pos is not None:
    fill=step(pos,k,policy)
    if fill is not None:
     cash+=fill['net'];fees+=fill['exit_fee'];fills.append(fill);pos=None
   value=0 if pos is None else pos['mark'];total=cash+value
   assert cash>=-1e-6 and total>0
   rows.append([D[k],total,cash,held,value/total])
   if k==N-1 or pos is not None:continue
   F,S=ranks[k]
   if not F or not S or F[0]!=S[0]:continue
   n=F[0];cap=math.floor(c[k,n]*110+.50000001)/100;qty=int(cash/(100*cap))*100
   while qty and qty*cap+fee(qty*cap)>cash:qty-=100
   if qty:order=(n,qty,cap);planned+=1
   else:unaffordable+=1
  A=pd.DataFrame(rows,columns='date nav cash code exposure'.split())
  T=pd.DataFrame(fills,columns=['code','entry','exit','entry_date','exit_date','qty','paid','net','pnl','net_return','exit_fee','reason','phase','holding_sessions','peak_close_net','peak_close_gross'])
  assert planned==buys+blocked and buys==len(T)+int(pos is not None)
  assert abs(total-seed-T.pnl.sum()-(pos['mark']-pos['paid'] if pos else 0))<1e-5
  name=f'{label}_{policy}_{bps}';A.to_csv(OUT/(name+'_nav.csv'),index=False);T.to_csv(OUT/(name+'_trades.csv'),index=False)
  nv=np.r_[seed,A.nav.to_numpy(float)];dd=1-nv/np.maximum.accumulate(nv);mdd=float(dd.max())
  years=(D[-1]-D[a]).days/365.2425;cagr=float((total/seed)**(1/years)-1)
  ret=T.net_return;prior=A[A.date.dt.year<2025];pv=np.r_[seed,prior.nav.to_numpy(float)]
  result=dict(period=label,policy=policy,bps=bps,sessions=int(N-a),final=float(total),total_return=float(total/seed-1),cagr=cagr,mdd=mdd,calmar=cagr/mdd if mdd else None,mean_exposure=float(A.exposure.mean()),closed=len(T),open=int(pos is not None),planned=planned,blocked=blocked,unaffordable=unaffordable,fees=float(fees),mean_trade=float(ret.mean()) if len(T) else None,win=float((ret>0).mean()) if len(T) else None,loss8=float((ret<=-.08).mean()) if len(T) else None,gain10=float((ret>=.1).mean()) if len(T) else None,mean_holding=float(T.holding_sessions.mean()) if len(T) else None,pre2025_return=float(pv[-1]/seed-1) if len(prior) else None,pre2025_mdd=float((1-pv/np.maximum.accumulate(pv)).max()) if len(prior) else None)
  result['exit_reasons']={str(k):int(v) for k,v in T.reason.value_counts().items()}
  if policy=='BASE':
   ref=reference[(reference.period==label)&(reference['mode']=='consensus')&(reference.bps==bps)]
   assert len(ref)==1
   q=ref.iloc[0];assert abs(q['final']-total)<1e-5 and abs(q['mdd']-mdd)<1e-10 and int(q['closed'])==len(T),(result,q.to_dict())
   parent=pd.read_csv(findone('consensus_ref',f'{label}_consensus_{bps}_nav.csv'))
   assert len(parent)==len(A) and list(pd.to_datetime(parent.date))==list(A.date)
   err=float(np.max(abs(parent.nav.to_numpy()-A.nav.to_numpy())))
   assert err<1e-5,(name,err)
   result['parent_nav_error']=err
  for yr,group in A.groupby(A.date.dt.year):
   before=A[A.date<group.date.iloc[0]]
   base=float(before.nav.iloc[-1]) if len(before) else seed
   year_rows.append(dict(period=label,policy=policy,bps=bps,year=int(yr),return_pct=float(group.nav.iloc[-1]/base-1)))
  all_results.append(result);print('EXIT_ACCOUNT '+json.dumps(result,allow_nan=False),flush=True)
  return entries,T
 def isolated(entries,policy,bps):
  global cost_floor
  cost_floor=bps/10000
  result=[]
  for n,qty,e in entries:
   P=newpos(n,qty,e);fill=None
   for k in range(e,N):
    fill=step(P,k,policy)
    if fill is not None:break
   if fill is None:
    mark=P['mark'];fill=dict(code=C[n],entry=e,exit=None,entry_date=str(D[e].date()),exit_date=None,qty=qty,paid=P['paid'],net=None,pnl=None,net_return=None,exit_fee=None,reason='OPEN_AT_END',phase=None,holding_sessions=N-e,peak_close_net=float(P['peak_net']) if np.isfinite(P['peak_net']) else None,peak_close_gross=float(P['peak_gross']) if np.isfinite(P['peak_gross']) else None)
   fill.update(period=label,policy=policy,bps=bps)
   result.append(fill)
  return pd.DataFrame(result)
 for bps in (50,20):
  entries,baseline=run('BASE',bps)
  base=isolated(entries,'BASE',bps);b=base[base.exit.notna()].reset_index(drop=True)
  assert len(b)==len(baseline) and np.allclose(b.net_return,baseline.net_return,atol=1e-12) and list(b.exit.astype(int))==list(baseline.exit)
  event_rows.extend(base.to_dict('records'))
  for policy in POLICIES[1:]:
   run(policy,bps)
   ev=isolated(entries,policy,bps);event_rows.extend(ev.to_dict('records'))
   assert len(ev)==len(base) and list(ev.entry)==list(base.entry) and list(ev.code)==list(base.code)
   both=base.net_return.notna()&ev.net_return.notna()
   v=ev.loc[both,'net_return'].to_numpy(float);u0=base.loc[both,'net_return'].to_numpy(float)
   delta=v-u0
   q=dict(period=label,policy=policy,bps=bps,baseline_entries=len(base),both_complete=int(both.sum()),base_only=int((base.net_return.notna()&~ev.net_return.notna()).sum()),alt_only=int((~base.net_return.notna()&ev.net_return.notna()).sum()),base_mean=float(u0.mean()) if len(u0) else None,alt_mean=float(v.mean()) if len(v) else None,delta=float(delta.mean()) if len(delta) else None,median_delta=float(np.median(delta)) if len(delta) else None,improved=float((delta>1e-12).mean()) if len(delta) else None,worsened=float((delta< -1e-12).mean()) if len(delta) else None,base_loss8=float((u0<=-.08).mean()) if len(u0) else None,alt_loss8=float((v<=-.08).mean()) if len(v) else None,base_gain10=float((u0>=.10).mean()) if len(u0) else None,alt_gain10=float((v>=.10).mean()) if len(v) else None)
   # Peak-to-final comparisons use observed close peaks during each policy's own holding interval, not intraday extrema.
   for tag,frame in [('base',base),('alt',ev)]:
    w=frame.loc[both];pk=w.peak_close_net.to_numpy(float);rr=w.net_return.to_numpy(float)
    finite=np.isfinite(pk)&np.isfinite(rr)
    q[tag+'_profit_to_loss']=int(np.sum(finite&(pk>0)&(rr<0)))
    q[tag+'_peak_ge8']=int(np.sum(finite&(pk>=.08)))
    q[tag+'_giveback_mean']=float(np.mean(np.maximum(pk[finite]-rr[finite],0))) if finite.any() else None
   # Exploratory paired calendar-block bootstrap, use entry-date positions and full exchange calendar.
   # Report unadjusted intervals; no winner selection or tuned parameters.
   if len(delta):
    ix=base.loc[both,'entry'].to_numpy(int)-a;num=np.zeros(N-a);den=np.zeros(N-a)
    np.add.at(num,ix,delta);np.add.at(den,ix,1)
    rng=np.random.default_rng(5201505);L=60;starts=rng.integers(0,N-a,size=(2000,math.ceil((N-a)/L)))
    ids=((starts[:,:,None]+np.arange(L))%(N-a)).reshape(2000,-1)[:,:N-a]
    dd=den[ids].sum(axis=1);nn=num[ids].sum(axis=1);z0=nn[dd>0]/dd[dd>0]
    q['ci95']=[float(j) for j in np.quantile(z0,[.025,.975])]
    q['ci_draws']=len(z0)
   pair_rows.append(q);print('EXIT_PAIR '+json.dumps(q,allow_nan=False),flush=True)
 return
print('EXIT_PROTOCOL '+json.dumps({'scope':'development only; same strict consensus entry; no sealed data; no tuning','policies':POLICIES,'caps':CAP,'cost':[50,20],'dynamic':'close confirmation next eligible open; known time cap at close; legacy blocked-open/time-cap fallback','fixed_entries':'baseline actual filled entries including open terminal; same quantities, no replacement; explicit attrition','limitation':'parent adjusted-value proxy and legacy ST/limit assumptions; old mask mismatches; no independent inference; 10 comparisons exploratory'}),flush=True)
for label,y,start in [('RECENT',2025,'2025-01-01'),('FIVEY',2021,'2021-09-24'),('NEAR10Y',2017,'2017-01-01')]:
 study(label,y,start)
 gc.collect()
pd.DataFrame(all_results).to_csv(OUT/'accounts.csv',index=False)
pd.DataFrame(year_rows).to_csv(OUT/'annual.csv',index=False)
pd.DataFrame(signal_rows).to_csv(OUT/'signals.csv',index=False)
pd.DataFrame(event_rows).to_csv(OUT/'isolated_events.csv.gz',index=False,compression='gzip')
pd.DataFrame(pair_rows).to_csv(OUT/'paired_exits.csv',index=False)
assert len(all_results)==66 and len(pair_rows)==60
print('EXIT_COMPLETE '+json.dumps({'accounts':len(all_results),'pairs':len(pair_rows),'baseline_parity':sum('parent_nav_error' in r for r in all_results),'no_sealed_data':True}),flush=True)
