import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
from pathlib import Path
import json, gc
OUT=Path('dw520_interact01');OUT.mkdir(exist_ok=True)
def findone(root,name):
 p=list(Path(root).rglob(name));assert len(p)==1,(root,name,p);return p[0]
def read(n,t):
 return pd.read_csv(findone(f'fs{n}',t+'.csv')).query("period=='FULL'")
MA=findone('MA','dev.parquet')
assert hashlib.file_digest(open(MA,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
all_results=[];signal_rows=[];event_rows=[];summary_rows=[];era_rows=[]
WEEK=findone('weekly_ref','weekly_state.parquet')
source=findone('select_ref','signals.csv')
SC=pd.read_csv(source,dtype={'CONSENSUS':str}).fillna({'CONSENSUS':''})
frozen=pd.read_csv(findone('exec_ref','signals.csv'),dtype={'F_top':str,'S_top':str}).fillna({'F_top':'','S_top':''})
FRACTIONS=(.25,.5)
SCENARIOS={'BASE50':(50,False,False),'COMBINED75':(75,True,True)}
MODES=('CONSENSUS','CONS_W520','CONS_OTHER_REPAIR','CONS_NONW520','CONS_VALID')
coverage_rows=[]
POLICIES=['BASE','T3','T10','STOP4','BE8','TRAIL8_4','TP8','MA5','STALL3','ATR_TRAIL','EXTEND5']
# Close-confirmed decisions only. A scheduled time cap is known in advance.
CAP={p:5 for p in POLICIES};CAP.update(T3=3,T10=10,EXTEND5=10)
def trigger(policy,day,gross,net,peak_net,peak_gross,ma_break,signal_atr):
 if gross<=(-.04 if policy=='STOP4' else -.08)+1e-12:return 'STOP'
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
 last=np.full(len(C),-100);ranks={};candidates={};labels={};parity=0
 ref=frozen[frozen.period==label].set_index('date')
 sc=SC[SC.period==label].set_index('date')
 # Read last complete global week from canonical weekly artifact, not per-stock last traded week.
 # Missing symbol in the most recent week is unknown, never forward-fill an old symbol state.
 W=duckdb.sql(f"select date,code,ordinary,w520 from '{WEEK}' order by date,code").df()
 wd=pd.to_datetime(W.date);weekdates=pd.DatetimeIndex(wd.unique()).sort_values()
 codes={code:n for n,code in enumerate(C)};wmap={}
 for d,Q in W.groupby('date',sort=False):
  state={codes[c]:('W520' if w else 'OTHER_REPAIR' if o else 'NONREPAIR') for c,o,w in zip(Q.code,Q.ordinary,Q.w520) if c in codes}
  wmap[pd.Timestamp(d)]=state
 del W,wd
 assert weekdates[-1]==pd.Timestamp('2026-09-18')
 for k in range(a,N):
  d=str(D[k].date());r=np.flatnonzero(raw[k]);pool=r[k-last[r]>=20];last[pool]=k
  if not len(pool):
   assert d not in ref.index,(label,d,'missing B02');continue
  q=pool[tr[k,pool]>=np.median(tr[k,pool])];q=q[np.isfinite(room[k,q])]
  if len(q):q=q[room[k,q]<np.median(room[k,q])]
  Dd={}
  for n in pool:
   Dd[n]=np.inf
   if clean[k-60:k+1,n].all():
    peak=k-35+np.argmax(x[k-35:k-9,n]);Dd[n]=1-np.min(x[peak+1:k-4,n])/x[peak,n]
  def order(ns,score):return sorted(ns,key=lambda n:(score(n),-tr[k,n],-amt[k,n],n))
  F=order(q,lambda n:-atr[k,n]);S=order(pool,Dd.get);agree=bool(F and S and F[0]==S[0])
  row=ref.loc[d];assert int(row.n_B02)==len(pool) and int(row.n_F)==len(F) and row.F_top==(C[F[0]] if F else '') and row.S_top==C[S[0]] and bool(row.consensus)==agree,(label,d)
  n=F[0] if agree else None
  assert sc.loc[d,'CONSENSUS']==(C[n] if agree else ''),(label,d,'select parity')
  parity+=1
  wi=weekdates.searchsorted(D[k],side='right')-1
  assert wi>=0 and weekdates[wi]<=D[k]
  # Previous completed week may be stale around whole-exchange holiday weeks; date retained for inspection.
  week=weekdates[wi];state=wmap[week]
  lab={m:state.get(m,'UNKNOWN') for m in pool}
  labels[k]=(week,lab);g=lab[n] if agree else 'NONE'
  sel=dict(CONSENSUS=n,CONS_W520=n if g=='W520' else None,CONS_OTHER_REPAIR=n if g=='OTHER_REPAIR' else None,CONS_NONW520=n if g in ('OTHER_REPAIR','NONREPAIR') else None,CONS_VALID=n if g in ('W520','OTHER_REPAIR','NONREPAIR') else None)
  ranks[k]=sel;candidates[k]=pool
  signal_rows.append(dict(period=label,date=d,week=str(week.date()),n_B02=len(pool),consensus=agree,weekly_group=g,**{m:C[v] if v is not None else '' for m,v in sel.items()}))
 assert parity==len(ref)==len(sc)
 print('DW_INPUT '+json.dumps(dict(period=label,days=parity,candidates=sum(map(len,candidates.values())),consensus=sum(q['CONSENSUS'] is not None for q in ranks.values()),groups=pd.Series([g for w,lab in labels.values() for g in lab.values()]).value_counts().to_dict(),consensus_groups=pd.Series([labels[k][1][q['CONSENSUS']] for k,q in ranks.items() if q['CONSENSUS'] is not None]).value_counts().to_dict())),flush=True)
 up=np.floor(p*110+.50000001)/100;dn=np.floor(p*np.where((s==1)&(D.values[:,None]<np.datetime64('2026-07-06')),95,90)+.50000001)/100
 known=(z==1)&(o>0)&(p>0)&(f>0)&np.isin(s,[0,1])

 # State includes entry quantity, actual paid amount, last valid mark, peak close net/gross and pending reason.
 # Preserve parent's adjusted-value proxy and time-cap blocked-open fallback exactly.
 def newpos(n,qty,e):
  px=o[e,n]*f[e,n];cost=qty*o[e,n];paid=cost+fee(cost)
  return dict(n=n,qty=qty,e=e,px=px,cost=cost,paid=paid,mark=cost,pending=None,peak_net=-np.inf,peak_gross=-np.inf,signal_atr=atr[e-1,n])
 def step(P,k,policy,delay,strict):
  n,qty,e,px,paid,cost=(P[z0] for z0 in ('n','qty','e','px','paid','cost'))
  cap=CAP[policy];day=k-e+1;sell=None;reason=None;phase=None
  if k>e and (P['pending'] or s[k,n]==1) and known[k,n] and (o[k,n]>=dn[k,n]+.02-1e-8 if strict else o[k,n]>dn[k,n]+1e-8):
   sell=o[k,n]*f[k,n];reason=P['pending'] or 'ST';phase='OPEN'
  # Scheduled exits are known in advance. Never use a dynamic close condition to fill at that close.
  if sell is None and day>=cap and not delay and good[k,n] and (c[k,n]>=dn[k,n]+.02-1e-8 if strict else c[k,n]>dn[k,n]+1e-8):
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
   if day>=cap:P['pending']='TIME_DELAY' if delay else 'TIME_BLOCKED'
   elif s[k,n]==1:P['pending']='ST'
   elif ok[k,n] and np.isfinite(x[k,n]):
    nr=(P['mark']-fee(P['mark'],1))/paid-1;gr=x[k,n]/px-1
    P['pending']=trigger(policy,day,gr,nr,P['peak_net'],P['peak_gross'],bool(np.isfinite(ma[k,n]) and x[k,n]<ma[k,n]),P['signal_atr'])
  return None
 def outcome(n,k,scenario):
  bps,delay,strict=SCENARIOS[scenario];e=k+1
  if e>=N:return 'END',None
  cap=math.floor(c[k,n]*110+.50000001)/100
  if not(known[e,n] and s[e,n]==0 and (o[e,n]<=up[e,n]-.02+1e-8 if strict else o[e,n]<up[e,n]-1e-8) and o[e,n]<=cap+1e-8):return 'BLOCKED',None
  P=newpos(n,100,e)
  for d in range(e,N):
   fill=step(P,d,'STOP4',delay,strict)
   if fill:return 'CLOSED',float((fill['net']+fill['exit_fee'])/P['cost']*(1-bps/10000)/(1+bps/10000)-1)
  return 'UNMATURED',None
 def events(scenario):
  global cost_floor
  cost_floor=SCENARIOS[scenario][0]/10000
  records=[];pairs=[]
  for k,pool in candidates.items():
   week,lab=labels[k];selected=ranks[k];ret={}
   for n in pool:
    status,r0=outcome(n,k,scenario);ret[n]=r0
    records.append(dict(period=label,scenario=scenario,date=str(D[k].date()),week=str(week.date()),k=k,code=C[n],weekly_group=lab[n],consensus=int(n==selected['CONSENSUS']),status=status,net_return=r0))
   for left,right in [('W520','OTHER_REPAIR'),('W520','NONREPAIR'),('W520','VALID_NONW520'),('OTHER_REPAIR','NONREPAIR')]:
    A=[ret[n] for n in pool if ret[n] is not None and lab[n]==left]
    B=[ret[n] for n in pool if ret[n] is not None and (lab[n]==right or (right=='VALID_NONW520' and lab[n] in ('OTHER_REPAIR','NONREPAIR')))]
    if A and B:pairs.append(dict(k=k,date=str(D[k].date()),mode=left+'_VS_'+right,left=float(np.mean(A)),right=float(np.mean(B)),difference=float(np.mean(A)-np.mean(B))))
  E=pd.DataFrame(records);P=pd.DataFrame(pairs)
  E.to_csv(OUT/f'{label}_{scenario}_events.csv.gz',index=False,compression='gzip')
  P.to_csv(OUT/f'{label}_{scenario}_pairs.csv.gz',index=False,compression='gzip')
  assert len(E)==sum(map(len,candidates.values()))
  rng=np.random.default_rng(520924);length=N-a;B=2000;block=20
  starts=rng.integers(0,length,(B,math.ceil(length/block)))
  ix=((starts[:,:,None]+np.arange(block))%length).reshape(B,-1)[:,:length]
  for m,Q in P.groupby('mode'):
   arr=np.zeros((length,2));ind=Q.k.to_numpy(int)-a;arr[ind,0]=Q.difference;arr[ind,1]=1
   b=arr[ix].sum(1);dist=b[b[:,1]>0,0]/b[b[:,1]>0,1]
   result=dict(period=label,scenario=scenario,mode=m,n=len(Q),left=float(Q.left.mean()),right=float(Q.right.mean()),spread=float(Q.difference.mean()),lo=float(np.quantile(dist,.025)),hi=float(np.quantile(dist,.975)),boot_valid=len(dist))
   summary_rows.append(result);print('DW_PAIR '+json.dumps(result,allow_nan=False),flush=True)
  for era,start,end in ([('ALL','2017','2027'),('2017-20','2017','2021'),('2021-24','2021','2025'),('2025-26','2025','2027')] if label=='NEAR10Y' else [('ALL','2017','2027')]):
   H=E[(E.date>=start)&(E.date<end)]
   for subset,Z in [('B02',H),('CONSENSUS',H[H.consensus==1])]:
    for g,Q in Z.groupby('weekly_group'):
     T=Q[Q.status=='CLOSED'];result=dict(period=label,scenario=scenario,era=era,subset=subset,group=g,events=len(Q),closed=len(T),mean=float(T.net_return.mean()) if len(T) else None,win=float((T.net_return>0).mean()) if len(T) else None)
     era_rows.append(result);print('DW_GROUP '+json.dumps(result,allow_nan=False),flush=True)
   # Consensus signals occur at different dates; use a calendar-block difference, not same-date pairing.
   H=H[(H.consensus==1)&(H.status=='CLOSED')]
   for left,right in [('W520','OTHER_REPAIR'),('W520','NONREPAIR'),('W520','VALID_NONW520')]:
    A=H[H.weekly_group==left];B0=H[H.weekly_group.isin(['OTHER_REPAIR','NONREPAIR'])] if right=='VALID_NONW520' else H[H.weekly_group==right]
    if len(A)<5 or len(B0)<5:continue
    arr=np.zeros((length,4));ia=A.k.to_numpy(int)-a;ib=B0.k.to_numpy(int)-a
    arr[ia,0]=A.net_return;arr[ia,1]=1;arr[ib,2]=B0.net_return;arr[ib,3]=1
    b=arr[ix].sum(1);b=b[(b[:,1]>0)&(b[:,3]>0)];dist=b[:,0]/b[:,1]-b[:,2]/b[:,3]
    if not len(dist):continue
    result=dict(period=label,scenario=scenario,era=era,mode='CONS_'+left+'_VS_'+right,n_left=len(A),n_right=len(B0),left=float(A.net_return.mean()),right=float(B0.net_return.mean()),spread=float(A.net_return.mean()-B0.net_return.mean()),lo=float(np.quantile(dist,.025)),hi=float(np.quantile(dist,.975)),boot_valid=len(dist))
    summary_rows.append(result);print('DW_PAIR '+json.dumps(result,allow_nan=False),flush=True)
  print('DW_EVENTS '+json.dumps(dict(period=label,scenario=scenario,counts=E.status.value_counts().to_dict())),flush=True)
 def run(mode,scenario,fraction,seed=20000):
  global cost_floor
  bps,delay,strict=SCENARIOS[scenario];cost_floor=bps/10000
  cash=float(seed);pos=None;order=None;rows=[];fills=[];planned=blocked=unaffordable=buys=0
  for k in range(a,N):
   if order is not None:
    n,qty,cap=order;order=None
    if known[k,n] and s[k,n]==0 and (o[k,n]<=up[k,n]-.02+1e-8 if strict else o[k,n]<up[k,n]-1e-8) and o[k,n]<=cap+1e-8:
     assert pos is None
     pos=newpos(n,qty,k);cash-=pos['paid'];buys+=1
    else:blocked+=1
   if pos is not None:
    fill=step(pos,k,'STOP4',delay,strict)
    if fill is not None:cash+=fill['net'];fills.append(fill);pos=None
   value=0 if pos is None else pos['mark'];total=cash+value
   assert cash>=-1e-6 and total>0
   rows.append([D[k],total,cash,value/total])
   if k==N-1 or pos is not None or k not in ranks:continue
   n=ranks[k][mode]
   if n is None:continue
   cap=math.floor(c[k,n]*110+.50000001)/100;budget=fraction*cash;qty=int(budget/(100*cap))*100
   while qty and qty*cap+fee(qty*cap)>budget:qty-=100
   if qty:order=(n,qty,cap);planned+=1
   else:unaffordable+=1
  A=pd.DataFrame(rows,columns=['date','nav','cash','exposure']);T=pd.DataFrame(fills,columns=['code','entry','exit','entry_date','exit_date','qty','paid','net','pnl','net_return','exit_fee','reason','phase','holding_sessions','peak_close_net','peak_close_gross'])
  assert planned==buys+blocked and buys==len(T)+int(pos is not None)
  assert abs(total-seed-(T.pnl.sum() if len(T) else 0)-(pos['mark']-pos['paid'] if pos else 0))<1e-5
  name=f'{label}_{scenario}_{mode}_{int(fraction*100)}'
  A.to_csv(OUT/(name+'_nav.csv.gz'),index=False,compression='gzip');T.to_csv(OUT/(name+'_trades.csv.gz'),index=False,compression='gzip')
  nv=np.r_[seed,A.nav.to_numpy(float)];mdd=float((1-nv/np.maximum.accumulate(nv)).max());years=(D[-1]-D[a]).days/365.2425
  result=dict(period=label,scenario=scenario,mode=mode,fraction=fraction,return_net=float(total/seed-1),mdd=mdd,cagr=float((total/seed)**(1/years)-1),exposure=float(A.exposure.mean()),closed=len(T),signals=sum(q[mode] is not None for q in ranks.values()),blocked=blocked,unaffordable=unaffordable)
  if mode=='CONSENSUS':
   parent=pd.read_csv(findone('select_ref',f'{label}_{scenario}_CONSENSUS_{int(fraction*100)}_nav.csv.gz'))
   assert list(pd.to_datetime(parent.date))==list(A.date)
   err=float(np.max(abs(parent.nav.to_numpy()-A.nav.to_numpy())))
   assert err<1e-5,(name,err)
   result['parent_nav_error']=err
  all_results.append(result);print('DW_ACCOUNT '+json.dumps(result,allow_nan=False),flush=True)
 for scenario in SCENARIOS:
  events(scenario)
  for frac in FRACTIONS:
   # Run account paths only as descriptive diagnostics after event study; not promotion.
   for mode in MODES:run(mode,scenario,frac)
 return
print('DW_PROTOCOL '+json.dumps(dict(scope='development only, no sealed dates, no promotion',weekly_state='latest completed exchange week as of daily signal close; absent symbol UNKNOWN; no per-symbol stale fill; W520 vs other repair vs nonrepair',events='same B02 cooldown and exact consensus reconstruction; independent STOP4/TIME5 proportional returns; same-date B02 group comparisons, cross-date consensus group comparisons; 2000 nominal 20-session block intervals',accounts='descriptive only, original consensus or weekly group gate, no reranking, 25/50% one slot, integer lots, no governance pause',limitations='weekly missingness, source calendar proxy, nested histories, no PIT industry controls')),flush=True)
for label,y,start in [('RECENT',2025,'2025-01-01'),('FIVEY',2021,'2021-09-24'),('NEAR10Y',2017,'2017-01-01')]:
 study(label,y,start);gc.collect()
pd.DataFrame(all_results).to_csv(OUT/'accounts.csv',index=False)
pd.DataFrame(signal_rows).to_csv(OUT/'signals.csv',index=False)
pd.DataFrame(summary_rows).to_csv(OUT/'paired_summary.csv',index=False)
pd.DataFrame(era_rows).to_csv(OUT/'era_summary.csv',index=False)
assert len(all_results)==60 and sum('parent_nav_error' in q for q in all_results)==12
print('DW_COMPLETE '+json.dumps(dict(accounts=len(all_results),parity=12,max_parent_error=max(q.get('parent_nav_error',0) for q in all_results),signals=len(signal_rows),pairs=len(summary_rows),sealed_data=False)),flush=True)
