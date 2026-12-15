import numpy as np,pandas as pd,duckdb,zipfile,hashlib,math
np.seterr(all="ignore")
def read(n,t):
 return pd.read_csv(zipfile.ZipFile(f'fs{n}.zip').open(t+'.csv')).query("period=='FULL'")
for f in ['MA/dev.parquet','base.zip','fs1.zip','fs2.zip']:
 print(f,hashlib.sha256(open(f,'rb').read()).hexdigest())
B=pd.read_csv(zipfile.ZipFile('base.zip').open('events.csv.gz'),compression='gzip',usecols=['date','code','N_drawdown']).set_index(['date','code']).N_drawdown.to_dict()
panel=read(1,'fs_signal_panel').set_index('date')
nav=read(2,'nav')
def roll(x,n,func='mean'):
 return getattr(pd.DataFrame(x).rolling(n),func)().values
def lag(x,n=1):
 a=np.roll(x,n,axis=0);a[:n]=np.nan;return a
def fee(x,s=0):
 return max(0.005*x,max(5,.0003*x)+x*(.00051+.0005*s))
def study(y,continuous=False):
 recent=y==2025
 df=duckdb.sql(f"""select * from 'MA/dev.parquet' where d between '{y-1}-09-01' and '{min(str(y+9 if continuous else y+1)+"-12-31","2026-09-24")}' """).df()
 i,D=pd.factorize(df.d,sort=True);j,C=pd.factorize(df.code,sort=True)
 N=len(D);a=np.searchsorted(D,pd.Timestamp(f'{y}-01-01'))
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
 last=np.full(len(C),-100);ranks={};stats=np.zeros(8,int)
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
  if k<N-1:
   stats[:5]+=[len(r),len(b),len(F),1,bool(F)]
   if recent:
    stats[5]+=int(d not in panel.index or panel.loc[d,'s_code']!=C[S[0]])
    stats[6]+=int(bool(F) and (d not in panel.index or panel.loc[d,'f_code']!=C[F[0]]))
 print(y,N-a,stats,flush=True)
 up=np.floor(p*110+.50000001)/100;dn=np.floor(p*np.where((s==1)&(D.values[:,None]<np.datetime64('2026-07-06')),95,90)+.50000001)/100
 known=(z==1)&(o>0)&(p>0)&(f>0)&np.isin(s,[0,1])
 def run(mode,delay=False,strict=False,seed=20000):
  cash=np.ones(2)*seed/2;pos=[None,None];orders=[None,None];rows=[];fills=[]
  for k in range(a,N):
   value=np.zeros(2);held=['','']
   for b in range(2):
    if orders[b]:
     n,qty,cap=orders[b];orders[b]=None
     if known[k,n] and s[k,n]==0 and o[k,n]<up[k,n]-1e-8-.01*strict and o[k,n]<=cap+1e-8:
      cost=qty*o[k,n];paid=cost+fee(cost);cash[b]-=paid
      pos[b]=[n,qty,k,o[k,n]*f[k,n],paid,False,cost]
    if not pos[b]:continue
    n,qty,e,px,paid,pending,mark=pos[b];held[b]=C[n]
    sell=None
    if k>e and (pending or s[k,n]==1) and known[k,n] and o[k,n]>dn[k,n]+1e-8+.01*strict:sell=o[k,n]*f[k,n]
    if np.isfinite(x[k,n]):mark=x[k,n]/px*qty*o[e,n]
    if sell is None and k>=e+4 and not delay and good[k,n] and c[k,n]>dn[k,n]+1e-8+.01*strict:sell=x[k,n]
    if sell is not None:
     proceeds=qty*o[e,n]*sell/px;net=proceeds-fee(proceeds,1)
     cash[b]+=net;fills.append([b,C[n],e,k,qty,paid,net,net-paid]);pos[b]=None
    else:
     value[b]=mark;pos[b][6]=mark;pos[b][5]=pending or k>=e+4 or (ok[k,n] and x[k,n]/px-1<=-.08) or s[k,n]==1
   E=cash+value;total=sum(E);delta=0
   if mode not in ['fixed','ind'] and k<N-1 and None in pos:
    delta=np.clip((E[1]-E[0])/2,-cash[0],cash[1]);cash+=np.array([delta,-delta]);E=cash+value
   assert min(cash)>-1e-6 and abs(sum(E)-total)<1e-6
   rows.append([D[k],total,*E,*held,delta,sum(value)/total])
   if k==N-1:break
   for b in range(2):
    if pos[b]:continue
    budget=min(E[b],{'fixed':10000,'half':E[b]/2,'profit':10000+max(0,E[b]-10000)/2}.get(mode,E[b]))
    for n in ranks[k][b]:
     cap=math.floor(c[k,n]*110+.50000001)/100;qty=int(budget/(100*cap))*100
     while qty and qty*cap+fee(qty*cap)>budget:qty-=100
     if qty:orders[b]=(n,qty,cap);break
  A=pd.DataFrame(rows,columns='date nav F S Fcode Scode transfer exposure'.split());T=pd.DataFrame(fills,columns='b code entry exit qty paid net pnl'.split())
  assert abs(total-seed-T.pnl.sum()-sum(w[6]-w[4] for w in pos if w))<1e-5
  name=('' if seed==20000 else str(round(seed,2)))+('all' if continuous else str(y))+mode+str(int(delay)+2*int(strict));A.to_csv(name+'.csv',index=False);T.to_csv(name+'T.csv',index=False)
  check=''
  if seed==20000 and recent and not delay and not strict and mode in ('fixed','ind','bal'):
   ref=nav[(nav.bps==50)&(nav.arm==dict(fixed='FIXED_MIX',ind='INDEPENDENT_COMPOUND',bal='BALANCED_COMPOUND')[mode])].nav.to_numpy()
   err=abs(A.nav.values-ref);check=(round(err.max(),5),np.where(err>.01)[0][:2])
  print(name,*np.round([total/seed*100-100,100*(1-A.nav/A.nav.cummax()).max(),100*A.exposure.mean(),len(T),abs(A.transfer).sum()],2),check,flush=True)
 for mode in ['fixed','ind','bal','profit','half']:run(mode)
 if recent:
  run('half',True);run('bal',True);run('bal',False,True)
  Q=pd.read_csv('2025bal0T.csv')
  G=[];bridges=0
  for row in Q.itertuples():
   n=C.get_loc(row.code);k=row.exit
   bridges+=int(f[k,n]!=f[row.entry,n])
   if k!=row.entry+4 or k+1>=N or not known[k+1,n] or o[k+1,n]<=dn[k+1,n]+1e-8:continue
   if not np.isclose(row.net,row.qty*c[k,n]*f[k,n]/f[row.entry,n]*.995):continue
   G.append(o[k+1,n]*f[k+1,n]/x[k,n]-1)
  print("fac changes, eligible next opens, mean median overnight",bridges,len(G),np.mean(G),np.median(G))

  for mode in ['bal','half']:
   A=pd.read_csv('all'+mode+'0.csv')
   seed=A[A.date<'2025'].nav.iloc[-1]
   print('continuous seed',seed,'continuous 2025+',A.nav.iloc[-1]/seed-1)
   run(mode,seed=seed)
study(2017,True)
for y in [2025,2017,2019,2021,2023]:study(y)
import pandas as pd,numpy as np,duckdb,zipfile
def read(n,t):
 return pd.read_csv(zipfile.ZipFile(f'fs{n}.zip').open(t+'.csv')).query("period=='FULL'")
def A(m):return pd.read_csv('2025'+m+'0.csv')
x=A('fixed');y=A('ind');w=A('bal');T=pd.read_csv('2025bal0T.csv')
for name,col in [('F10','F'),('S10','S'),('MIX10','nav')]:
 q=read(1,'fs_nav').query("bps==50 and arm==@name")
 if len(q):print(name,len(q),max(abs(q.nav.values-x[col])))
tr=read(2,'transfers').query('bps==50')
print('transfer',max(abs(tr.F_transfer.values-w.transfer)),max(abs(tr.F_transfer+tr.S_transfer)),sum(abs(w.transfer)>1e-7))
t=read(2,'trades').query("bps==50 and arm in ['F_BALANCED','S_BALANCED']").copy()
t['b']=(t.arm=='S_BALANCED').astype(int)
j=t.merge(T,on=['b','entry','exit','code'],validate='one_to_one')
print('trades',len(j),max(abs(j.pnl_x-j.pnl_y)),t.groupby('reason').ret.agg(['size','mean','min']))
print('closed',T.pnl.sum(),'open',w.nav.iloc[-1]-20000-T.pnl.sum(),'top2/positive',T.pnl.nlargest(2).sum()/T.pnl.clip(lower=0).sum(),'top10/net',T.pnl.nlargest(10).sum()/(w.nav.iloc[-1]-20000))
r=y[['F','S']].pct_change().fillna(0);syn=(1+r.mean(axis=1)).cumprod();geom=np.sqrt(y.F*y.S)/10000
print('synthetic,geom,drift,harvest,residual',syn.iloc[-1],geom.iloc[-1],np.log(y.nav.iloc[-1]/20000/geom.iloc[-1]),np.log(syn.iloc[-1]/geom.iloc[-1]),np.log(w.nav.iloc[-1]/20000/syn.iloc[-1]))
for k in [2025,2026]:
 print(k,[(a.iloc[-1]/a.iloc[0]-1) for a in [b[b.index>=0].loc[(x.date.str[:4]==str(k)) | (x.date.str[:4].shift(-1)==str(k))] for b in [y.nav,w.nav,syn]]])
P=read(1,'fs_signal_panel').query("not same and f_status=='ok' and s_status=='ok'").copy()
rng=np.random.default_rng(520)
def ci(a,d):
 g=pd.Series(a,index=d).reindex(x.date).to_numpy()
 idx=(rng.integers(421,size=(5000,22,1))+np.arange(20)).reshape(5000,-1)[:,:421]%421
 return np.round(100*np.r_[np.nanmean(a),np.quantile(np.nanmean(g[idx],axis=1),[.025,.975])],3)
F=P.f_net.values;S=P.s_net.values
print(len(P))
for func in [lambda a:a,lambda a:(a>=.1)*1.,lambda a:(a<=-.1)*1.,lambda a:abs(a)]:
 print(np.mean(func(F)),np.mean(func(S)),ci(func(F)-func(S),P.date))
print('signal corr',np.corrcoef(F,S)[0,1])
df=duckdb.sql("""select d,code,sector,cl,op,fac,pc,vol,tr,ts,st from 'MA/dev.parquet' where d between '2024-10-01' and '2026-09-24' order by code,d""").df()
df['r']=df.cl/df.pc-1
df['size']=np.log((df.cl*df.vol/df.tr).where(df.tr>0))
df['vol20']=df.groupby('code').r.transform(lambda a:a.rolling(20).std())
df[['size','vol20']]=df.groupby('code')[['size','vol20']].shift()
df["M"]=df.r.where((df.ts==1)&(df.st==0)).groupby(df.d).transform("mean")
df["rm"]=df.r*df.M
df["mm"]=df.M**2
lag=df.groupby("code")[["rm","mm","M","r"]].rolling(60).mean().reset_index(level=0,drop=True)
df["beta"]=((lag.rm-lag.r*lag.M)/(lag.mm-lag.M**2)).groupby(df.code).shift()
df=df.query('ts==1 and st==0 and d>="2025-01-01"').dropna()
mkt={};res={}
for d,h in df.groupby('d'):
 mkt[str(d.date())]=h.r.mean()
 Z=h[['r','size','vol20','beta']]-h.groupby('sector')[['r','size','vol20','beta']].transform('mean')
 Z=Z.astype(float)
 R=Z.r.values-Z.values[:,1:]@np.linalg.lstsq(Z.values[:,1:],Z.r.values,rcond=None)[0]
 res[str(d.date())]=dict(zip(h.code,R))
M=x.date.map(mkt);u=x[['F','S']].pct_change().fillna(0)
both=x.Fcode.notna()&x.Scode.notna();dif=both&(x.Fcode!=x.Scode)
for mask in [M.notna(),both,dif,both&~dif,both&(M<=M.quantile(.1)),dif&(M<=M.quantile(.1))]:
 print('corr',mask.sum(),u[mask].corr().iloc[0,1],u[mask].mean().values)
for mask in [dif,both]:
 h=x[mask];V=np.array([[res[d].get(c,np.nan) for c in (i,j)] for d,i,j in zip(h.date,h.Fcode,h.Scode)])
 V=V[np.isfinite(V).all(axis=1)]
 print('daily asset residual',len(V),np.corrcoef(V.T)[0,1],V.mean(axis=0))
for arm in ['f','s']:
 vals=[]
 for k,code in zip(P.k,P[arm+'_code']):
  vals.append(sum(res[d].get(code,np.nan) for d in x.date.iloc[k-79:k-74]))
 P[arm]=vals
p=P.dropna(subset=['f','s'])
print('paired 5 close-close residual',len(p),p.f.mean(),p.s.mean(),p.f.corr(p.s),ci((p.f-p.s).values,p.date))

import pandas as pd,duckdb,numpy as np
for name in ['allbal0','allhalf0','2025bal0','2025half0','2025bal1']:
 a=pd.read_csv(name+'.csv');t=pd.read_csv(name+'T.csv')
 print(name,a.groupby(a.date.str[:4]).nav.last().round(0).tolist(),a.nav.min(),t.pnl.nlargest(10).sum(),len(t),a.exposure.max(),(a.Fcode==a.Scode).sum(),max(t.exit-t.entry))
 if name=='2025bal1':
  b=pd.read_csv('2025bal0T.csv');print('common',len(b.merge(t,on=['code','b','entry'])))
 if name in ['allbal0','allhalf0']:
  print(a[a.date<'2025'].tail(1).to_string())
  c=pd.read_csv(str(round(a[a.date<'2025'].nav.iloc[-1],2))+'2025'+name[3:]+'T.csv')
  b=pd.read_csv('2025'+name[3:]+'T.csv')
  print('seed-common',len(b.merge(c,on=['code','b','entry'])),len(c))
print(duckdb.sql("""select count(*),count(distinct code),count(distinct d),count(distinct security_id),count(*) filter(where st=1),count(*) filter(where ts=0) from 'MA/dev.parquet' where d between '2017-01-01' and '2026-09-24'""").fetchall())
