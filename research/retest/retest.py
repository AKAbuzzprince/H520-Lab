import numpy as np,pandas as pd,duckdb,sys,hashlib
with open(sys.argv[1],'rb') as f:
 if hashlib.file_digest(f,'sha256').hexdigest()!='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0':raise ValueError
duckdb.read_parquet(sys.argv[1]).create_view('src')
q=duckdb.sql;q('set threads=3')
D=pd.DatetimeIndex(q('select distinct d from src order by d').df().d)
C=q('select distinct code from src order by code').df().code.to_numpy()
assert str(D[-1].date())=='2026-09-24'
z=q("""select dense_rank() over(order by d)-1 i,dense_rank() over(order by code)-1 j,
case when length(trim(sector))>0 then dense_rank() over(order by sector) else 0 end s,
cl,pc,op,lo,vol,amt,st=0 and ts=1 and vol>0 and amt>0 and op>0 and cl>0 and lo>0 and pc>0 ok,
ts=1 and amt>0 and op>0 and pc>0 and cl>0 trade from src""").fetchnumpy()
i,j=z.pop('i'),z.pop('j')
assert len(np.unique(i*len(C)+j))==len(i)
def mat(k):
 a=np.full((len(D),len(C)),np.nan);a[i,j]=np.ma.filled(z.pop(k).astype(float),np.nan);return a
s,c,p,o,l,v,a,n,h=map(mat,'s cl pc op lo vol amt ok trade'.split())
np.seterr(all='ignore')
r=c/p;g=o/p
chain=np.nancumprod(np.where(h==1,r,1),axis=0)
bad=np.cumsum(h!=1,axis=0)
days=[];slots=[];events=[];nextday=0;H=[1,3,5,10,20,40,60];control=[]
for t in range(D.searchsorted('2017-01-01'),len(D)-61):
 adv=a[t-19:t+1].mean(0)
 k=np.where((n[t-20:t+1]==1).all(0)&(adv>=2e7)&(c[t]<=49)&(abs(p[t-9:t+1]/c[t-10:t]-1)<=.0051).all(0))[0]
 w=t-1-chain[t-10:t][::-1,k].argmin(0)
 anchor=chain[w,k]
 mask=(w<t-1)&(r[w,k]<1)&(chain[t-1,k]>anchor)&(l[t,k]/c[t,k]*chain[t,k]<anchor*(1-1e-10))
 k,w,anchor=k[mask],w[mask],anchor[mask]
 group=(v[t,k]<v[w,k]).astype(int)+2*(chain[t,k]>anchor*(1+1e-10))
 b=t+1
 def gross(e,k):
  return np.where((bad[e,k]==bad[t,k]),chain[e-1,k]/chain[t,k]*g[e,k]/g[b,k]-1,np.nan)
 Y=np.array([gross(b+u,k) for u in H])
 for u,y in zip(H,Y):
  vals=[]
  for j in range(4):
   qy=y[group==j];ok=np.isfinite(qy)
   vals.extend([len(qy),ok.sum(),qy[ok].mean() if ok.any() else np.nan])
  days.append([D[t],u]+vals)
 events.append(pd.DataFrame(dict(t=D[t],code=C[k],anchor_date=D[w],group=group,ratio=v[t,k]/v[w,k],**{'y'+str(u):y for u,y in zip(H,Y)})))
 # pooled industry x date within transform
 m=(group>=2)&np.isfinite(Y[3])&(s[t,k]>0)
 z=k[m]
 if len(z):
  X=np.stack([group[m]-2,r[t,z]-1,chain[t-1,z]/chain[t-6,z]-1,r[t-19:t+1,z].std(0),np.log(adv[z]),np.log(c[t,z]),Y[3,m]],1)
  _,idx=np.unique(s[t,z],return_inverse=True)
  means=np.zeros((idx.max()+1,X.shape[1]));np.add.at(means,idx,X)
  X-=(means/np.bincount(idx)[:,None])[idx]
  control.append(X.T@X)
 if t<nextday or not (group==3).any():continue
 nextday=b+10
 for j in sorted(np.where(group==3)[0],key=lambda j:-adv[k[j]])[:4]:
  z=k[j];qty=int(5000/(o[b,z]*1.005)/100)*100 if n[b,z]==1 and g[b,z]<1.095 else 0
  def ret(e):
   if not qty:return 0.
   if g[e,z]<=.905:return np.nan
   cost=qty*o[b,z];sale=cost*(1+gross(e,z))
   return (sale-cost-max(5,.005*cost)-max(5,.005*sale))/5000
  early=next((d+1 for d in range(b,b+10) if h[d,z]==1 and chain[d,z]<anchor[j]*(1-1e-10)),b+10)
  slots.append([D[t],C[z],D[b],qty,D[b+10],D[early],ret(b+10),ret(early)])
pd.concat(events).to_csv('events_retest.csv.gz',index=False,compression={'method':'gzip','mtime':0})
F=pd.DataFrame(days,columns=['date','h']+[x+y for x in 'ABCD' for y in ['n','ok','']])
F.to_csv('path.csv',index=False)
Z=F.dropna().copy();Z['DC']=Z.D-Z.C;Z['DB']=Z.D-Z.B;Z['I']=Z.D-Z.C-Z.B+Z.A
print('codes',len(C),'dates',len(F)//7)
print(F[F.h==10].sum(numeric_only=True))
print(Z.groupby('h').size());print(Z.groupby('h')[list('ABCD')+['DC','DB','I']].mean()*100)
Z=Z[Z.h==10];print(Z.groupby(Z.date.dt.year>=2022)[['DC','DB','I']].mean()*100)
X=F[F.h==10][list('ABCD')].to_numpy();N=len(X)
X[np.isnan(X).any(1)]=np.nan
rng=np.random.default_rng(1215);boots=[]
for _ in range(100):
 ix=(rng.integers(N,size=(100,(N+59)//60,1))+np.arange(60))%N
 A,B,C,D=np.nanmean(X[ix.reshape(100,-1)[:,:N]],axis=1).T
 boots.extend(np.stack([D-C,D-B,D-C-B+A],1))
print('CI pp',np.quantile(boots,[.025/3,1-.025/3],axis=0)*100)
S=sum(control);print('adjusted DC pp',np.linalg.lstsq(S[:-1,:-1],S[:-1,-1],rcond=None)[0][0]*100)
T=pd.DataFrame(slots,columns='t code buy qty planned early fixed fail'.split())
T.to_csv('seats.csv',index=False)
W=T.groupby('t')[['fixed','fail']].agg(lambda x:x.sum(skipna=False)/4)
print(len(T),sum(T.qty>0),len(W),T[['fixed','fail']].isna().sum())
W=W.dropna()*100;print('paired',len(W),W.mean(),W.median(),(W.fail-W.fixed).mean())

