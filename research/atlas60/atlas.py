import sys,duckdb,hashlib,numpy as np,pandas as pd
with open(sys.argv[1],'rb') as f:
 if hashlib.file_digest(f,'sha256').hexdigest()!='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0':raise ValueError('wrong dataset')
q=duckdb.sql
q("set threads=3")
duckdb.read_parquet(sys.argv[1]).create_view('src')
D=pd.DatetimeIndex(q('select distinct d from src order by d').df().d)
C=q('select distinct code from src order by code').df().code.to_numpy()
assert str(D[-1].date())=='2026-09-24'
ij=q('select dense_rank() over(order by d)-1 i,dense_rank() over(order by code)-1 j,rowid2 from (select d,code,row_number() over() rowid2 from src) order by rowid2').fetchnumpy()
i,j=ij['i'],ij['j']
assert len(np.unique(i*len(C)+j))==len(i)
def mat(expr):
 x=q('select ('+expr+')::double x from src').fetchnumpy()['x']
 a=np.full((len(D),len(C)),np.nan);a[i,j]=np.ma.filled(x,np.nan);return a
R,G,P,A,V,H,L,K,N,U=map(mat,['cl/pc-1','op/pc-1','op','amt','vol','hi','lo','cl','ts=1 and amt>0 and op>0 and cl>0 and pc>0 and st=0','tr'])
S=mat('case when length(trim(sector))>0 then hash(sector)%1000000000000 else 0 end')
M=np.nanmean(np.where(N==1,R,np.nan),axis=1)
av=lambda x:x.mean(0)
def corr(x,y):
 x=x-av(x);y=y-av(y);return av(x*y)/(x.std(0)*y.std(0))
def beta(x,y):return av((x-av(x))*(y-av(y)))/y.var()
def cond(x,m):return np.where(m,x,0).sum(0)/m.sum(0)
np.seterr(all='ignore')
log=[];trades=[]
for t in range(D.searchsorted('2017-01-01'),len(D)-21,21):
 w=slice(t-59,t+1);a20=slice(t-19,t+1)
 ids=np.where((N[w]==1).all(0)&(S[t]>0)&(K[t]<=49)&(av(A[a20])>=2e7)&(U[t]>0))[0]
 def cut(x):return x[a20][:,ids]
 r,g,o,a,v,h,l,k=map(cut,[R,G,P,A,V,H,L,K])
 b=k/o-1;z=np.where(h>l,(k-l)/(h-l),.5)
 x=R[w][:,ids];m=M[w,None];order=m[:,0].argsort()
 f=[av(b-g),cond(b,g<0),cond(b,g>0),corr(b[:-1],g[1:]),av(z-.5),av(k*v/a-1),av(np.where(h>l,(np.minimum(o,k)-l-h+np.maximum(o,k))/(h-l),0)),-av(abs(g)),-r.max(0),-av(((r-av(r))/r.std(0))**3),-corr(abs(r),np.log(a)),-((a/a.sum(0))**2).sum(0),-av(v%100==0),-av(np.rint(k*100)%10==0),-beta(x[order[:10]],m[order[:10]]),beta(x[order[-10:]],m[order[-10:]]),corr(x[1:],m[:-1])-corr(x[:-1],m[1:]),-cond(x<0,m>0),np.min([av(x[D[w].weekday==day]) for day in range(5)],axis=0)]
 path=(1+x).cumprod(0);f.append(av(path[-20:]>path[:40].max(0)))
 X=np.stack([np.log(av(a)),(1+r).prod(0)-1,r.std(0),np.log(k[-1]*v[-1]/U[t,ids])],1);X=(X-av(X))/X.std(0)
 def leg(j):
  u=t+1;e=t+21
  if N[u,j]!=1 or G[u,j]>=.095:return 0.,0
  qty=int(5000/(100*P[u,j]*1.005))*100
  if not qty:return 0.,0
  cost=P[u,j]*qty
  if G[e,j]<=-.095 or not (A[u:e+1,j]>0).all() or not (P[u:e+1,j]>0).all():return np.nan,qty
  sale=cost*(1+R[u:e,j]).prod()*(1+G[e,j])/(1+G[u,j])
  return (sale-cost-max(5,cost*.005)-max(5,sale*.005))/5000,qty
 for num,y in enumerate(f,1):
  valid=np.where(np.isfinite(y))[0];sel=valid[np.argsort(-y[valid],kind='stable')[:4]]
  group=S[t,ids];aa=[];bb=[];ties=(y==y[sel[-1]]).sum()
  for j in sel:
   pool=np.where(group==group[j])[0];pool=pool[~np.isin(pool,sel)]
   s1,q1=leg(ids[j]);s2,q2=np.nan,0;peer='';dist=np.nan
   if len(pool):
    dd=np.linalg.norm(X[pool]-X[j],axis=1);p=pool[dd.argmin()];dist=dd.min()
    s2,q2=leg(ids[p]);peer=C[ids[p]]
   aa.append(s1);bb.append(s2)
   trades.append([num,D[t],C[ids[j]],y[j],peer,dist,q1,q2,s1,s2])
  log.append([num,D[t],np.mean(aa),np.mean(bb),ties,np.isnan(aa).sum(),len(ids)])
T=pd.DataFrame(trades,columns='id date stock score peer distance qty peer_qty net peer_net'.split())
T.to_csv('pairs.csv',index=False)
B=pd.DataFrame(log,columns='id date net ref tie unresolved universe'.split());B['diff']=B.net-B.ref;B.to_csv('batches.csv',index=False)
rng=np.random.default_rng(1215);rows=[]
for no,d in B.groupby('id'):
 x=d['diff'].dropna().to_numpy();n=len(x)
 ix=(rng.integers(n,size=(10000,(n+3)//4,1))+np.arange(4))%n
 boot=x[ix.reshape(10000,-1)[:,:n]].mean(1)
 p=(1+sum(boot-x.mean()>=x.mean()))/10001
 rows.append([no,len(d),n,d.net.count(),d.net.mean(),d.dropna().net.mean(),d.dropna().ref.mean(),x.mean(),*np.quantile(boot,[.025,.975]),*d.groupby(d.date.dt.year>=2022)['diff'].mean(),p,d.unresolved.sum(),(d.tie>4).sum()])
F=pd.DataFrame(rows,columns='id total matched known abs_net pair_net ref diff lo hi early late p unresolved ties_gt4'.split()).sort_values('p')
F['holm']=np.minimum(1,(F.p*np.arange(20,0,-1)).cummax())
F.sort_values('id').to_csv('scores.csv',index=False)
print(F.round(4).to_string(index=False))

