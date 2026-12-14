# python r2.py MA/dev.parquet ; duckdb 2.0.1, numpy, pandas
import sys,duckdb,hashlib,numpy as np,pandas as pd
f=sys.argv[1]
with open(f,'rb') as h:
 if hashlib.file_digest(h,'sha256').hexdigest()!='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0':raise ValueError('wrong development data')
q=duckdb.sql
duckdb.read_parquet(f).create_view('src')
q('set threads=2')
dates=pd.DatetimeIndex(q('select distinct d from src order by d').df().d)
codes=q('select distinct code from src order by code').df().code.to_numpy()
assert dates.max()==pd.Timestamp('2026-09-24')
z=q("""select dense_rank() over(order by d)-1 i,dense_rank() over(order by code)-1 j,
case when length(trim(sector))>0 then dense_rank() over(order by sector) else 0 end s,
cl/pc-1 r,op/pc-1 gap,op,amt,st=0 norm from src where ts=1 and amt>0 and op>0 and cl>0 and pc>0""").fetchnumpy()
# map ranks explicitly to traded dates/codes
I=pd.DatetimeIndex(q('select distinct d from src where ts=1 and amt>0 and op>0 and cl>0 and pc>0 order by d').df().d)
J=q('select distinct code from src where ts=1 and amt>0 and op>0 and cl>0 and pc>0 order by code').df().code
i=dates.get_indexer(I)[z['i']];j=pd.Index(codes).get_indexer(J)[z['j']]
assert len(np.unique(i*len(codes)+j))==len(i)
def mat(k):
 a=np.full((len(dates),len(codes)),np.nan)
 a[i,j]=np.ma.filled(z[k].astype(float),np.nan)
 return a
r,g,p,a,s,n=map(mat,'r gap op amt s norm'.split())
del z
L=[];E=[];last=-100
for d in range(len(dates)-12):
 if dates[d].year<2017 or d-last<=11:continue
 market=r[d,n[d]==1];breadth=(market<0).mean()
 if breadth<.8:continue
 last=d;t=d+1;b=t+1;e=t+11
 adv=a[t-19:t+1].mean(0);cum=(1+r[d])*(1+r[t])-1
 ok=(n[t-19:t+1]==1).all(0)&(adv>=2e7)&(s[t]>0)&(r[d]<=np.median(market))&(r[d]<0)&(r[t]>0)
 win=np.where(ok&(cum>=0))[0];lose=np.where(ok&(cum<0))[0]
 top=sorted(win,key=lambda k:-adv[k])[:2]
 y=np.prod(1+r[b:e],axis=0)*(1+g[e])/(1+g[b])-1
 y[np.any(abs(r[b:e])>.25,axis=0)|(abs(g[e])>.25)]=np.nan
 dif=[];near=[];cash=0;unknown=0
 for k in top:
  def pick(group):
   return min((h for h in group if s[t,h]==s[t,k]),key=lambda h:(abs(cum[h]),-adv[h]),default=None)
  u=pick(lose);w=pick(win)
  delta=y[k]-y[u] if u is not None else np.nan
  edge=y[w]-y[u] if u is not None else np.nan
  if np.isfinite(delta):dif.append(delta)
  if np.isfinite(edge):near.append(edge)
  qty=int(10000/(p[b,k]*1.005)/100)*100 if n[b,k]==1 and g[b,k]<.095 else 0
  paid=qty*p[b,k] if qty else 0
  if qty and paid+max(5,.005*paid)>10000:qty-=100;paid=qty*p[b,k]
  pnl=0
  if qty:
   if not np.isfinite(y[k]) or g[e,k]<=-.095:unknown+=1;pnl=np.nan
   else:
    proceeds=paid*(1+y[k]);pnl=proceeds-paid-max(5,paid*.005)-max(5,proceeds*.005)
  cash+=pnl
  L.append(dict(signal=dates[t],code=codes[k],two_day=cum[k],adv=adv[k],peer=codes[u] if u is not None else '',near=codes[w],diff=delta,edge=edge,buy=dates[b],open=p[b,k],qty=qty,exit=dates[e],exit_open=p[e,k],gross=y[k],pnl=pnl))
 E.append(dict(date=dates[d],breadth=breadth,n=len(win),slots=len(top),pairs=len(dif),diff=np.mean(dif) if dif else np.nan,edge=np.mean(near) if near else np.nan,allgross=np.nanmean(y[win]) if len(win) else np.nan,net=cash/20000,unknown=unknown))
D=pd.DataFrame(E);T=pd.DataFrame(L)
T.to_csv('slots.csv',index=False);D.to_csv('dates.csv',index=False)
print(len(codes),len(dates),len(D),len(T),D.pairs.sum(),D.unknown.sum(),(T.qty>0).sum())
print(D[['diff','edge','allgross','net']].agg(['count','mean','median']))
x=D['diff'].dropna().to_numpy();m=len(x)
ix=(np.random.default_rng(1215).integers(m,size=(10000,(m+3)//4,1))+np.arange(4))%m
print('CI',np.quantile(x[ix.reshape(10000,-1)[:,:m]].mean(1),[.025,.975]))
print(D.groupby(D.date.dt.year)[['diff','net']].mean())
