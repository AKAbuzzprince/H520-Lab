"""ATTR03 | fixed endpoint, distribution and ecology attribution; development only."""
import hashlib,json,math
from pathlib import Path
import numpy as np,pandas as pd,duckdb
np.seterr(all='ignore')
OUT=Path('attr03');OUT.mkdir(exist_ok=True)
def emit(tag,x):
    print(tag+' '+json.dumps(x,allow_nan=False,default=lambda o:o.item() if isinstance(o,np.generic) else str(o)),flush=True)
def roll(a,n,fn='mean'):
    return getattr(pd.DataFrame(a).rolling(n,min_periods=n),fn)().to_numpy()
def lag(a,n=1):
    b=np.roll(a,n,axis=0);b[:n]=np.nan;return b
emit('ATTR03_PROTOCOL',{'scope':'existing frozen historical development through 2026-09-24; no new data or tuning','pools':'B02 and strict ordinary repair MA5>=MA20, all other conditions identical; each independently cooled 20 sessions, continuous 2017-24 then 2025 reset as frozen B02 development','returns':'next open to signal+5 close, exact ATTR02 gate and proportional 50bp each side, 20bp sensitivity; no replacement, no STOP8 or account constraints. Date equal among complete endpoints, and all-candidate complete dates separately','decomposition':'arithmetic net return contributions of disjoint fixed bins <=-8%, (-8%,0), [0,10%), >=10%; exact gross minus net fee drag; separate log return path attribution open-to-close vs subsequent overnight, on same complete five-bar paths; non-ST 10% upper-limit close proxy as descriptive flag, not actual queue evidence','compare':'2017-24 vs 2025-26, 2025/2026 separately, 2-year blocks; ordinary repair is an unmatched composition comparator, NOT causal. Common complete days only for paired pool comparison. F/S top picks from full cooled pool before outcomes; complete both top picks no replacement','inference':'three fixed changes in B02 date-weighted net, >=10% contribution, <=-8% contribution, 5000 circular 20-session blocks, Bonferroni 98.333% intervals, seed52003; overlapping history exploratory','ecology':'one frozen observable: trailing 20 exchange sessions daily cross-sectional fraction >=+5% minus <=-5% (active non-ST continuous adjusted close returns). Same-day available close only. Report continuous slope and correlation of B02 date net, old/recent separately; no threshold selection, no switch or promotion','limits':'exact exchange limits, identity and adjustment continuity not fully certified; blocked/missing outcomes do not equal zero; path attribution descriptive, not causal; all periods reused development'})
paths=list(Path('MA').rglob('dev.parquet'));assert len(paths)==1
p=paths[0]
assert hashlib.file_digest(open(p,'rb'),'sha256').hexdigest()=='46b2791b61eff3c8cd63183a5ab09c12c723f5c80cdcc5daf1af6839507596d0'
cdb=duckdb.connect()
df=cdb.execute("select code,d,op,hi,lo,cl,pc,vol,tr,amt,ts,st,fac,sector from read_parquet(?) where d between '2016-09-01' and '2026-09-24' order by code,d",[str(p)]).df()
assert not df.duplicated(['code','d']).any() and df.d.max()==pd.Timestamp('2026-09-24')
i,dates=pd.factorize(df.d,sort=True);j,codes=pd.factorize(df.code,sort=True)
N,K=len(dates),len(codes)
a=int(np.searchsorted(dates,pd.Timestamp('2017-01-01')))
def mat(k):
    x=np.full((N,K),np.nan);x[i,j]=df[k].to_numpy();return x
o,h,l,c,p0,v,t,u,z,s,f=map(mat,'op hi lo cl pc vol tr amt ts st fac'.split())
emit('ATTR03_DATA',{'rows':len(df),'codes':K,'sessions':N-a,'first':str(dates[a].date()),'last':str(dates[-1].date()),'warmup':a})
del df,i,j
good=(z==1)&(o>0)&(c>0)&(p0>0)&(h>=np.maximum(o,c))&(l<=np.minimum(o,c))&(l>0)&(v>0)&(u>0)&(t>=0)&(t<=100)&(f>0)
x=np.where(good,c*f,np.nan);prev=lag(x)
br=(abs(p0*f/prev-1)>.005)&good&(lag(z)==1)
ma5=roll(x,5);ma20=roll(x,20)
g5=100*(x/lag(x,5)-1);g1=100*(x/prev-1)
tr=roll(t,20);amt=roll(u,20);vr=roll(v,5)/roll(v,20)
base=good&(s==0)&(roll((good&~br)*1.,21)==1)&(g5>0)&(g5<3)&(x>ma5)&np.isfinite(ma20)
raw=base&(ma5<ma20)&(tr>=4)&(vr>=.8)
ordinary=base&(ma5>=ma20)
strict=ordinary&(tr>=4)&(vr>=.8)
assert not (raw&ordinary).any()
atr=roll(np.maximum((h-l)*f,np.maximum(abs(h*f-prev),abs(l*f-prev))),14)/x
room=lag(roll(np.where(good&np.isfinite(prev)&~br&(t>0),h*f,np.nan),60,'max'))/x-1
clean=good&(s==0)&~br&np.isfinite(prev)&(t>0)

# Compute market tail balance using only known close returns.
# Return eligibility requires normal two adjacent bars and no factor bridge.
market_valid=good&(s==0)&np.isfinite(prev)&~br&(lag(z)==1)
ret=x/prev-1
den=market_valid.sum(axis=1)
daily_tail=np.where(den>0,(((ret>=.05)&market_valid).sum(axis=1)-((ret<=-.05)&market_valid).sum(axis=1))/den,np.nan)
ecology=pd.Series(daily_tail).rolling(20,min_periods=20).mean().to_numpy()
del ret,market_valid,h,l,v,t,u,prev,br,ma5,ma20,g1,g5
def endpoint(k,j):
    e=k+1;h=k+5
    if h>=N:return np.nan,'IMMATURE'
    # No day-of-entry close/volume is used in the opening gate.
    if not (z[e,j]==1 and s[e,j]==0 and np.isfinite(o[e,j]) and o[e,j]>0 and p0[e,j]>0 and f[e,j]>0):
        return np.nan,'ENTRY_UNAVAILABLE'
    upper=math.floor(p0[e,j]*110+.50000001)/100
    cap=math.floor(c[k,j]*110+.50000001)/100
    if o[e,j]>=upper-1e-8 or o[e,j]>cap+1e-8:return np.nan,'ENTRY_LIMIT'
    if not (good[h,j] and s[h,j] in (0,1)):return np.nan,'EXIT_UNAVAILABLE'
    lower=math.floor(p0[h,j]*(95 if s[h,j]==1 and dates[h]<pd.Timestamp('2026-07-06') else 90)+.50000001)/100
    if c[h,j]<=lower+1e-8:return np.nan,'EXIT_LIMIT'
    gross=x[h,j]/(o[e,j]*f[e,j])-1
    return (float(gross),'OK') if np.isfinite(gross) else (np.nan,'INVALID_RETURN')
def net(r,bps=50):return (1+r)*(1-bps/10000)/(1+bps/10000)-1

def path(k,j,gross):
    e=k+1;h=k+5
    if not (good[e:h+1,j].all() and np.isfinite(f[e:h+1,j]).all()):return (np.nan,np.nan,np.nan)
    op=o[e:h+1,j]*f[e:h+1,j];cl=x[e:h+1,j]
    if not (np.isfinite(op).all() and np.isfinite(cl).all() and (op>0).all() and (cl>0).all()):return (np.nan,np.nan,np.nan)
    intra=float(np.log(cl/op).sum());overn=float(np.log(op[1:]/cl[:-1]).sum())
    assert abs(intra+overn-np.log1p(gross))<1e-8
    upper=np.floor(p0[e:h+1,j]*110+.50000001)/100
    limit=bool(((s[e:h+1,j]==0)&(c[e:h+1,j]>=upper-1e-8)).any())
    return intra,overn,float(limit)
def depth(k,j):
    if k<60 or not clean[k-60:k+1,j].all():return np.inf
    peak=k-35+np.argmax(x[k-35:k-9,j])
    return 1-np.min(x[peak+1:k-4,j])/x[peak,j]
last_b=np.full(K,-100);last_o=np.full(K,-100)
records=[];counts={'B02_recent_raw':0,'B02_recent_cooled':0,'B02_recent_dates':0}
for k in range(a,N):
    recent=dates[k].year>=2025
    if dates[k].year==2025 and dates[k-1].year==2024:
        last_b[:]=-100;last_o[:]=-100
    rb=np.flatnonzero(raw[k]);b=rb[k-last_b[rb]>=20];last_b[b]=k
    ro=np.flatnonzero(strict[k]);control=ro[k-last_o[ro]>=20];last_o[control]=k
    if recent and k<N-1:
        counts['B02_recent_raw']+=len(rb);counts['B02_recent_cooled']+=len(b);counts['B02_recent_dates']+=int(len(b)>0)
    # The rank is determined before any return/endpoint is evaluated.
    if len(b):
        q=b[tr[k,b]>=np.median(tr[k,b])]
        q=q[np.isfinite(room[k,q])]
        if len(q):q=q[room[k,q]<np.median(room[k,q])]
        F=sorted(q,key=lambda j:(-atr[k,j] if np.isfinite(atr[k,j]) else np.inf,-tr[k,j],-amt[k,j],codes[j]))
        S=sorted(b,key=lambda j:(depth(k,j),-tr[k,j],-amt[k,j],codes[j]))
    else:F=[];S=[]
    for name,ids in [('B02',b),('ORDINARY',control)]:
        for j in ids:
            g,status=endpoint(k,j)
            intra,overn,lim=path(k,j,g) if status=='OK' else (np.nan,np.nan,np.nan)
            records.append((k,str(dates[k].date()),name,codes[j],k+5<N,status,g,intra,overn,lim,ecology[k],name=='B02' and len(F)>0 and j==F[0],name=='B02' and len(S)>0 and j==S[0]))
emit('ATTR03_PARITY',counts)
assert list(counts.values())==[4020,2651,398],counts
D=pd.DataFrame(records,columns=['k','date','pool','code','mature','status','gross','log_intraday','log_overnight','upper_proxy','ecology','Ftop','Stop'])
D['year']=pd.to_datetime(D.date).dt.year
D['net']=net(D.gross)
D['net20']=net(D.gross,20)
D['fee_drag']=D.gross-D.net
D['low_tail']=D.net.where(D.net<=-.08,0).where(D.net.notna())
D['mid_loss']=D.net.where((D.net>-.08)&(D.net<0),0).where(D.net.notna())
D['mid_gain']=D.net.where((D.net>=0)&(D.net<.10),0).where(D.net.notna())
D['high_tail']=D.net.where(D.net>=.10,0).where(D.net.notna())
D['low_prob']=(D.net<=-.08).astype(float).where(D.net.notna())
D['high_prob']=(D.net>=.10).astype(float).where(D.net.notna())
D.to_csv(OUT/'events.csv.gz',index=False,compression='gzip')
M=D[D.mature].copy()
Q=M[M.status=='OK'].copy()
cols=['gross','net','net20','fee_drag','low_tail','mid_loss','mid_gain','high_tail','low_prob','high_prob','ecology']
def safe(x):
    return float(x) if np.isfinite(x) else None
def daily(g):
    return g.groupby('k')[cols].mean()
def stats(g):
    q=g[g.status=='OK'];d=daily(q)
    if not len(d):return {'mature':len(g),'complete':0,'dates':0,'coverage':0.0,'status_counts':g.status.value_counts().to_dict()}
    v=d.mean()
    assert abs(v.net-(v.low_tail+v.mid_loss+v.mid_gain+v.high_tail))<1e-9
    assert abs(v.gross-v.net-v.fee_drag)<1e-9
    z=q[q.log_intraday.notna()&q.log_overnight.notna()]
    pathd=z.groupby('k')[['log_intraday','log_overnight','upper_proxy']].mean()
    assert len(z)==0 or np.allclose(z.log_intraday+z.log_overnight,np.log1p(z.gross),atol=1e-8,rtol=0)
    full=g.groupby('k').status.apply(lambda a:(a=='OK').all())
    ds=d[d.index.isin(full[full].index)]
    return {'mature':len(g),'complete':len(q),'dates':len(d),'coverage':len(q)/len(g),'status_counts':g.status.value_counts().to_dict(),'date_equal':{k:safe(v0) for k,v0 in v.items()},'all_candidate_complete_dates':len(ds),'all_candidate_complete_net':safe(ds.net.mean()),'path_complete':len(z),'path_dates':len(pathd),'path_date_equal':{k:safe(v0) for k,v0 in pathd.mean().items()}}
def masks(g):
    return [('OLD',g.year<2025),('RECENT',g.year>=2025)]+[(f'{y}-{str(y+1)[-2:]}',(g.year>=y)&(g.year<=y+1)) for y in (2017,2019,2021,2023)]+[(str(y),g.year==y) for y in (2025,2026)]
summary=[]
for pool,g in M.groupby('pool'):
    for period,mask in masks(g):
        res={'pool':pool,'period':period,**stats(g[mask])}
        summary.append(res);emit('ATTR03_POOL',res)
# Strict paired full-date support for two top picks and uniform baseline.
P=[]
for k,g in M[M.pool=='B02'].groupby('k'):
    if not (g.status=='OK').all() or g.Ftop.sum()!=1 or g.Stop.sum()!=1:continue
    f0=g[g.Ftop].iloc[0];s0=g[g.Stop].iloc[0]
    row={'k':k,'year':int(g.year.iloc[0]),'uniform':float(g.net.mean()),'F':float(f0.net),'S':float(s0.net)}
    for col in ['low_tail','mid_loss','mid_gain','high_tail','gross','fee_drag']:
        row['combo_'+col]=float((f0[col]+s0[col])/2)
    P.append(row)
P=pd.DataFrame(P)
if len(P):
    P['combo']=(P.F+P.S)/2;P['increment']=P.combo-P.uniform
    P.to_csv(OUT/'rank_complete.csv',index=False)
    for period,mask in masks(P):
        v=P[mask];emit('ATTR03_RANK',{'period':period,'dates':len(v),**{k:safe(x) for k,x in v.drop(columns=['k','year']).mean().items()}})
# Both pools all-candidate complete on same day: descriptive benchmark only.
daily_complete={}
for pool,g in M.groupby('pool'):
    gooddays=g.groupby('k').status.apply(lambda a:(a=='OK').all())
    daily_complete[pool]=daily(g[g.k.isin(gooddays[gooddays].index)])
pair=daily_complete['B02'].join(daily_complete['ORDINARY'],lsuffix='_B02',rsuffix='_ORD',how='inner')
pair['year']=pd.DatetimeIndex(dates[pair.index.to_numpy(int)]).year
for period,mask in masks(pair):
    p0p=pair[mask]
    emit('ATTR03_COMMON',{'period':period,'dates':len(p0p),'B02':safe(p0p.net_B02.mean()),'ordinary':safe(p0p.net_ORD.mean()),'delta':safe((p0p.net_B02-p0p.net_ORD).mean())})
pair.to_csv(OUT/'common_pool_days.csv')
# Primary fixed three contrasts; keep full exchange calendar, missing dates NaN.
b=daily(Q[Q.pool=='B02'])
cut=int(np.searchsorted(dates,pd.Timestamp('2025-01-01')))
rng=np.random.default_rng(52003)
endpoints=['net','high_tail','low_tail']
def boot(lo,hi):
    v=b[endpoints].reindex(np.arange(lo,hi+1)).to_numpy()
    n=len(v);out=[]
    for j in range(0,5000,250):
        ix=(rng.integers(0,n,size=(250,math.ceil(n/20),1))+np.arange(20)).reshape(250,-1)[:,:n]%n
        out.append(np.nanmean(v[ix],axis=1))
    return np.concatenate(out)
rr=boot(cut,N-1);oo=boot(a,cut-1);delta=rr-oo
contrasts={}
for j,col in enumerate(endpoints):
    v=delta[:,j];v=v[np.isfinite(v)]
    obs=float(b.loc[b.index>=cut,col].mean()-b.loc[b.index<cut,col].mean())
    contrasts[col]={'change':obs,'adjusted_ci':np.quantile(v,[.025/3,1-.025/3]).tolist(),'valid':len(v)}
emit('ATTR03_CHANGE',contrasts)
# Frozen observable continuous association; no threshold or strategy decision.
for period,mask in [('OLD',b.index<cut),('RECENT',b.index>=cut)]:
    z=b[mask][['net','ecology']].dropna()
    xx=z.ecology.to_numpy();yy=z.net.to_numpy()
    corr=float(np.corrcoef(xx,yy)[0,1]) if len(z)>1 and xx.std()>0 and yy.std()>0 else np.nan
    slope=float(np.cov(xx,yy,ddof=1)[0,1]/np.var(xx,ddof=1)) if len(z)>1 and xx.std()>0 else np.nan
    emit('ATTR03_ECOLOGY',{'period':period,'dates':len(z),'correlation':safe(corr),'net_slope_per_one_unit_tail_balance':safe(slope),'status':'descriptive no significance or market gate'})
(OUT/'summary.json').write_text(json.dumps({'pool_summaries':summary,'contrasts':contrasts,'counts':counts},allow_nan=False,indent=2))
emit('ATTR03_COMPLETE',{'event_rows':len(D),'mature':len(M),'complete':len(Q),'no_sealed_dates':True,'no_strategy_change':True})
