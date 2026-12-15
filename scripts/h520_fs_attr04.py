"""ATTR04 | frozen SHALLOW ranking transfer beyond B02; existing development only."""
import hashlib,json,math
from pathlib import Path
import numpy as np,pandas as pd,duckdb
np.seterr(all='ignore')
OUT=Path('attr04');OUT.mkdir(exist_ok=True)
def emit(tag,x):
    print(tag+' '+json.dumps(x,allow_nan=False,default=lambda o:o.item() if isinstance(o,np.generic) else str(o)),flush=True)
def roll(a,n,fn='mean'):
    return getattr(pd.DataFrame(a).rolling(n,min_periods=n),fn)().to_numpy()
def lag(a,n=1):
    b=np.roll(a,n,axis=0);b[:n]=np.nan;return b
emit('ATTR04_PROTOCOL',{'question':'does frozen absolute shallow ranking provide economic selection value outside 520? Not a rerun of M01-M07 within B02','pools':'B02 and ordinary repair MA5>=MA20 with all other B02 conditions unchanged; separate causal 20-session cooldown, reset at 2025 as ATTR03','ranking':'same fixed clean61 anchored depth; smaller depth first, ties turnover descending, amount descending, code ascending; no N flag or tuned cutoff. Primary compares top versus uniform among finite-depth eligible candidates, >=2 per date. Missing depth excluded equally from both arms before outcomes. Secondary full pool ranks missing depth last, no promotion based on secondary','endpoint':'same ATTR03 next open to signal+5 close, proportional 50bp per side, 20bp sensitivity; all eligible candidate endpoints complete on a date for primary; no replacing missing/blocked outcomes; no STOP8, account or compounding','primary':'ordinary pool date-equal top-minus-uniform in OLD (2017-24) and RECENT (2025-26), 5000 circular 20-exchange-session blocks, Bonferroni 97.5% intervals, seed52004. Report all years and fixed two-year blocks; matched calendar dates across pools descriptive only','gate':'ordinary OLD and RECENT each >=100 complete dates, >=80% coverage of matured dates with >=2 finite scores, both corrected lower bounds >0, recent top net >0, both 2025 and 2026 uplift positive. All required to justify further independent outside-520 validation; no live promotion. Old 4 block directions reported, not tuned','limits':'reused historical development; transfer is not independent chronological validation; no causal claim, and liquidity/style controls remain unverified outside B02. Source PIT and fill proxies not certified. No data after 2026-09-24 or sealed dates, no new parameter, no allocation changes'})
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
emit('ATTR04_DATA',{'rows':len(df),'codes':K,'sessions':N-a,'first':str(dates[a].date()),'last':str(dates[-1].date()),'warmup':a})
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


del h,l,v,t,u,prev,br,ma5,ma20,g1,g5,atr,room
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

def depth(k,j):
    if k<60 or not clean[k-60:k+1,j].all():return np.inf
    peak=k-35+np.argmax(x[k-35:k-9,j])
    return 1-np.min(x[peak+1:k-4,j])/x[peak,j]

last_b=np.full(K,-100);last_o=np.full(K,-100)
rows=[];counts={'B02_recent_raw':0,'B02_recent_cooled':0,'B02_recent_dates':0}
for k in range(a,N):
    if dates[k].year==2025 and dates[k-1].year==2024:
        last_b[:]=-100;last_o[:]=-100
    rb=np.flatnonzero(raw[k]);b=rb[k-last_b[rb]>=20];last_b[b]=k
    ro=np.flatnonzero(strict[k]);oo=ro[k-last_o[ro]>=20];last_o[oo]=k
    if dates[k].year>=2025 and k<N-1:
        counts['B02_recent_raw']+=len(rb);counts['B02_recent_cooled']+=len(b);counts['B02_recent_dates']+=int(len(b)>0)
    for name,ids in [('B02',b),('ORDINARY',oo)]:
        # Depth and rank are finalized before reading outcomes.
        dd={j:depth(k,j) for j in ids}
        order=sorted(ids,key=lambda j:(dd[j],-tr[k,j],-amt[k,j],codes[j]))
        for rank,j in enumerate(order,1):
            g,status=endpoint(k,j)
            rows.append((k,str(dates[k].date()),name,codes[j],k+5<N,status,g,dd[j] if np.isfinite(dd[j]) else np.nan,rank))
assert list(counts.values())==[4020,2651,398],counts
emit('ATTR04_PARITY',counts)
D=pd.DataFrame(rows,columns=['k','date','pool','code','mature','status','gross','depth','rank'])
D['year']=pd.to_datetime(D.date).dt.year
D['net']=net(D.gross);D['net20']=net(D.gross,20)
D.to_csv(OUT/'events.csv.gz',index=False,compression='gzip')
# Exact event/date parity to ATTR03 cohort, using preexisting frozen totals.
assert len(D)==28976 and int(D.mature.sum())==28889 and int((D.status=='OK').sum())==28435
P=[]
for (pool,k),g in D[D.mature].groupby(['pool','k']):
    finite=g[g.depth.notna()].sort_values('rank')
    for mode,v in [('FINITE',finite),('FULL',g.sort_values('rank'))]:
        # A full-pool secondary date still needs at least one real depth score.
        if len(v)<2 or not len(finite):continue
        row={'pool':pool,'mode':mode,'k':k,'date':g.date.iloc[0],'year':int(g.year.iloc[0]),'n':len(v),'full_n':len(g),'finite_n':len(finite),'complete':bool((v.status=='OK').all())}
        if row['complete']:
            top=v.iloc[0]
            for cost,col in [(50,'net'),(20,'net20')]:
                row[f'top{cost}']=float(top[col]);row[f'uniform{cost}']=float(v[col].mean())
                row[f'delta{cost}']=row[f'top{cost}']-row[f'uniform{cost}']
            row['top_loss8']=float(top.net<=-.08);row['uniform_loss8']=float((v.net<=-.08).mean())
            row['top_gain10']=float(top.net>=.10);row['uniform_gain10']=float((v.net>=.10).mean())
        P.append(row)
P=pd.DataFrame(P);P.to_csv(OUT/'days.csv',index=False)
def masks(g):
    return [('OLD',g.year<2025),('RECENT',g.year>=2025)]+[(f'{y}-{str(y+1)[-2:]}',(g.year>=y)&(g.year<=y+1)) for y in (2017,2019,2021,2023)]+[(str(y),g.year==y) for y in (2025,2026)]
def safe(x):return float(x) if np.isfinite(x) else None
metrics=['top50','uniform50','delta50','top20','uniform20','delta20','top_loss8','uniform_loss8','top_gain10','uniform_gain10']
summary={}
for (pool,mode),g in P.groupby(['pool','mode']):
    for period,mask in masks(g):
        h=g[mask];v=h[h.complete]
        z={'eligible_dates':len(h),'complete_dates':len(v),'coverage':len(v)/len(h) if len(h) else None,'mean_pool_n':safe(v.n.mean()),**{c:safe(v[c].mean()) for c in metrics}}
        summary[(pool,mode,period)]=z;emit('ATTR04_SUMMARY',{'pool':pool,'mode':mode,'period':period,**z})
q=P[(P.pool=='ORDINARY')&(P['mode']=='FINITE')&P.complete]
cut=int(np.searchsorted(dates,pd.Timestamp('2025-01-01')))
rng=np.random.default_rng(52004)
def boot(lo,hi):
    v=q.set_index('k').delta50.reindex(np.arange(lo,hi+1)).to_numpy()
    n=len(v);out=[]
    for _ in range(20):
        ix=(rng.integers(0,n,size=(250,math.ceil(n/20),1))+np.arange(20)).reshape(250,-1)[:,:n]%n
        out.extend(np.nanmean(v[ix],axis=1))
    z=np.asarray(out);z=z[np.isfinite(z)]
    return np.quantile(z,[.0125,.9875]).tolist() if len(z) else None
ci={'OLD':boot(a,cut-1),'RECENT':boot(cut,N-1)}
old=summary['ORDINARY','FINITE','OLD'];recent=summary['ORDINARY','FINITE','RECENT']
checks={'dates':min(old['complete_dates'],recent['complete_dates'])>=100,'coverage':min(old['coverage'] or 0,recent['coverage'] or 0)>=.8,'old_adjusted_lower_positive':ci['OLD'] is not None and ci['OLD'][0]>0,'recent_adjusted_lower_positive':ci['RECENT'] is not None and ci['RECENT'][0]>0,'recent_top_positive':(recent['top50'] or 0)>0,'annual_directions_positive':all((summary['ORDINARY','FINITE',str(y)]['delta50'] or 0)>0 for y in (2025,2026))}
decision={'ordinary_ci_adjusted':ci,'checks':checks,'advance_outside_520_validation':all(checks.values()),'alpha_validated':False}
# Same-calendar-day comparison not matched or causal.
w=P[(P['mode']=='FINITE')&P.complete].pivot(index='k',columns='pool',values='delta50').dropna()
w['year']=pd.DatetimeIndex(dates[w.index.to_numpy(int)]).year
for period,mask in masks(w):
    v=w[mask];emit('ATTR04_COMMON',{'period':period,'dates':len(v),'B02_delta':safe(v.B02.mean()),'ordinary_delta':safe(v.ORDINARY.mean()),'ordinary_minus_B02':safe((v.ORDINARY-v.B02).mean())})
emit('ATTR04_DECISION',decision)
(OUT/'summary.json').write_text(json.dumps({'summaries':[{'pool':p,'mode':m,'period':t,**s} for (p,m,t),s in summary.items()],'decision':decision},allow_nan=False,indent=2))
emit('ATTR04_COMPLETE',{'events':len(D),'date_rows':len(P),'no_sealed_dates':True,'no_strategy_change':True})
