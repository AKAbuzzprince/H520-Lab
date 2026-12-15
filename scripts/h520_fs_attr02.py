"""ATTR02: frozen B02 incremental price-state value, development-only.
Uses existing hash-pinned MA extract, 2016-09-01 warmup through 2026-09-24.
No historical tuning, no account selection, no new data/holdout requests.
"""
import hashlib,json,math
from pathlib import Path
import numpy as np,pandas as pd,duckdb
np.seterr(all='ignore')
OUT=Path('attr02');OUT.mkdir(exist_ok=True)
def emit(tag,obj):
    print(tag+' '+json.dumps(obj,allow_nan=False,default=lambda o:o.item() if isinstance(o,np.generic) else str(o)),flush=True)
def roll(a,n,fn='mean'):
    return getattr(pd.DataFrame(a).rolling(n,min_periods=n),fn)().to_numpy()
def lag(a,n=1):
    b=np.roll(a,n,axis=0);b[:n]=np.nan;return b
def mean(x):
    return float(np.mean(x)) if len(x) else None
FEATURES=['log_float_cap_proxy','log_amount20','turn20','sigma20','g1','g5','g20','g60','log_volume_ratio']
SEED=52002
COST=.005
MAX_COORD=1.5
MAX_RMS=.75
BLOCK=20
B=5000
emit('ATTR02_PROTOCOL',{'primary':'cooled B02 vs same-date same-industry ordinary repair (MA5>=MA20), all other B02 constraints identical; secondary ordinary repair without turn20/volume-ratio cut, same calipers','features':FEATURES,'matching':'one nearest standardized Euclidean neighbor with replacement; exact PIT industry, standardization on same-day broad repair risk set, population SD; coordinate <=1.5 and RMS<=0.75, lexicographic code tie; no outcomes in matching; unknown industry excluded','cooldown':'B02 raw events causally cooled 20 sessions, no outcome replacement; matched controls observations not account entries and not cooled','endpoint':'next open through signal+5 close, 50bp per side proportional, 20bp descriptive; opening and closing limit/status proxy; missing or blocked endpoints retained as missing; no STOP8, lot sizing or compounding','primary_inference':'recent matched date-equal contrast and recent minus 2017-24 contrast, two-endpoint Bonferroni 97.5% intervals, 5000 circular 20-session blocks on exchange calendar; 2025 and 2026 separately; historical inference exploratory','gate':'primary recent at least 100 complete matched dates, >=60% complete treated event coverage among matured cooled B02, absolute paired standardized mean difference <=0.10 each, recent mean net >0, adjusted lower bound contrast >0, both 2025 and 2026 positive contrast; adaptation additionally requires adjusted lower bound recent-old >0; secondary cannot rescue primary','limits':'observational reused development, no causal claim or proof of independent alpha, no tuning or promotion; float cap proxy not true market capitalization; complete-pair attrition may be informative'})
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
ind=np.full((N,K),-1,np.int32)
ind[i,j]=pd.factorize(df.sector,sort=True)[0]
emit('ATTR02_DATA',{'rows':len(df),'codes':K,'sessions':N-a,'first':str(dates[a].date()),'last':str(dates[-1].date()),'warmup':a})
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
# Matrix feature standardization uses signal-day observations only.
features=[np.log(c*v/(t/100)),np.log(amt),tr,roll(g1,20,'std'),g1,g5,100*(x/lag(x,20)-1),100*(x/lag(x,60)-1),np.log(vr)]
del h,l,v,u,t,prev,br,ma5,ma20
last=np.full(K,-100)
last_recent=np.full(K,-100)
counts={'historical_raw':0,'historical_cooled':0,'recent_reset_raw':0,'recent_reset_cooled':0,'recent_reset_dates':0}
records=[];rank_records=[]
# No future values are read by match or rank construction.
def pick(b,k,X,valid,sd,mu,pool):
    if ind[k,b]<0:return None,'UNKNOWN_INDUSTRY',None
    if not valid[b]:return None,'MISSING_FEATURES',None
    q=np.flatnonzero(pool&valid&(ind[k]==ind[k,b]))
    if not len(q):return None,'NO_INDUSTRY_CONTROL',None
    diff=(X[q]-X[b])/sd
    rms=np.sqrt(np.mean(diff*diff,axis=1))
    keep=(np.max(np.abs(diff),axis=1)<=MAX_COORD)&(rms<=MAX_RMS)
    if not keep.any():return None,'CALIPER',None
    q=q[keep];rms=rms[keep];diff=diff[keep]
    # np.flatnonzero returns lexicographically sorted code indexes.
    jj=int(np.argmin(rms))
    return int(q[jj]),'MATCHED',diff[jj]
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
# Continuous cool-down and 2025 reset kept distinct. Primary uses 2025 reset
# to replicate the actual recent frozen research cohort; old continuous up to 2024.
for k in range(a,N):
    r=np.flatnonzero(raw[k])
    b=r[k-last[r]>=20];last[b]=k
    recent=dates[k].year>=2025
    if k<N-1:
        counts['historical_raw']+=len(r);counts['historical_cooled']+=len(b)
    if recent:
        b=r[k-last_recent[r]>=20];last_recent[b]=k
        if k<N-1:
            counts['recent_reset_raw']+=len(r);counts['recent_reset_cooled']+=len(b);counts['recent_reset_dates']+=int(len(b)>0)
    if not len(b):continue
    X=np.column_stack([g[k] for g in features]);valid=np.isfinite(X).all(axis=1)
    ref=base[k]&valid
    if ref.sum()>=2:
        mu=X[ref].mean(axis=0);sd=X[ref].std(axis=0)
        scale_ok=np.isfinite(sd).all() and (sd>0).all()
    else:scale_ok=False;sd=np.ones(len(FEATURES));mu=np.zeros(len(FEATURES))
    q=b[tr[k,b]>=np.median(tr[k,b])]
    q=q[np.isfinite(room[k,q])]
    if len(q):q=q[room[k,q]<np.median(room[k,q])]
    def depth(j):
        if k<60 or not clean[k-60:k+1,j].all():return np.inf
        peak=k-35+np.argmax(x[k-35:k-9,j])
        return 1-np.min(x[peak+1:k-4,j])/x[peak,j]
    F=sorted(q,key=lambda j:(-atr[k,j] if np.isfinite(atr[k,j]) else np.inf,-tr[k,j],-amt[k,j],codes[j]))
    S=sorted(b,key=lambda j:(depth(j),-tr[k,j],-amt[k,j],codes[j]))
    for model,pool in [('STRICT',strict[k]),('BROAD',ordinary[k])]:
        selected=[]
        for j in b:
            m,why,diff=pick(j,k,X,valid,sd,mu,pool) if scale_ok else (None,'NO_SCALE',None)
            selected.append((j,m,why,diff))
        # All matching finalized before endpoint access; never try second-best if endpoint missing.
        for j,m,why,diff in selected:
            rt,ts=endpoint(k,j)
            rc,cs=endpoint(k,m) if m is not None else (np.nan,'UNMATCHED')
            row={'date':str(dates[k].date()),'k':k,'model':model,'code':codes[j],'control':codes[m] if m is not None else None,'match_status':why,'treated_status':ts,'control_status':cs,'treated_gross':rt,'control_gross':rc,'Ftop':bool(len(F) and j==F[0]),'Stop':bool(j==S[0]),'mature':k+5<N}
            row.update({name:float(d) if diff is not None else np.nan for name,d in zip(FEATURES,diff if diff is not None else np.full(len(FEATURES),np.nan))})
            records.append(row)
emit('ATTR02_PARITY',counts)
assert [counts['recent_reset_raw'],counts['recent_reset_cooled'],counts['recent_reset_dates']]==[4020,2651,398],counts
D=pd.DataFrame(records);D.to_csv(OUT/'matched_events.csv.gz',index=False,compression='gzip')
D['year']=pd.to_datetime(D.date).dt.year
D['treated_net']=net(D.treated_gross);D['control_net']=net(D.control_gross)
D['delta']=D.treated_net-D.control_net
D['complete']=D.delta.notna()
def summarize(g):
    mature=g[g.mature];match=mature[mature.match_status=='MATCHED'];q=mature[mature.complete]
    day=q.groupby('k')[['treated_net','control_net','delta']].mean()
    # Match balance on pre-outcome support and on complete-pair support.
    bal=lambda d:{k:float(d[k].mean()) if len(d) else None for k in FEATURES}
    return {'mature_treated':len(mature),'matched':len(match),'complete':len(q),'complete_coverage':len(q)/len(mature) if len(mature) else None,'matched_coverage':len(match)/len(mature) if len(mature) else None,'dates':len(day),'treated_net':mean(day.treated_net),'control_net':mean(day.control_net),'delta':mean(day.delta),'balance_matched_control_minus_treated':bal(match),'balance_complete_control_minus_treated':bal(q),'unique_controls':len(q[['date','control']].drop_duplicates()),'match_status':mature.match_status.value_counts().to_dict(),'treated_status':mature.treated_status.value_counts().to_dict(),'control_status':mature.control_status.value_counts().to_dict()}
def boot(d,lo,hi,rng):
    v=d[d.complete].groupby('k').delta.mean().reindex(np.arange(lo,hi+1)).to_numpy()
    assert np.isfinite(v).sum()>0
    n=len(v);r=[]
    for start in range(0,B,250):
        ix=(rng.integers(0,n,size=(min(250,B-start),math.ceil(n/BLOCK),1))+np.arange(BLOCK)).reshape(-1,math.ceil(n/BLOCK)*BLOCK)[:,:n]%n
        r.extend(np.nanmean(v[ix],axis=1))
    return np.asarray(r)
summary={}
for model,g in D.groupby('model'):
    for period,mask in [('OLD',g.year<2025),('RECENT',g.year>=2025)]+[(str(y),g.year==y) for y in range(2017,2027)]:
        z0=summarize(g[mask]);summary[(model,period)]=z0
        emit('ATTR02_SUMMARY',{'model':model,'period':period,**z0})
    q=g[g.complete].copy()
    # Descriptive rank selection only on dates where ALL cooled treated events
    # have complete matched returns; no fallback to another candidate.
    for period,mask in [('OLD',g.year<2025),('RECENT',g.year>=2025)]:
        full=g[mask&g.mature]
        k_ok=full.groupby('k').complete.all()
        v=full[full.k.isin(k_ok[k_ok].index)]
        paired=[]
        for k0,h0 in v.groupby('k'):
            if h0.Ftop.sum()!=1 or h0.Stop.sum()!=1:continue
            ff=h0[h0.Ftop].iloc[0];ss=h0[h0.Stop].iloc[0]
            paired.append({'k':k0,'uniform':float(h0.treated_net.mean()),'F':float(ff.treated_net),'S':float(ss.treated_net),'uniform_delta':float(h0.delta.mean()),'F_delta':float(ff.delta),'S_delta':float(ss.delta)})
        panel=pd.DataFrame(paired)
        if len(panel):
            panel.to_csv(OUT/f'rank_{model}_{period}.csv',index=False)
            emit('ATTR02_RANK',{'model':model,'period':period,'dates':len(panel),**{k:float(panel[k].mean()) for k in panel if k!='k'}})
g=D[D.model=='STRICT']
cut=int(np.searchsorted(dates,pd.Timestamp('2025-01-01')))
recent=summary['STRICT','RECENT'];old=summary['STRICT','OLD']
if recent['dates'] and old['dates']:
    rng=np.random.default_rng(SEED)
    rr=boot(g[g.year>=2025],cut,N-1,rng);oo=boot(g[g.year<2025],a,cut-1,rng)
    ci=np.quantile(rr[np.isfinite(rr)],[.0125,.9875]).tolist()
    diff=rr-oo;ci_change=np.quantile(diff[np.isfinite(diff)],[.0125,.9875]).tolist()
    checks={'dates':recent['dates']>=100,'coverage':recent['complete_coverage']>=.6,'balance':all(abs(v)<=.10 for v in recent['balance_complete_control_minus_treated'].values()),'positive_net':recent['treated_net']>0,'positive_adjusted_lower':ci[0]>0,'both_years_positive':all((summary['STRICT',str(y)]['delta'] or 0)>0 for y in (2025,2026))}
    result={'recent_delta':recent['delta'],'old_delta':old['delta'],'recent_minus_old':recent['delta']-old['delta'],'recent_adjusted_ci':ci,'change_adjusted_ci':ci_change,'checks':checks,'advance_state_hypothesis':all(checks.values()),'adaptation_supported_within_development':all(checks.values()) and ci_change[0]>0,'alpha_validated':False}
else:result={'status':'INSUFFICIENT_MATCH_SUPPORT','advance_state_hypothesis':False,'alpha_validated':False}
emit('ATTR02_DECISION',result)
(OUT/'summary.json').write_text(json.dumps({'summaries':[{'model':m,'period':p,**v} for (m,p),v in summary.items()],'decision':result,'counts':counts},indent=2,allow_nan=False),encoding='utf-8')
emit('ATTR02_COMPLETE',{'rows':len(D),'no_sealed_dates':True,'no_strategy_change':True})
