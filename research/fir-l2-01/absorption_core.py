"""FIR-RES-02: retrospective pressure-matched absorption; not alpha."""
import numpy as np
from collections import defaultdict,Counter
import liquidity_core as base
from resilience_core import continuous

def records(flow,qt,ap,bp,av,bv,tt,tp,tv,bs):
    qi=np.argsort(qt,kind='stable');qt=qt[qi];ap=ap[qi];bp=bp[qi];av=av[qi];bv=bv[qi]
    ti=np.argsort(tt,kind='stable');tt=tt[ti];tp=tp[ti];tv=tv[ti];bs=bs[ti]
    rows=[];c=Counter()
    for i,start in enumerate(base.CLOCK):
        if start in (34200000,46800000,41340000,53760000):continue
        c['candidate_minutes']+=1
        k=base.snapshot_index(qt,start)
        if k is None or k<1 or (k>=2 and qt[k-2]==qt[k-1]):
            c['missing_pre_quotes']+=1;continue
        a,b=qt[k-1],qt[k]
        if not continuous(a) or not continuous(b) or (a<41400000)!=(start<41400000) or not 0<b-a<=5000:
            c['invalid_pre_interval']+=1;continue
        if base.best_mid(ap[k-1],bp[k-1]) is None or base.best_mid(ap[k],bp[k]) is None or ap[k-1]!=ap[k] or bp[k-1]!=bp[k]:
            c['unstable_pre_price']+=1;continue
        v=np.array([av[k-1],av[k],bv[k-1],bv[k]])
        if not(np.isfinite(v).all() and (v>0).all() and (v<1e10).all()):
            c['invalid_depth']+=1;continue
        l=int(np.searchsorted(tt,a,'left'));u=int(np.searchsorted(tt,a,'right'))
        w=int(np.searchsorted(tt,b,'left'));r=int(np.searchsorted(tt,b,'right'))
        if l!=u or w!=r or w<=u or not np.isin(bs[u:w],['B','S']).all():
            c['prior_trade_missing_or_ambiguous']+=1;continue
        pf=float(np.dot(tp[u:w]*tv[u:w]/10000,np.where(bs[u:w]=='B',1.,-1.)))
        if pf==0 or not np.isfinite(pf):
            c['zero_prior_pressure']+=1;continue
        side=1 if pf>0 else -1
        vol=av if side==1 else bv
        px=ap[k] if side==1 else bp[k]
        if not ((tp[u:w]==px)&(bs[u:w]==('B' if side==1 else 'S'))).any():
            c['no_prior_execution_at_best']+=1;continue
        # Prior stable quote event is fixed BEFORE evaluating future pressure.
        c['observable_prior_events']+=1
        if not np.isfinite(flow[i]).all() or side*flow[i,1]<=0:
            c['no_same_side_follow_pressure']+=1;continue
        post_depth=float(vol[k]*px/10000)
        rows.append((int(start),int(start//3600000),side,int(round((ap[k]-bp[k])/100)),
                     bool(vol[k]>=vol[k-1]),abs(pf),post_depth,float(abs(flow[i,1])),
                     (ap[k]+bp[k])/2))
        c['match_candidates']+=1
    return rows,c,(qt,ap,bp)

def pair_records(rows):
    g=defaultdict(list)
    for r in rows:g[r[1:4]].append(r)
    out=[]
    for group in g.values():
        cand=[]
        for m in group:
            if not m[4]:continue
            for d in group:
                if d[4]:continue
                # M has no thicker book at follow-up start, and no smaller follow-up pressure.
                if not .8<=m[5]/d[5]<=1.25 or not .8<=m[6]/d[6]<=1 or not 1<=m[7]/d[7]<=1.25:continue
                dist=sum(abs(np.log(m[k]/d[k])) for k in (5,6,7))
                cand.append((dist,m[0],d[0],m,d))
        used=set()
        for _,i,j,m,d in sorted(cand,key=lambda x:x[:3]):
            if i in used or j in used:continue
            used.update([i,j]);out.append((m,d))
    return out

def label(row,qt,ap,bp):
    start=row[0];cut=start+60000
    k=base.endpoint_index(qt,cut)
    end=41400000 if start<41400000 else 53820000
    if k is None or qt[k]>=end:return None
    mid=base.best_mid(ap[k],bp[k])
    if mid is None:return None
    return row[2]*10000*float(np.log(mid/row[8]))

def stats(p):
    return {'n':len(p),'sum_delta_bps':sum(yd-ym for m,d,ym,yd in p),
            'sum_maintained_bps':sum(ym for m,d,ym,yd in p),'sum_depleted_bps':sum(yd for m,d,ym,yd in p),
            'strict_wins':sum(ym<yd for m,d,ym,yd in p),'sum_prior_flow_ratio':sum(m[5]/d[5] for m,d,ym,yd in p),
            'sum_depth_ratio':sum(m[6]/d[6] for m,d,ym,yd in p),'sum_follow_flow_ratio':sum(m[7]/d[7] for m,d,ym,yd in p)}

def measure(flow,qt,ap,bp,av,bv,tt,tp,tv,bs):
    rows,c,quotes=records(flow,qt,ap,bp,av,bv,tt,tp,tv,bs);pairs=pair_records(rows);valid=[]
    for m,d in pairs:
        ym=label(m,*quotes);yd=label(d,*quotes)
        if ym is not None and yd is not None:valid.append((m,d,ym,yd))
    c.update({'original_pairs':len(pairs),'labelled_pairs':len(valid),'missing_pairs':len(pairs)-len(valid)})
    return {'counts':dict(c),'pairs':stats(valid),'by_side':{str(s):stats([p for p in valid if p[0][2]==s]) for s in [-1,1]}}

def selftest():
    t=34260000
    m=(t,9,1,1,True,100.,90.,110.,10050.)
    d=(t+60000,9,1,1,False,105.,100.,100.,10050.)
    assert pair_records([m,d])==[(m,d)]
    assert pair_records([m[:6]+(110.,)+m[7:],d])==[]
    assert pair_records([m[:7]+(90.,)+m[8:],d])==[]
    ts=np.array([t+60000,t+60001]);a=np.array([10200.,10100.]);b=a-100
    assert label(m,ts,a,b)==0
    p=stats([(m,d,1.,5.)]);assert p['sum_delta_bps']==4 and p['strict_wins']==1
    qt=np.array([t-4000,t-1000,t+60001]);ap=np.array([10100.,10100.,10200.]);bp=ap-100
    av=np.array([100.,100.,100.]);bv=av.copy()
    flow=np.full((len(base.CLOCK),2),np.nan);flow[1]=[100.,50.]
    rows,c,q=records(flow,qt,ap,bp,av,bv,np.array([t-2000]),np.array([10100.]),np.array([100.]),np.array(['B']))
    assert len(rows)==1 and rows[0][4] and rows[0][2]==1
    assert label(rows[0],*q)>0
if __name__=='__main__':
    selftest();print('FIR_RES_02_CORE_SELFTEST_PASS')
