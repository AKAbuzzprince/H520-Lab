"""FIR-LEAD-01 | pre-minute book state and subsequent executed pressure."""
import numpy as np
from collections import Counter,defaultdict
from flow_core_matched import CLOCK
from persistence_core import imbalance
from liquidity_core import valid_px,best_mid,snapshot_index

def events(flow,qt,ap,bp,av,bv):
    order=np.argsort(qt,kind='stable');qt=qt[order];ap=ap[order];bp=bp[order];av=av[order];bv=bv[order]
    rows=[];c=Counter()
    for i in range(1,len(CLOCK)):
        t=CLOCK[i]
        if t-CLOCK[i-1]!=60000:continue
        c['candidate_minutes']+=1
        x=imbalance(*flow[i-1])
        if x is None or x==0:c['unobservable_prior_flow']+=1;continue
        k=snapshot_index(qt,t)
        if k is None:c['missing_pre_snapshot']+=1;continue
        if best_mid(ap[k,0],bp[k,0]) is None or not(valid_px(ap[k]) and valid_px(bp[k]) and (np.diff(ap[k])>0).all() and (np.diff(bp[k])<0).all()):
            c['invalid_quote_prices']+=1;continue
        v=np.r_[av[k],bv[k]]
        if not(np.isfinite(v).all() and (v>0).all() and (v<1e10).all()):
            c['invalid_quote_depth']+=1;continue
        ask=float(np.dot(ap[k],av[k])/10000);bid=float(np.dot(bp[k],bv[k])/10000)
        if ask==bid:c['equal_depth']+=1;continue
        s=1 if x>0 else -1
        opp,own=(ask,bid) if s==1 else (bid,ask)
        spread=int(round((ap[k,0]-bp[k,0])/100))
        rows.append((i,int(t//1800000),s,spread,min(3,int(abs(x)*4)),opp<own,float(flow[i-1,0]),ask+bid,opp/own))
        c['observable_events']+=1
    return rows,c

def pairs(rows):
    groups=defaultdict(list);out=[]
    for row in rows:groups[row[1:5]].append(row)
    for g in groups.values():
        cand=[]
        for a in g:
            if not a[5]:continue
            for b in g:
                if b[5]:continue
                rg=a[6]/b[6];rd=a[7]/b[7]
                if .8<=rg<=1.25 and .8<=rd<=1.25:
                    cand.append((abs(np.log(rg))+abs(np.log(rd)),a[0],b[0],a,b))
        used=set()
        for _,i,j,a,b in sorted(cand,key=lambda p:p[:3]):
            if i not in used and j not in used:
                used.update((i,j));out.append((a,b))
    return out

def label(flow,row):
    im=imbalance(*flow[row[0]])
    return None if im is None else row[2]*im

def stats(valid):
    return {'n':len(valid),'sum_delta':sum(ya-yb for a,b,ya,yb in valid),'sum_thin':sum(ya for a,b,ya,yb in valid),
            'sum_thick':sum(yb for a,b,ya,yb in valid),'strict_wins':sum(ya>yb for a,b,ya,yb in valid),
            'sum_gross_ratio':sum(a[6]/b[6] for a,b,ya,yb in valid),'sum_total_depth_ratio':sum(a[7]/b[7] for a,b,ya,yb in valid),
            'sum_thin_relative_depth':sum(a[8] for a,b,ya,yb in valid),'sum_thick_relative_depth':sum(b[8] for a,b,ya,yb in valid)}

def measure(flow,qt,ap,bp,av,bv):
    r,c=events(flow,qt,ap,bp,av,bv)
    p=pairs(r);q=[]
    for a,b in p:
        ya,yb=label(flow,a),label(flow,b)
        if ya is not None and yb is not None:q.append((a,b,ya,yb))
    c.update(original_pairs=len(p),labelled_pairs=len(q),missing_pairs=len(p)-len(q))
    return {'counts':dict(c),'by_side':{str(s):stats([v for v in q if v[0][2]==s]) for s in (-1,1)}}

def selftest():
    a=(1,19,1,1,1,True,100.,200.,.5);b=(3,19,1,1,1,False,110.,210.,2.)
    assert pairs([a,b])==[(a,b)]
    assert not pairs([a,b[:7]+(500.,)+b[8:]])
    f=np.full((len(CLOCK),2),np.nan);f[0]=[100.,30.];f[1]=[100.,20.];f[2]=[110.,30.];f[3]=[100.,-10.]
    t=np.array([CLOCK[1]-1000,CLOCK[1],CLOCK[3]-1000],float)
    ap=np.tile(np.array([10100.,10200.,10300.,10400.,10500.]),(3,1))
    bp=np.tile(np.array([10000.,9900.,9800.,9700.,9600.]),(3,1))
    av=np.tile([10.,10.,10.,10.,10.],(3,1));bv=av.copy();bv[0]*=2;av[2]*=2
    rows,c=events(f,t,ap,bp,av,bv);assert len(rows)==2 and rows[0][5] and not rows[1][5]
    assert len(pairs(rows))==1
    r=measure(f,t,ap,bp,av,bv);assert r['by_side']['1']['n']==1 and abs(r['by_side']['1']['sum_delta']-.3)<1e-12
    # Freeze the pair, then reject missing outcome without rematching.
    f[3]=np.nan
    assert pairs(events(f,t,ap,bp,av,bv)[0])==pairs(rows)
    assert measure(f,t,ap,bp,av,bv)['counts']['missing_pairs']==1
if __name__=='__main__':
    selftest();print('FIR_LEAD_CORE_SELFTEST_PASS')
