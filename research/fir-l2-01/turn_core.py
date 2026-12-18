"""FIR-TURN-01: pre-label matching of observable pressure sign transitions."""
from collections import defaultdict
import numpy as np
from flow_core_matched import CLOCK
from persistence_core import imbalance

def events(flow):
    x=[imbalance(*row) for row in flow];out=[]
    for i in range(2,len(CLOCK)-5):
        if CLOCK[i]-CLOCK[i-2]!=120000 or CLOCK[i+5]-CLOCK[i]!=300000:continue
        v=x[i-2:i+1]
        if any(z is None or z==0 for z in v):continue
        s=1 if v[2]>0 else -1
        signs=tuple(1 if z>0 else -1 for z in v)
        if signs==(-s,s,s):kind='CONFIRMED'
        elif signs==(-s,-s,s):kind='INITIAL'
        else:continue
        out.append((i,int(CLOCK[i]//1800000),s,min(3,int(abs(v[2])*4)),kind,float(flow[i,0])))
    return out

def pairs(rows):
    groups=defaultdict(list);out=[]
    for row in rows:groups[row[1:4]].append(row)
    for g in groups.values():
        cand=[]
        for c in g:
            if c[4]!='CONFIRMED':continue
            for a in g:
                if a[4]!='INITIAL':continue
                ratio=c[5]/a[5]
                if .8<=ratio<=1.25:
                    cand.append((abs(np.log(ratio)),c[0],a[0],c,a))
        used=set()
        for _,i,j,c,a in sorted(cand,key=lambda r:r[:3]):
            if i not in used and j not in used:
                used.update((i,j));out.append((c,a))
    return out

def label(flow,row):
    i=row[0];w=flow[i+1:i+6]
    if len(w)!=5 or CLOCK[i+5]-CLOCK[i]!=300000 or not np.isfinite(w).all():return None
    im=imbalance(*w.sum(axis=0))
    return None if im is None else row[2]*im

def stats(valid):
    return {'n':len(valid),'sum_delta':sum(yc-ya for c,a,yc,ya in valid),
            'sum_confirmed':sum(yc for c,a,yc,ya in valid),
            'sum_initial':sum(ya for c,a,yc,ya in valid),
            'strict_wins':sum(yc>ya for c,a,yc,ya in valid),
            'sum_gross_ratio':sum(c[5]/a[5] for c,a,yc,ya in valid)}

def measure(flow):
    r=events(flow);p=pairs(r);q=[]
    for c,a in p:
        yc,ya=label(flow,c),label(flow,a)
        if yc is not None and ya is not None:q.append((c,a,yc,ya))
    return {'counts':{'events':len(r),'confirmed':sum(z[4]=='CONFIRMED' for z in r),'initial':sum(z[4]=='INITIAL' for z in r),'original_pairs':len(p),'labelled_pairs':len(q),'missing_pairs':len(p)-len(q)},
            'by_side':{str(s):stats([v for v in q if v[0][2]==s]) for s in (-1,1)}}

def selftest():
    # Same bucket/sign/bin, known gross; one candidate cannot be reused.
    c=(10,19,1,1,'CONFIRMED',100.);a=(20,19,1,1,'INITIAL',110.)
    bad=(21,19,1,2,'INITIAL',100.)
    assert pairs([c,a,bad])==[(c,a)]
    assert pairs([c,(20,19,1,1,'INITIAL',200.)])==[]
    f=np.tile([100.,-10.],(len(CLOCK),1))
    f[9:11,1]=30;f[20,1]=30
    ev=events(f)
    assert (10,19,1,1,'CONFIRMED',100.) in ev and (20,19,1,1,'INITIAL',100.) in ev
    f[119:122,1]=[10,-10,10]
    assert all(z[0] not in (119,120,121) for z in events(f))
    assert abs(label(f,c)+.1)<1e-12
    assert abs(label(f,a)+.1)<1e-12
    match=pairs(events(f));g=f.copy();g[11]=[np.nan,np.nan]
    assert label(g,c) is None
    # Label mutation on isolated pair does not alter the frozen pair selection.
    assert pairs([c,a])==[(c,a)]
    assert len({x[0] for p in match for x in p})==2*len(match)
    assert stats([(c,a,.2,.1)])['sum_delta']==.1
if __name__=='__main__':
    selftest();print('FIR_TURN_CORE_SELFTEST_PASS')
