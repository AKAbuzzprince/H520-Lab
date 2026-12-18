"""FIR-L2-01 frozen measurement; no price or return targets."""
import numpy as np

# Continuous trading only. Includes first minute, excludes closing auction.
CLOCK=np.r_[np.arange(34200000,41400000,60000),np.arange(46800000,53820000,60000)]
assert len(CLOCK)==237

def minute_flow(ts,price,vol,legal,bs):
    a=np.full((len(CLOCK),2),np.nan)
    for i,start in enumerate(CLOCK):
        g=legal&(ts>=start)&(ts<start+60000)
        if not g.any():continue
        if not np.isin(bs[g],['B','S']).all():continue
        notional=price[g]*vol[g]/10000
        gross=float(notional.sum())
        if not gross>0:continue
        signed=float(np.dot(notional,np.where(bs[g]=='B',1.,-1.)))
        a[i]=gross,signed
    return a

def future(a,i):
    if i+5>=len(CLOCK) or CLOCK[i+5]-CLOCK[i]!=300000:return None
    w=a[i+1:i+6] # strictly AFTER completed signal minute
    if not np.isfinite(w).all() or w[:,0].sum()<=0:return None
    return float(w[:,1].sum()/w[:,0].sum())

def measure(days):
    # Exactly 25 frozen sessions. No substitution or imputation.
    out=[]
    for t in range(20,len(days)):
        x=days[t]
        past=days[t-20:t]
        if x is None or any(p is None for p in past):
            out.append({'status':'MISSING_QA_DAY'});continue
        b=np.stack(past)
        status={'status':'NO_EVENT','eligible_minutes':0}
        for i in range(len(CLOCK)):
            if i+5>=len(CLOCK) or CLOCK[i+5]-CLOCK[i]!=300000:continue
            if not np.isfinite(b[:,i,0]).all() or not np.isfinite(x[i]).all():continue
            med=float(np.median(b[:,i,0]))
            if med<=0:continue
            status['eligible_minutes']+=1
            if abs(x[i,1])<2*med:continue
            # FIRST eligible shock, never skip an event because its future label is missing.
            sign=float(np.sign(x[i,1]))
            y=future(x,i); controls=[future(p,i) for p in past]
            good=[v for v in controls if v is not None]
            same=[v for p,v in zip(past,controls) if v is not None and np.isfinite(p[i]).all() and sign*p[i,1]>0]
            status.update(status='EVENT' if y is not None else 'EVENT_FUTURE_MISSING',
                          sign=int(sign),future_aligned=None if y is None else sign*y,
                          matched_n=len(same),matched_aligned=None if len(same)<5 else sign*float(np.mean(same)),
                          control_n=len(good),control_aligned=None if len(good)!=20 else sign*float(np.mean(good)))
            break
        out.append(status)
    return out

def selftest():
    p=np.tile([100.,0.],(len(CLOCK),1))
    x=p.copy();x[10]=[300.,250.];x[11:16]=[200.,100.]
    a=measure([p.copy() for _ in range(20)]+[x])
    assert a[0]['status']=='EVENT' and abs(a[0]['future_aligned']-.5)<1e-10 and a[0]['control_aligned']==0
    past=[p.copy() for _ in range(20)]
    for q in past[:5]:q[10]=[100.,10.];q[11:16]=[100.,25.]
    z=measure(past+[x])[0]
    assert z['matched_n']==5 and abs(z['matched_aligned']-.25)<1e-10
    past[4][10,1]=-10
    assert measure(past+[x])[0]['matched_aligned'] is None
    x[11]=np.nan;x[20]=[300,250]
    assert measure([p.copy() for _ in range(20)]+[x])[0]['status']=='EVENT_FUTURE_MISSING'
    assert measure([p.copy() for _ in range(19)]+[None,x])[0]['status']=='MISSING_QA_DAY'
    assert future(p,119) is None
    assert measure([p.copy() for _ in range(21)])[0]['status']=='NO_EVENT'
if __name__=='__main__':
    selftest();print('FIR_L2_CORE_SELFTEST_PASS')

