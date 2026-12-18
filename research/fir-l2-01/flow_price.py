"""FIR-L2-05: frozen L2-04 shock detection; strictly subsequent VWAP response."""
import numpy as np
import flow_core_matched as frozen
CLOCK=frozen.CLOCK

def minute_flow(ts,price,vol,legal,bs):
    flow=frozen.minute_flow(ts,price,vol,legal,bs)
    vwap=np.full(len(CLOCK),np.nan)
    for i,start in enumerate(CLOCK):
        if not np.isfinite(flow[i]).all():continue
        g=legal&(ts>=start)&(ts<start+60000)
        v=float(vol[g].sum())
        if v>0:vwap[i]=flow[i,0]*10000/v
    return np.column_stack((flow,vwap))

def response(a,i):
    # First fully subsequent minute VWAP -> fifth fully subsequent minute VWAP.
    if frozen.future(a[:,:2],i) is None:return None
    p=a[i+1:i+6,2]
    if not np.isfinite(p).all() or not (p>0).all():return None
    return float(10000*np.log(p[-1]/p[0]))

def measure(days):
    unchanged=frozen.measure([None if a is None else a[:,:2] for a in days])
    for t,r in enumerate(unchanged,20):
        if r['status']!='EVENT' or r['control_aligned'] is None or r['matched_aligned'] is None:continue
        x=days[t];past=days[t-20:t];b=np.stack(past)
        index=None
        # Locate the FIRST shock, using the original two-column rule only.
        for i in range(len(CLOCK)):
            if i+5>=len(CLOCK) or CLOCK[i+5]-CLOCK[i]!=300000:continue
            if not np.isfinite(b[:,i,0]).all() or not np.isfinite(x[i,:2]).all():continue
            med=float(np.median(b[:,i,0]))
            if med>0 and abs(x[i,1])>=2*med:
                index=i;break
        assert index is not None
        i=index;sign=r['sign']
        assert int(np.sign(x[i,1]))==sign and abs(sign*frozen.future(x[:,:2],i)-r['future_aligned'])<1e-12
        same=[p for p in past if frozen.future(p[:,:2],i) is not None and np.isfinite(p[i,:2]).all() and sign*p[i,1]>0]
        assert len(same)==r['matched_n']
        y=response(x,i);controls=[response(p,i) for p in same]
        if y is None or any(v is None for v in controls):
            r['price_status']='MISSING_LABEL';continue
        r.update(price_status='PRICE_EVENT',price_aligned=sign*y,price_control_aligned=sign*float(np.mean(controls)))
    return unchanged

def selftest():
    frozen.selftest()
    p=np.tile([100.,10.,100.],(len(CLOCK),1))
    x=p.copy();x[10,:2]=[300.,250.];x[11:16,2]=[100.,101.,102.,103.,104.]
    r=measure([p.copy() for _ in range(20)]+[x])[0]
    assert r['price_status']=='PRICE_EVENT' and r['matched_n']==20 and abs(r['price_aligned']-10000*np.log(1.04))<1e-9 and r['price_control_aligned']==0
    x[10,1]=-250.;p[10,1]=-10.;r=measure([p.copy() for _ in range(20)]+[x])[0]
    assert r['price_aligned']<0
    x[10,1]=250.;p[10,1]=10.;x[11,2]=np.nan;x[20,:2]=[300,250]
    assert measure([p.copy() for _ in range(20)]+[x])[0]['price_status']=='MISSING_LABEL'
    a=p.copy();a[11,2]=0
    assert response(a,10) is None and response(a,119) is None
    assert measure([p.copy() for _ in range(19)]+[None,x])[0]['status']=='MISSING_QA_DAY'
    a=minute_flow(np.array([CLOCK[0],CLOCK[0]+1000]),np.array([10000.,20000.]),np.array([1.,3.]),np.array([True,True]),np.array(['B','S']))
    assert np.allclose(a[0],[7.,-5.,17500.])
if __name__=='__main__':
    selftest();print('FIR_L2_PRICE_SELFTEST_PASS')
