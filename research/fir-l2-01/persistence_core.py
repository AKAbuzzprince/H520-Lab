"""FIR-PERSIST-01: signed-notional continuation in fixed non-overlapping horizons."""
import numpy as np
from flow_core_matched import CLOCK

def contrast(rows):
    """Rows are (strictly previous imbalance, subsequent label)."""
    a=[float(y) for x,y in rows if x>0 and np.isfinite(y)]
    b=[float(y) for x,y in rows if x<0 and np.isfinite(y)]
    return {'buy_n':len(a),'sell_n':len(b),'buy_sum':sum(a),'sell_sum':sum(b),
            'buy_mean':float(np.mean(a)) if a else None,'sell_mean':float(np.mean(b)) if b else None,
            'delta':float(np.mean(a)-np.mean(b)) if a and b else None}

def imbalance(gross,signed):
    if not np.isfinite([gross,signed]).all() or gross<=0 or abs(signed)>gross*(1+1e-12):
        return None
    return float(signed/gross)

def intraday(flow):
    minute=[]
    for i in range(len(CLOCK)-1):
        if CLOCK[i+1]-CLOCK[i]!=60000:continue
        a=imbalance(*flow[i]);b=imbalance(*flow[i+1])
        if a is not None and b is not None:minute.append((a,b))
    half=[]
    for lo,hi in [(0,120),(120,210)]: # 4 full morning and 3 full afternoon half-hours
        v=[]
        for k in range(lo,hi,30):
            w=flow[k:k+30]
            v.append(imbalance(*w.sum(axis=0)) if np.isfinite(w).all() else None)
        half.extend((a,b) for a,b in zip(v,v[1:]) if a is not None and b is not None)
    return {'minute':contrast(minute),'half_hour':contrast(half)}

def price_row(z):
    if z is None:return False
    op,cl,hi,lo,fac,ts,st=z
    return bool(np.isfinite(z).all() and ts==1 and st==0 and op>0 and cl>0 and hi>=max(op,cl) and 0<lo<=min(op,cl) and fac>0)

def evaluate(days,prices):
    assert len(days)==len(prices)==10
    next_flow=[];price_pairs=[];momentum=[];strata={-1:[],1:[]}
    for i in range(len(days)-1):
        d=days[i];n=days[i+1]
        # Missing dates stay in place; never join across a gap.
        if d is None:continue
        x=d['daily']
        if n is not None and x!=0:next_flow.append((x,n['daily']))
        # Next day's open to following day's open, gross diagnostic, no execution attribution.
        if i+2>=len(days) or not all(price_row(z) for z in prices[i:i+3]):continue
        p,e,f=prices[i:i+3]
        if not(p[4]==e[4]==f[4]):continue
        if e[2]==e[3] or f[2]==f[3]:continue # conservative one-price-day exclusion, not fill proof
        r=10000*float(np.log(f[0]/e[0]));s=float(np.sign(p[1]-p[0]))
        if x!=0:price_pairs.append((x,r))
        if s!=0 and x!=0:
            momentum.append((s,r))
            strata[int(s)].append((x,r))
    diag={}
    for k in ('minute','half_hour'):
        valid=[d[k] for d in days if d is not None and d[k]['delta'] is not None]
        diag[k]={'days_with_both_signs':len(valid),
                 'equal_day_delta':float(np.mean([d['delta'] for d in valid])) if valid else None,
                 'buy_n':sum(d['buy_n'] for d in valid),'sell_n':sum(d['sell_n'] for d in valid)}
    return {'daily':contrast(next_flow),'intraday':diag,'price_gross_bps':contrast(price_pairs),
            'price_momentum_gross_bps':contrast(momentum),
            'price_same_intraday_direction':{str(s):contrast(r) for s,r in strata.items()}}

def selftest():
    assert contrast([(1,.2),(-1,-.3)])['delta']==.5
    assert contrast([(1,.2),(0,5)])['sell_n']==0
    d={'daily':.2,'minute':contrast([(1,.1),(-1,-.1)]),'half_hour':contrast([])}
    e=dict(d,daily=-.1)
    x=[d,e,None,d,e,d,e,d,e,d]
    prices=[(100.,101.,102.,99.,1.,1.,0.)]*10
    r=evaluate(x,prices)
    assert r['daily']['buy_n']==4 and r['daily']['sell_n']==3
    assert r['price_gross_bps']['buy_n']==4 and r['price_gross_bps']['sell_n']==3
    assert r['price_gross_bps']['delta']==0
    f=np.tile([100.,20.],(len(CLOCK),1))
    f[119]=[100.,-10.];f[120]=[100.,-10.]
    m=intraday(f)
    assert m['minute']['buy_n']+m['minute']['sell_n']==235
    assert m['half_hour']['buy_n']+m['half_hour']['sell_n']==5
    assert imbalance(1,2) is None
if __name__=='__main__':
    selftest();print('FIR_PERSIST_CORE_SELFTEST_PASS')
