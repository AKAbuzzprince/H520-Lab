"""FIR-OBS-01: observation bridge, not a prediction or trading test."""
import numpy as np
from collections import Counter
from flow_core_matched import CLOCK
from persistence_core import imbalance

def measure(flow,ts,price,legal):
    c=Counter()
    for i,t in enumerate(CLOCK):
        c['candidate_minutes']+=1
        x=imbalance(*flow[i])
        if x is None:c['invalid_true_flow']+=1;continue
        if x==0:c['zero_true_flow']+=1;continue
        # OHLC features use only time and prices of legal executions, NOT aggressor direction.
        g=legal&(ts>=t)&(ts<t+60000)
        if not g.any():
            c['bar_missing']+=1
            truth='buy' if x>0 else 'sell';c[truth+'_n']+=1;c[truth+'_ambiguous']+=1
            c['pred_ambiguous_n']+=1;c['pred_ambiguous_sum_X']+=x
            continue
        times=ts[g];p=price[g]
        op=p[times==times.min()];cl=p[times==times.max()]
        truth='buy' if x>0 else 'sell';c[truth+'_n']+=1
        # No arbitrary ordering of unequal prices with identical boundary timestamp.
        if not(np.isfinite(op).all() and np.isfinite(cl).all() and (op==op[0]).all() and (cl==cl[0]).all()):
            pred='ambiguous'
        elif cl[0]>op[0]:pred='up'
        elif cl[0]<op[0]:pred='down'
        else:pred='flat'
        c[truth+'_'+pred]+=1;c['pred_'+pred+'_n']+=1
        c['pred_'+pred+'_sum_X']+=x
    return dict(c)

def selftest():
    f=np.full((len(CLOCK),2),np.nan)
    f[0:4]=[[100.,50.],[100.,-20.],[100.,-20.],[100.,20.]]
    t=np.array([CLOCK[0]+1,CLOCK[0]+2,CLOCK[1]+1,CLOCK[1]+2,CLOCK[2]+1,CLOCK[2]+2,CLOCK[3]+1,CLOCK[3]+1,CLOCK[3]+3])
    p=np.array([100,101,101,100,100,100,101,102,103],float)
    c=measure(f,t,p,np.ones(len(t),bool))
    assert c['buy_up']==1 and c['sell_down']==1 and c['sell_flat']==1 and c['buy_ambiguous']==1
    assert c['buy_n']==2 and c['sell_n']==2
    assert c['pred_up_sum_X']==.5
if __name__=='__main__':
    selftest();print('FIR_OBS_CORE_SELFTEST_PASS')
