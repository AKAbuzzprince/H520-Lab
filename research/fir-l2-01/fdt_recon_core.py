"""FDT-RECON-01: deterministic aggregate-only Shenzhen displayed-book replay audit."""
from collections import defaultdict,Counter
import numpy as np,json

def iv(v,lo=0,hi=10**12):
    return np.isfinite(v) and lo<=v<hi and float(v).is_integer()
def ref(v):return v is not None and int(v)>0
def px(v):return iv(v,100,10**8+1) and int(v)%100==0
def sess(t):return 34200000<=t<41400000 or 46800000<=t<53820000
def ratio(a,b):return float(a/b) if b else None

class Ledger:
    def __init__(self):
        self.orders={};self.level={'B':defaultdict(int),'S':defaultdict(int)}
        self.unknown_qty=0;self.err=Counter()
    def add(self,s,k,p,q,t):
        key=(s,k)
        if key in self.orders:self.err['duplicate_original']+=1;return
        # p None: unknown-price/nonlimit remainder; not placed in displayed reconstruction.
        self.orders[key]=[p,q,t]
        if p is None:self.unknown_qty+=q
        else:self.level[s][p]+=q
    def remove(self,s,k,q):
        key=(s,k);z=self.orders.get(key)
        if z is None:self.err['unmatched_reference']+=1;return
        p,v,t=z
        if q>v:self.err['overconsumed_reference']+=1;return
        z[1]-=q
        if p is None:self.unknown_qty-=q
        else:
            self.level[s][p]-=q
            if self.level[s][p]==0:del self.level[s][p]
            elif self.level[s][p]<0:self.err['negative_level']+=1
    def near(self):
        b=sorted(self.level['B'],reverse=True)[:5];a=sorted(self.level['S'])[:5]
        return b,a,[self.level['B'][p] for p in b],[self.level['S'][p] for p in a]

def quote_valid(b,a,bv,av):
    return (all(px(v) for v in list(b)+list(a)) and all(iv(v,1,10**10) for v in list(bv)+list(av))
       and all(b[i]>b[i+1] and a[i]<a[i+1] for i in range(4)) and b[0]<a[0])

def audit(ot,ook,os,otp,oid,op,ov,tt,tok,tc,bid,ask,tp,tv,qt,qok,bp,ap,bv,av):
    # All valid original orders and trade/cancel events on whole trading date,
    # not only continuous hours. Apply a complete timestamp group atomically.
    data=defaultdict(lambda:[[],[]]);errors=Counter();metadata=Counter()
    for i in range(len(ot)):
        if not (ook[i] and os[i] in ('B','S') and otp[i]!='D' and iv(ov[i],1) and ref(oid[i])):
            if os[i] in ('B','S') and np.isfinite(ov[i]) and ov[i]>0 and otp[i]!='D':errors['invalid_positive_original']+=1
            else:metadata['ignored_noneligible_original']+=1
            continue
        s=str(os[i]);k=int(oid[i]);v=int(ov[i]);p=None
        if otp[i] in ('0','2'):
            if px(op[i]):p=int(op[i])
            else:errors['invalid_limit_price']+=1
        else:metadata['nonlimit_or_unknown_originals']+=1
        data[int(ot[i])][0].append((s,k,p,v))
    for j in range(len(tt)):
        typ=tc[j]
        if typ not in ('0','C'):
            if np.isfinite(tv[j]) and tv[j]>0:errors['unclassified_positive_trade_row']+=1
            else:metadata['ignored_noneligible_trade']+=1
            continue
        if not(tok[j] and iv(tv[j],1)):
            errors['invalid_exec_cancel_qty_or_time']+=1;continue
        q=int(tv[j]);b=ref(bid[j]);a=ref(ask[j])
        if typ=='0':
            if not(b and a and px(tp[j])):
                errors['invalid_execution_reference_or_price']+=1;continue
            data[int(tt[j])][1].extend([('B',int(bid[j]),q),('S',int(ask[j]),q)])
        else:
            if b==a:errors['ambiguous_cancel_reference']+=1;continue
            data[int(tt[j])][1].append(('B' if b else 'S',int(bid[j] if b else ask[j]),q))
    times=sorted(data);j=0;book=Ledger()
    def apply(t):
        arr,remove=data[t]
        for s,k,p,q in arr:book.add(s,k,p,q,t)
        for s,k,q in remove:book.remove(s,k,q)
    snapshots=defaultdict(list)
    for i in range(len(qt)):
        if qok[i] and sess(qt[i]):snapshots[int(qt[i])].append(i)
    c=Counter()
    for t,ii in sorted(snapshots.items()):
        c['candidate_snapshot_times']+=1
        while j<len(times) and times[j]<t:
            apply(times[j]);j+=1
        if len(ii)!=1:c['duplicate_quote_time']+=1;continue
        i=ii[0];b,a,v,w=bp[i],ap[i],bv[i],av[i]
        if not quote_valid(b,a,v,w):c['invalid_quote_ladder']+=1;continue
        c['valid_quote_times']+=1
        if j<len(times) and times[j]==t:c['equal_order_or_trade_timestamp']+=1;continue
        if book.unknown_qty!=0:c['unlocated_remainder']+=1;continue
        c['comparable_times']+=1
        bb,aa,vv,ww=book.near()
        if not bb or not aa or bb[0]>=aa[0]:c['crossed_or_empty_replay']+=1;continue
        best=(bb[0]==int(b[0]) and aa[0]==int(a[0]))
        if best:c['best_price_exact']+=1
        if best and vv[0]==int(v[0]) and ww[0]==int(w[0]):c['best_price_qty_exact']+=1
        if len(bb)==len(aa)==5 and bb==[int(x) for x in b] and aa==[int(x) for x in a]:
            c['top5_price_exact']+=1
            if vv==[int(x) for x in v] and ww==[int(x) for x in w]:c['top5_price_qty_exact']+=1
    while j<len(times):apply(times[j]);j+=1
    errors.update(book.err)
    n=c['comparable_times'];total=c['candidate_snapshot_times']
    rates={k:ratio(c[k],n) for k in ('best_price_exact','best_price_qty_exact','top5_price_exact','top5_price_qty_exact')}
    rates['comparable_coverage']=ratio(n,total)
    def ge(x,v):return x is not None and x>=v
    gates={'no_ledger_or_payload_errors':not sum(errors.values()),'comparable_ge500':n>=500,
           'coverage_ge90pct':ge(rates['comparable_coverage'],.90),
           'best_price_qty_exact_ge99pct':ge(rates['best_price_qty_exact'],.99),
           'top5_price_qty_exact_ge99pct':ge(rates['top5_price_qty_exact'],.99)}
    return {'counts':dict(c),'rates':rates,'event_errors':dict(errors),'metadata':dict(metadata),
        'original_reference_count':len(book.orders),'unlocated_qty_after_final_event':book.unknown_qty,'gates':gates,'qualified':all(gates.values()),
        'raw_persisted':False}

def selftest():
    # Synthetic five-level book, all orders before snapshots. Remove bid 1 through trade and ask 6 as paired side.
    ot=np.ones(10);ook=np.ones(10,dtype=bool);os=np.array(['B']*5+['S']*5);otp=np.array(['0']*10)
    oid=list(range(1,11));op=np.array([10000,9900,9800,9700,9600,10100,10200,10300,10400,10500],float);ov=np.full(10,100.)
    tt=np.array([34200002.]);tok=np.ones(1,dtype=bool);tc=np.array(['0']);bid=[1];ask=[6];tp=np.array([10000.]);tv=np.array([20.])
    qt=np.array([34200001.,34200002.,34200003.]);qok=np.ones(3,dtype=bool)
    bp=np.tile(op[:5],(3,1));ap=np.tile(op[5:],(3,1));bv=np.full((3,5),100.);av=bv.copy();bv[2,0]=80;av[2,0]=80
    g=audit(ot,ook,os,otp,oid,op,ov,tt,tok,tc,bid,ask,tp,tv,qt,qok,bp,ap,bv,av)
    assert g['counts']['comparable_times']==2 and g['counts']['equal_order_or_trade_timestamp']==1
    assert g['rates']['top5_price_qty_exact']==1.0 and not g['qualified']
    assert json.loads(json.dumps(g,allow_nan=False))==g
    bv[2,0]=79;g=audit(ot,ook,os,otp,oid,op,ov,tt,tok,tc,bid,ask,tp,tv,qt,qok,bp,ap,bv,av)
    assert g['rates']['top5_price_qty_exact']==.5
    otp[0]='U';g=audit(ot,ook,os,otp,oid,op,ov,tt,tok,tc,bid,ask,tp,tv,qt,qok,bp,ap,bv,av)
    assert g['counts']['unlocated_remainder']==2 and g['rates']['comparable_coverage']==0
if __name__=='__main__':selftest();print('FDT_RECON_CORE_SELFTEST_PASS')
