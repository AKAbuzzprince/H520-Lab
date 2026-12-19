"""FDT-IDQA-01: aggregate-only independent execution reference lifecycle QA."""
from collections import defaultdict
import numpy as np

def valid_id(v):return v is not None and int(v)>0

def order_index(side,ids,times,eligible):
    # Earliest recorded non-cancellation message. No reconstruction of hidden entries.
    out={};duplicates=0
    for i in np.flatnonzero(eligible):
        if side[i] not in ('B','S') or not valid_id(ids[i]):continue
        key=(str(side[i]),int(ids[i]));t=float(times[i])
        if key in out:duplicates+=1;out[key]=min(out[key],t)
        else:out[key]=t
    return out,duplicates

def audit(ts,notional,flag,bid,ask,trade,orders):
    n=len(ts);m=np.floor(np.asarray(ts)/60000).astype(np.int64)
    first={};last={};cnt=defaultdict(int)
    for j in range(n):
        for s,ref in (('B',bid[j]),('S',ask[j])):
            key=(s,int(ref));first[key]=min(first.get(key,m[j]),m[j]);last[key]=max(last.get(key,m[j]),m[j]);cnt[key]+=1
    gross=float(np.sum(notional))
    if gross<=0:raise ValueError('ZERO_GROSS')
    def one(s,refs,mask):
        ix=np.flatnonzero(mask);den=float(np.sum(notional[ix]))
        if not len(ix) or den<=0:return None
        repeated=sum(float(notional[j]) for j in ix if first[(s,int(refs[j]))]<m[j])
        eqtrade=sum(float(notional[j]) for j in ix if valid_id(trade[j]) and int(refs[j])==int(trade[j]))
        out={'executions':len(ix),'gross_share':den/gross,'prior_minute_reference_notional_share':repeated/den,'equal_trade_id_notional_share':eqtrade/den}
        for name,idx in orders.items():
            matched=before=equal=after=0.
            for j in ix:
                key=(s,int(refs[j]));t=idx.get(key)
                if t is not None:
                    v=float(notional[j]);matched+=v
                    if t<ts[j]:before+=v
                    elif t==ts[j]:equal+=v
                    else:after+=v
            out[name]={'match':matched/den,'before':before/den,'equal':equal/den,'after':after/den}
        return out
    res={}
    for s,refs in (('B',bid),('S',ask)):
        keys=[k for k in cnt if k[0]==s]
        res[s]={'unique_references':len(keys),'repeated_references':sum(cnt[k]>1 for k in keys),
           'multi_minute_references':sum(int(first[k]<last[k]) for k in keys),
           'all':one(s,refs,np.ones(n,dtype=bool)),
           'active':one(s,refs,flag==s),
           'passive':one(s,refs,np.isin(flag,['B','S'])&(flag!=s))}
    return res

def selftest():
    times=np.array([34200001,34260001,34260002,34320001],float)
    n=np.ones(4)
    flag=np.array(['B','B','S','S'])
    bid=[1,2,2,2];ask=[3,3,4,5];trade=[10,11,12,13]
    idx,dups=order_index(np.array(['B','S','B','S','S']),[1,3,2,4,5],np.array([1,1,34260001,34260003,34320001]),np.ones(5,dtype=bool))
    assert dups==0
    g=audit(times,n,flag,bid,ask,trade,{'order_id':idx})
    import json
    assert json.loads(json.dumps(g,allow_nan=False))==g
    assert g['B']['multi_minute_references']==1 and g['S']['multi_minute_references']==1
    assert g['B']['active']['prior_minute_reference_notional_share']==0
    assert g['B']['passive']['prior_minute_reference_notional_share']==.5
    assert g['S']['passive']['prior_minute_reference_notional_share']==.5
    assert g['S']['active']['order_id']['after']==.5 and g['S']['active']['order_id']['equal']==.5
if __name__=='__main__':selftest();print('FDT_IDQA_CORE_SELFTEST_PASS')
