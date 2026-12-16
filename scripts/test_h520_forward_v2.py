"""Deterministic synthetic checks. No live or historical return data."""
import copy, tempfile, json
from pathlib import Path
import numpy as np
from h520_forward_v2 import init, execute, plan, feature_signals, step_day, sha, load, write_record
from h520_forward_feed_v2 import features
def q(price,pre=10.,entry_date=None,entry_close=10.,status=1,st=0,close=None):
    close=price if close is None else close
    return dict(open=price,preclose=pre,close=close,adj_close=close if status else None,factor=1.,good=bool(status),tradestatus=status,isST=st,entry_adj={entry_date:entry_close} if entry_date else {})
def sig(code="sh.600000",w=.25):
    return dict(code=code,raw_close=10.,weight=w)
def candidate(c,t,room,atr,depth,adv=1e8):
    return dict(code=c,turn20_pct=t,room60=room,atr14_ratio=atr,shallow_depth=depth,adv20=adv,raw_close=10.)
def test():
    state=init()
    # Gate and strict deliberately disagree, then agree. Cooldown updates
    # EVERY cooled candidate, not just winners.
    rows=[candidate("sh.600001",4,.5,.1,.2),candidate("sh.600002",5,.4,.2,.1),candidate("sh.600003",6,.2,.5,.01),candidate("sh.600004",7,.1,.3,.05)]
    # room median of top turnover pair leaves only 600004. S=600003.
    pick,cooled=feature_signals(state,rows,0)
    assert all(v is None for v in pick.values()) and len(cooled)==4
    rows[-1]["shallow_depth"]=.005
    pick,_=feature_signals(state,rows,1);assert all(v is None for v in pick.values())
    pick,_=feature_signals(state,rows,20)
    assert pick["STRICT"]["code"]=="sh.600004" and pick["GLOBAL_GATE"]["weight"]==.25
    # Independent histories and percentile/GAP at short signal intervals.
    state=init();state["signals"]["STRICT"]=[dict(k=i,adv=1e7,code="sh.600004") for i in range(20)]
    pick,_=feature_signals(state,rows,20)
    assert pick["STRICT"]["p"]==1 and abs(pick["STRICT"]["weight"]-.09375)<1e-12
    assert pick["GLOBAL_GATE"]["weight"]==.25
    # Normal vs conservative TIME5 next open.
    for scenario in ("BASE50","COMBINED75"):
        a=init()["accounts"]["STRICT__FIX25__"+scenario]
        p=plan(a,sig(),"FIX25",scenario,0)
        assert p["qty"]==400 and p["cap"]==11.
        code=p["code"];day="2026-12-21"
        ev=execute(a,scenario,1,day,{code:q(10.)});assert ev[0]["kind"]=="BUY"
        for k in range(2,6):
            ev=execute(a,scenario,k,str(k),{code:q(10.,entry_date=day)})
        if scenario=="BASE50":assert a["pos"] is None and ev[0]["reason"]=="TIME" and ev[0]["phase"]=="CLOSE"
        else:
            assert a["pos"]["pending"]=="TIME_DELAY"
            ev=execute(a,scenario,6,"6",{code:q(10.,entry_date=day)})
            assert ev[0]["reason"]=="TIME_DELAY" and abs(ev[0]["price"]-9.975)<1e-12
        assert a["closed"]==1 and a["nav"]<20000
    # STOP4 exactly at boundary on entry day: no T+0 sell. Block lower limit
    # next session, then allow next feasible open.
    a=init()["accounts"]["STRICT__ADV_GAP__BASE50"]
    p=plan(a,sig(),"ADV_GAP","BASE50",0);code=p["code"];day="2026-12-21"
    ev=execute(a,"BASE50",1,day,{code:q(10.,close=9.6)})
    assert a["pos"]["pending"]=="STOP" and a["closed"]==0
    ev=execute(a,"BASE50",2,"2",{code:q(8.64,pre=9.6,entry_date=day,entry_close=9.6)})
    assert a["pos"] is not None
    ev=execute(a,"BASE50",3,"3",{code:q(9.,pre=8.64,entry_date=day,entry_close=9.6)})
    assert a["pos"] is None and ev[0]["reason"]=="STOP"
    # Entry at upper limit blocked. No fake execution.
    a=init()["accounts"]["STRICT__FIX25__BASE50"];plan(a,sig(),"FIX25","BASE50",0)
    execute(a,"BASE50",1,"1",{"sh.600000":q(11.)})
    assert a["blocked"]==1 and a["cash"]==20000 and a["pos"] is None
    # Feature calculation independently checked against hand-built daily bars.
    sessions=[str(i) for i in range(80)]
    x=np.r_[np.full(60,10.5),np.linspace(10.5,9.8,14),[9.7,9.75,9.8,9.85,9.86,9.9]]
    R={};A={}
    for i,d in enumerate(sessions):
        c=float(x[i]);p=float(x[i-1]) if i else c
        R[d]=dict(open=str(c),high=str(c+.1),low=str(c-.1),close=str(c),preclose=str(p),volume="10000",amount=str(c*10000),turn="5",tradestatus="1",isST="0")
        A[d]=dict(close=str(c))
    bar,c=features("sh.600000",sessions,R,A,"1")
    assert c and abs(c["ma5"]-np.mean(x[-5:]))<1e-12 and abs(c["ma20"]-np.mean(x[-20:]))<1e-12
    assert abs(c["gain5_pct"]-100*(x[-1]/x[-6]-1))<1e-12 and c["turn20_pct"]==5 and c["volume_ratio"]==1
    assert abs(c["room60"]-((max(x[-61:-1])+.1)/x[-1]-1))<1e-12 and c["shallow_depth"] is not None
    # No ledger change when coverage fails. Hash-chain corruption detected.
    try:step_day(init(),{"coverage_complete":False},[],{},0,"2026-12-18")
    except RuntimeError:pass
    else:raise AssertionError("coverage accepted")
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);report=dict(coverage_complete=True,received=1,expected=1,suspended=0)
        st,ss,cc,dd,ee=step_day(init(),report,[],{},0,"2026-12-18")
        rec=dict(protocol="H520_FORWARD_V2",date="2026-12-18",index=0,startup=True,previous_sha256=None,coverage=report,raw_candidates=[],cooled_codes=cc,signals=ss,decisions=dd,events=ee,state=st)
        rec["record_sha256"]=sha(rec);write_record(root,rec);assert len(load(root))==1
        path=root/"ledger/2026-12-18.json";bad=json.loads(path.read_text());bad["state"]["accounts"]["STRICT__FIX25__BASE50"]["cash"]=1
        path.write_text(json.dumps(bad))
        try:load(root)
        except RuntimeError:pass
        else:raise AssertionError("tamper accepted")
    print("FORWARD_SELFTEST_COMPLETE synthetic only; cooldown, percentile, GAP, order caps, fees, T+1, STOP4, TIME5, limit blocking, feature math, fail-closed and hash chain",flush=True)
if __name__=="__main__":test()
