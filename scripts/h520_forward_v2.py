"""H520 isolated forward ledger V2; no orders or broker credentials."""
import argparse, copy, datetime as dt, hashlib, json, math, tempfile
from pathlib import Path
from zoneinfo import ZoneInfo
from h520_prospective_duel_v1 import choose
from h520_forward_feed_v2 import cal, list_codes, scan, smoke, login, require
TZ=ZoneInfo("Asia/Shanghai")
START=dt.date(2026,12,18)
ROOT=Path("prospective/duel_v2")
OUT=Path("forward_v2_output")
MODELS=("STRICT","GLOBAL_GATE")
MODES=("FIX25","ADV_GAP")
SCENARIOS=("BASE50","COMBINED75")
SEED=20000.
EPS=1e-12
def canon(v):
    return json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
def sha(v):return hashlib.sha256(canon(v)).hexdigest()
def fee(gross,scenario,sell=False):
    return max((.005 if scenario=="BASE50" else .0075)*gross,max(5.,.0003*gross)+gross*(.00051+.0005*sell))
def limits(p):
    return math.floor(p*110+.50000001)/100,math.floor(p*90+.50000001)/100
def init():
    return dict(last_cool={},signals={m:[] for m in MODELS},accounts={f"{m}__{w}__{s}":dict(cash=SEED,pos=None,order=None,nav=SEED,peak=SEED,mdd=0.,realized=0.,fees=0.,closed=0,wins=0,buys=0,blocked=0,planned=0,unaffordable=0,occupied=0) for m in MODELS for w in MODES for s in SCENARIOS})
def load(root):
    recs=[];prev=None
    for p in sorted((root/"ledger").glob("*.json")):
        r=json.loads(p.read_text())
        h=r["record_sha256"]
        require(h==sha({k:v for k,v in r.items() if k!="record_sha256"}) and r["previous_sha256"]==prev,"ledger integrity failure")
        require(p.stem==r["date"] and r["protocol"]=="H520_FORWARD_V2" and r["index"]==len(recs),"ledger identity failure")
        require(not recs or recs[-1]["date"]<r["date"],"ledger date order")
        recs.append(r);prev=h
    return recs
def feature_signals(state,candidates,k):
    require(len({r["code"] for r in candidates})==len(candidates),"duplicate candidate")
    cooled=[r for r in candidates if k-state["last_cool"].get(r["code"],-100)>=20]
    for r in cooled:state["last_cool"][r["code"]]=k
    picks=dict(zip(MODELS,choose(cooled)))
    signals={}
    for m,r in picks.items():
        if r is None:signals[m]=None;continue
        hist=state["signals"][m];past=[z["adv"] for z in hist[-60:]]
        adv=r["adv20"];p=(sum(v<adv for v in past)+.5*sum(v==adv for v in past))/len(past) if len(past)>=20 else .5
        gap=k-hist[-1]["k"] if hist else 99999
        mult=1. if gap>=5 else .5 if gap>=3 else .25
        signals[m]=dict(code=r["code"],adv=adv,p=p,gap=gap,weight=(.125+.25*p)*mult,raw_close=r["raw_close"],prior_signals=len(hist))
        hist.append(dict(k=k,adv=adv,code=r["code"]))
        state["signals"][m]=hist[-60:]
    return signals,[r["code"] for r in cooled]
def available(q):
    return q is not None and q["tradestatus"]==1 and all(q.get(x) is not None and q[x]>0 for x in ("open","preclose","factor")) and q["isST"] in (0,1)
def equity_check(a):
    pos=a["pos"]
    a["nav"]=a["cash"]+(pos["mark"] if pos else 0.)
    require(a["cash"]>=-1e-6 and a["nav"]>0,"cash or NAV invalid")
    require(abs(a["nav"]-SEED-a["realized"]-(pos["mark"]-pos["paid"] if pos else 0.))<1e-5,"NAV reconciliation")
    require(a["buys"]==a["closed"]+int(pos is not None),"fill count mismatch")
    require(a["planned"]==a["buys"]+a["blocked"]+int(a["order"] is not None),"order count mismatch")
    a["peak"]=max(a["peak"],a["nav"]);a["mdd"]=max(a["mdd"],1-a["nav"]/a["peak"])
def execute(a,scenario,k,date,quotes):
    events=[];stress=scenario=="COMBINED75"
    order=a["order"];a["order"]=None
    if order:
        require(order["k"]==k-1 and a["pos"] is None,"unexpected pending entry")
        q=quotes.get(order["code"]);require(q is not None,"entry quote missing")
        eligible=available(q) and q["isST"]==0
        if eligible:
            up,dn=limits(q["preclose"]);o=q["open"]
            eligible=(o<=up-.02+1e-8 if stress else o<up-1e-8) and o<=order["cap"]+1e-8
        if eligible:
            qty=order["qty"];cost=qty*o;paid=cost+fee(cost,scenario)
            require(paid<=a["cash"]+1e-7 and paid<=order["budget"]+1e-7,"budget exceeded")
            a["cash"]-=paid;a["fees"]+=paid-cost;a["buys"]+=1
            a["pos"]=dict(code=order["code"],qty=qty,entry=k,entry_date=date,entry_adj_close=q["adj_close"],px=o*q["factor"],cost=cost,paid=paid,mark=cost,pending=None,pre_equity=order["pre_equity"],peak_net=None,peak_gross=None)
            events.append(dict(kind="BUY",code=order["code"],qty=qty,price=o,fee=paid-cost,paid=paid,phase="OPEN"))
        else:
            a["blocked"]+=1;events.append(dict(kind="ENTRY_BLOCKED",code=order["code"],reason="SUSPENDED_ST_LIMIT_OR_CAP"))
    pos=a["pos"]
    if pos:
        q=quotes.get(pos["code"]);require(q is not None,"position quote missing")
        if k>pos["entry"]:
            prior=q.get("entry_adj",{}).get(pos["entry_date"])
            require(prior is not None and pos["entry_adj_close"] is not None and abs(prior-pos["entry_adj_close"])<=max(.0001,abs(prior)*1e-6),"adjustment revision or entry history missing: halt")
        day=k-pos["entry"]+1;sell=None;reason=None;phase=None
        if available(q):
            up,dn=limits(q["preclose"])
            if k>pos["entry"] and (pos["pending"] or q["isST"]==1) and (q["open"]>dn+1e-8):
                sell=q["open"];reason=pos["pending"] or "ST";phase="OPEN"
            if sell is None and not stress and day>=5 and q["good"] and q["close"]>dn+1e-8:
                sell=q["close"];reason="TIME";phase="CLOSE"
        if phase!="OPEN" and q["adj_close"] is not None:
            pos["mark"]=pos["cost"]*q["adj_close"]/pos["px"]
            gr=q["adj_close"]/pos["px"]-1;nr=(pos["mark"]-fee(pos["mark"],scenario,True))/pos["paid"]-1
            pos["peak_net"]=nr if pos["peak_net"] is None else max(nr,pos["peak_net"])
            pos["peak_gross"]=gr if pos["peak_gross"] is None else max(gr,pos["peak_gross"])
        if sell is not None:
            require(k>pos["entry"],"T+1 violation")
            px=max(dn,sell*(1-.0025)) if stress else sell
            gross=pos["cost"]*px*q["factor"]/pos["px"];exitfee=fee(gross,scenario,True);net=gross-exitfee;pnl=net-pos["paid"]
            a["cash"]+=net;a["fees"]+=exitfee;a["realized"]+=pnl;a["closed"]+=1;a["wins"]+=int(pnl>0)
            events.append(dict(kind="SELL",code=pos["code"],entry_date=pos["entry_date"],qty=pos["qty"],price=px,fee=exitfee,paid=pos["paid"],net=net,pnl=pnl,net_return=pnl/pos["paid"],reason=reason,phase=phase,holding_sessions=day,pre_equity=pos["pre_equity"]))
            a["pos"]=None
        elif not pos["pending"]:
            gr=q["adj_close"]/pos["px"]-1 if q["adj_close"] is not None else None
            if stress:
                if q["isST"]==1:pos["pending"]="ST"
                elif q["good"] and gr is not None and gr<=-.04+EPS:pos["pending"]="STOP"
                elif day>=5:pos["pending"]="TIME_DELAY"
            else:
                if day>=5:pos["pending"]="TIME_BLOCKED"
                elif q["isST"]==1:pos["pending"]="ST"
                elif q["good"] and gr is not None and gr<=-.04+EPS:pos["pending"]="STOP"
            if pos["pending"]:events.append(dict(kind="EXIT_PENDING",code=pos["code"],reason=pos["pending"]))
    equity_check(a)
    return events
def plan(a,signal,mode,scenario,k):
    if signal is None:return dict(status="NO_SIGNAL")
    if a["pos"] is not None:
        a["occupied"]+=1;return dict(status="OCCUPIED")
    weight=.25 if mode=="FIX25" else signal["weight"]
    budget=a["cash"]*weight;cap=limits(signal["raw_close"])[0]
    qty=int(budget/(100*cap))*100
    while qty and qty*cap+fee(qty*cap,scenario)>budget:qty-=100
    if not qty:
        a["unaffordable"]+=1;return dict(status="UNAFFORDABLE",budget=budget)
    a["order"]=dict(k=k,code=signal["code"],qty=qty,cap=cap,budget=budget,pre_equity=a["nav"])
    a["planned"]+=1;equity_check(a)
    return dict(status="PLANNED",weight=weight,**a["order"])
def step_day(state,report,candidates,quotes,k,date):
    state=copy.deepcopy(state)
    require(report["coverage_complete"] is True,"coverage failed")
    signals,cooled=feature_signals(state,candidates,k)
    decisions={};events={}
    for name,a in state["accounts"].items():
        model,mode,scenario=name.split("__")
        events[name]=execute(a,scenario,k,date,quotes)
        decisions[name]=plan(a,signals[model],mode,scenario,k)
    return state,signals,cooled,decisions,events
def markdown(rec):
    out=["# H520 V2 前瞻影子交易看板","",f"北京时间交易日：{rec['date']}｜第 {rec['index']+1} 个连续记录交易日｜{'预热阶段' if rec['startup'] else '前瞻观察阶段'}","",f"行情覆盖 {rec['coverage']['received']}/{rec['coverage']['expected']}；停牌 {rec['coverage']['suspended']}；原始候选 {len(rec['raw_candidates'])}；冷却后 {len(rec['cooled_codes'])}。","","> 模拟撮合与复权价值代理；不发送券商委托。数据不足或连续性破坏时拒绝生成账本。","", "## 信号与计划"]
    for model,sig in rec["signals"].items():
        out.append(f"- {model}: "+(f"{sig['code']}｜ADV分位 {sig['p']:.3f}｜GAP {sig['gap']}｜目标仓位 {sig['weight']:.2%}" if sig else "无信号"))
    out+=["","## 八个独立账户","","| 账户 | 净值 | 累计收益 | 最大回撤 | 已平仓 | 当前持仓 | 次日计划 |","|---|---:|---:|---:|---:|---|---|"]
    for n,a in rec["state"]["accounts"].items():
        p=a["pos"];d=rec["decisions"][n]
        pos=(f"{p['code']} × {p['qty']}"+(f" / {p['pending']}" if p["pending"] else "")) if p else "空仓"
        order=f"{d['code']} × {d['qty']} / 上限 {d['cap']:.2f}" if d["status"]=="PLANNED" else d["status"]
        out.append(f"| {n} | {a['nav']:.2f} | {a['nav']/SEED-1:.2%} | {a['mdd']:.2%} | {a['closed']} | {pos} | {order} |")
    out+=["","## 今日模拟事件"]
    for n,events in rec["events"].items():
        if events:
            out.append(f"- {n}: "+ "; ".join(f"{e['kind']} {e['code']} {e.get('reason','')}" for e in events))
    out+=["","原始行情及覆盖报告见对应 Actions artifact。前20交易日为冷启动，累计收益含冷启动；不能视作稳定实盘表现。20/50笔平仓为复核节点而非自动晋级。",""]
    return "\n".join(out)
def write_record(root,rec):
    folder=root/"ledger";folder.mkdir(parents=True,exist_ok=True)
    dest=folder/(rec["date"]+".json")
    with dest.open("x") as f:json.dump(rec,f,ensure_ascii=False,indent=2,allow_nan=False)
    (root/"README.md").write_text(markdown(rec),encoding="utf-8")
    print("FORWARD_RECORDED "+json.dumps(dict(date=rec["date"],index=rec["index"],startup=rec["startup"],signals=rec["signals"],accounts={n:dict(nav=a["nav"],closed=a["closed"],mdd=a["mdd"]) for n,a in rec["state"]["accounts"].items()},hash=rec["record_sha256"]),ensure_ascii=False),flush=True)
def main():
    import baostock as bs
    p=argparse.ArgumentParser();p.add_argument("--smoke",action="store_true");p.add_argument("--live",action="store_true");args=p.parse_args()
    require(args.smoke!=args.live,"choose one mode")
    now=dt.datetime.now(TZ);today=now.date()
    if args.live:
        require(today>=START and now.hour>=15,"not an eligible current decision time")
    login(bs)
    try:
        if args.smoke:smoke(bs,today);return
        recs=load(ROOT);day=today.isoformat();sessions=cal(bs,today)
        if day not in sessions:print("NO_TRADING_SESSION "+day,flush=True);return
        if recs and recs[-1]["date"]==day:print("ALREADY_RECORDED "+day,flush=True);return
        if recs:
            require(recs[-1]["date"]==sessions[-2],"missing previous decision session: halt cohort, no backfill")
        state=copy.deepcopy(recs[-1]["state"]) if recs else init();k=len(recs)
        held={}
        for a in state["accounts"].values():
            for kind in ("pos","order"):
                r=a[kind]
                if r:held.setdefault(r["code"],set()).add(r.get("entry_date"))
        codes=list_codes(bs,day)
        report,candidates,quotes=scan(bs,today,sessions,codes,held,OUT)
        # Never retrospectively record a decision after Beijing midnight.
        require(dt.datetime.now(TZ).date()==today,"scan crossed midnight: reject retrospective decision")
        new,signals,cooled,decisions,events=step_day(state,report,candidates,quotes,k,day)
        used=set(held)|{r["code"] for r in candidates}
        rec=dict(protocol="H520_FORWARD_V2",date=day,index=k,startup=k<20,captured_at=dt.datetime.now(TZ).isoformat(),previous_sha256=recs[-1]["record_sha256"] if recs else None,coverage=report,raw_candidates=candidates,cooled_codes=cooled,quotes={c:quotes[c] for c in sorted(used)},signals=signals,decisions=decisions,events=events,state=new)
        rec["record_sha256"]=sha(rec);write_record(ROOT,rec)
    finally:bs.logout()
if __name__=="__main__":main()
