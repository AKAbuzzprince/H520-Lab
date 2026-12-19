"""FRA-01 opening-price proxy, not actual auction fills or an alpha test."""
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import json, sys

D = Decimal
CENT = D("0.01")
def dec(x): return D(str(x))
def fen(x): return dec(x).quantize(CENT, rounding=ROUND_HALF_UP)
def limits(ref):
    p=dec(ref)
    assert p>0 and fen(p)==p
    return max(CENT, min(fen(p*D(".90")),p-CENT)), max(p+CENT,fen(p*D("1.10")))

def costs(value, side, day):
    v=dec(value)
    assert v>0 and side in ("BUY","SELL")
    return {"commission":fen(max(D(5),v*D(".00025"))),
            "transfer":fen(v*(D(".00002") if day<"2022-04-29" else D(".00001"))),
            "stamp":fen(v*(D(".001") if day<"2023-08-28" else D(".0005"))) if side=="SELL" else D(0),
            "slippage_penalty":fen(v*D(".0004"))}
def charge(value,side,day): return sum(costs(value,side,day).values())

@dataclass(frozen=True)
class Order:
    side: str
    decision: str
    session: str
    quantity: int
    limit: Decimal
    ref: Decimal

def buy_order(decision,session,ref,budget):
    assert decision<session and dec(budget)>=0
    _,cap=limits(ref)
    q=int(dec(budget)//(cap*100))*100
    while q and q*cap+charge(q*cap,"BUY",session)>dec(budget): q-=100
    return Order("BUY",decision,session,q,cap,dec(ref))

def sell_order(decision,session,ref,q):
    assert decision<session and q>=0
    return Order("SELL",decision,session,q,limits(ref)[0],dec(ref))

@dataclass(frozen=True)
class Opening:
    session: str
    price: Decimal|None
    reference: Decimal|None
    tradable: bool=True
    normal_scope: bool=True
    corporate_action: bool=False

class Account:
    def __init__(self,cash="20000"):
        self.cash=dec(cash); self.lots=[]; self.fees=D(0);self.pending=False
    def shares(self): return sum(q for _,q in self.lots)
    def eligible(self,session): return sum(q for d,q in self.lots if d<session)
    def nav(self,raw_mark): return self.cash+self.shares()*dec(raw_mark)
    def fill(self,order,opening):
        if order.side=="SELL": self.pending=True
        if order.decision>=order.session or order.session!=opening.session: return "CAUSALITY_BLOCK"
        if not order.quantity: return "NO_LOT"
        if opening.corporate_action: return "CORPORATE_ACTION_UNRESOLVED"
        if not opening.normal_scope: return "REGIME_UNRESOLVED"
        if not opening.tradable or opening.price is None or opening.reference is None: return "NO_OBSERVED_OPEN"
        if opening.reference!=order.ref: return "REFERENCE_CHANGED_UNRESOLVED"
        lo,hi=limits(opening.reference); p=opening.price
        if p<lo or p>hi or fen(p)!=p: return "INVALID_LIMIT_OR_TICK"
        q=order.quantity; v=p*q
        if order.side=="BUY":
            if q<100 or q%100: return "INVALID_LOT"
            if p>=hi or p>=order.limit: return "BUY_LIMIT_OR_QUEUE"
            fee=charge(v,"BUY",opening.session)
            if v+fee>self.cash: return "INSUFFICIENT_CASH"
            self.cash-=v+fee;self.lots.append((opening.session,q));self.fees+=fee
        elif order.side=="SELL":
            if q>self.eligible(opening.session): return "T_PLUS_ONE_BLOCK"
            if q%100 and q!=self.shares(): return "INVALID_LOT"
            if p<=lo or p<=order.limit: return "SELL_LIMIT_OR_QUEUE"
            fee=charge(v,"SELL",opening.session)
            remaining=q; lots=[]
            for d,n in self.lots:
                removed=min(n,remaining) if d<opening.session else 0
                remaining-=removed
                if n>removed: lots.append((d,n-removed))
            assert remaining==0
            self.lots=lots;self.cash+=v-fee;self.fees+=fee;self.pending=False
        else: return "INVALID_SIDE"
        assert self.cash>=0
        return "PROXY_FILL"

def fixtures():
    tests=[]
    def check(name,condition):
        tests.append({"test":name,"pass":bool(condition)})
    d0,d1,d2,d3,d4="2024-01-04","2024-01-05","2024-01-08","2024-01-09","2024-01-10"
    def op(d,p,ref="10",**kwargs): return Opening(d,None if p is None else dec(p),dec(ref),**kwargs)
    check("round_half_up",limits("10.05")== (D("9.05"),D("11.06")))
    check("low_price_one_tick",limits("0.04")== (D("0.03"),D("0.05")))
    check("cost_buy_20k",charge(D(20000),"BUY",d1)==D("13.20"))
    check("cost_sell_20k",charge(D(20000),"SELL",d1)==D("23.20"))
    check("historical_stamp_boundary",costs(20000,"SELL","2023-08-25")["stamp"]==D(20) and costs(20000,"SELL","2023-08-28")["stamp"]==D(10))
    check("historical_transfer_boundary",costs(20000,"BUY","2022-04-28")["transfer"]==D(".40") and costs(20000,"BUY","2022-04-29")["transfer"]==D(".20"))
    check("minimum_commission",costs(1000,"BUY",d1)["commission"]==D(5))
    b=buy_order(d0,d1,"10",20000); check("quantity_precommitted_affordable",b.quantity==1800 and b.limit==D(11))
    check("unaffordable_one_lot",buy_order(d0,d1,"10",1100).quantity==0)
    a=Account(); check("upper_limit_block",a.fill(b,op(d1,"11"))=="BUY_LIMIT_OR_QUEUE" and a.cash==D(20000) and a.shares()==0)
    check("first_fill_fixed_quantity",a.fill(b,op(d1,"10"))=="PROXY_FILL" and a.shares()==1800 and a.cash==D("1987.62"))
    check("same_session_t1",a.fill(sell_order(d0,d1,"10",1800),op(d1,"10"))=="T_PLUS_ONE_BLOCK" and a.shares()==1800)
    check("weekend_next_session",a.eligible(d2)==1800)
    ex=sell_order(d1,d2,"10",1800)
    check("lower_limit_exit_pending",a.fill(ex,op(d2,"9"))=="SELL_LIMIT_OR_QUEUE" and a.pending and a.shares()==1800)
    check("halt_exit_pending",a.fill(sell_order(d2,d3,"9",1800),op(d3,None,"9",tradable=False))=="NO_OBSERVED_OPEN" and a.pending and a.shares()==1800)
    check("exit_retry",a.fill(sell_order(d3,d4,"9",1800),op(d4,"9.50","9"))=="PROXY_FILL" and not a.pending and a.shares()==0)
    check("hand_ledger_cash",a.cash==D("19067.059").quantize(CENT,rounding=ROUND_HALF_UP))
    # Independent hand arithmetic: buy 18000+12.38; sell 17100-20.56=17079.44.
    check("hand_ledger_reconcile",a.cash==D("19067.06") and a.fees==D("32.94") and a.nav(1)==a.cash)
    m=Account()
    s=buy_order(d0,d1,"10",6000); n=buy_order(d1,d2,"10",6000)
    check("mixed_lot_setup",m.fill(s,op(d1,"10"))=="PROXY_FILL" and m.fill(n,op(d2,"10"))=="PROXY_FILL")
    check("mixed_old_new_eligibility",m.eligible(d2)==500 and m.shares()==1000 and m.fill(sell_order(d1,d2,"10",1000),op(d2,"10"))=="T_PLUS_ONE_BLOCK")
    check("sell_only_old_lots",m.fill(sell_order(d1,d2,"10",500),op(d2,"10"))=="PROXY_FILL" and m.shares()==500 and m.eligible(d2)==0)
    z=Account()
    check("missing_open",z.fill(b,op(d1,None))=="NO_OBSERVED_OPEN")
    check("unknown_regime",z.fill(b,op(d1,"10",normal_scope=False))=="REGIME_UNRESOLVED")
    check("corporate_action_block",z.fill(b,op(d1,"10",corporate_action=True))=="CORPORATE_ACTION_UNRESOLVED")
    check("changed_reference_block",z.fill(b,op(d1,"9","9"))=="REFERENCE_CHANGED_UNRESOLVED")
    check("invalid_bar_price",z.fill(b,op(d1,"11.01"))=="INVALID_LIMIT_OR_TICK")
    check("wrong_session_block",z.fill(b,op(d2,"10"))=="CAUSALITY_BLOCK")
    check("wrong_lot_block",z.fill(Order("BUY",d0,d1,123,D(11),D(10)),op(d1,"10"))=="INVALID_LOT")
    check("competing_orders_no_leverage",z.fill(b,op(d1,"10"))=="PROXY_FILL" and z.fill(b,op(d1,"10"))=="INSUFFICIENT_CASH" and z.cash>=0)
    # No cash/dividends fabricated on an unresolved action; keep the old quantity as unresolved.
    check("held_action_retained",z.fill(sell_order(d1,d2,"10",1800),op(d2,"9",corporate_action=True))=="CORPORATE_ACTION_UNRESOLVED" and z.shares()==1800 and z.pending)
    return tests

def source_audit(path):
    import duckdb, hashlib
    sha=hashlib.file_digest(open(path,"rb"),"sha256").hexdigest()
    assert sha=="95601e2f1f5b62595a80e735a52da3a64c7446ebe7f8c984e3394b96f90e4778",sha
    db=duckdb.connect(path,read_only=True)
    wanted={"bars":{"security_id","trade_date","open","high","low","close","preclose","volume","amount","adjustflag","tradestatus","isST"},
        "security_master":{"security_id","baostock_code","list_date"},"trade_calendar":{"calendar_date","is_trading_day"},
        "adj_factors":{"security_id","ex_date","back_factor"}}
    schema={t:{r[0] for r in db.execute("DESCRIBE "+t).fetchall()} for t in wanted}
    assert all(wanted[t]<=schema[t] for t in wanted),schema
    def qry(q): return db.execute(q).fetchone()[0]
    db.execute("""CREATE TEMP VIEW daily AS SELECT b.*, CAST(b.trade_date AS DATE) AS d,
        s.baostock_code AS code, TRY_CAST(s.list_date AS DATE) AS listed
        FROM bars b JOIN security_master s USING(security_id)
        WHERE b.trade_date BETWEEN '2019-01-01' AND '2026-09-24'
        AND regexp_matches(s.baostock_code, '^(sh[.](600|601|603|605)|sz[.](000|001|002|003))[0-9]{3}$')""")
    db.execute("""CREATE TEMP VIEW scope AS SELECT * FROM daily WHERE datediff('day',listed,d)>=365
        AND TRY_CAST(isST AS INTEGER)=0 AND TRY_CAST(adjustflag AS INTEGER)=3""")
    db.execute("""CREATE TEMP VIEW usable AS SELECT * FROM scope WHERE TRY_CAST(tradestatus AS INTEGER)=1
        AND TRY_CAST(open AS DOUBLE)>0 AND TRY_CAST(preclose AS DOUBLE)>0 AND TRY_CAST(close AS DOUBLE)>0
        AND TRY_CAST(volume AS DOUBLE)>0 AND TRY_CAST(amount AS DOUBLE)>0
        AND TRY_CAST(high AS DOUBLE)>=greatest(TRY_CAST(open AS DOUBLE),TRY_CAST(close AS DOUBLE))
        AND TRY_CAST(low AS DOUBLE)<=least(TRY_CAST(open AS DOUBLE),TRY_CAST(close AS DOUBLE))
        AND TRY_CAST(low AS DOUBLE)>0""")
    result={"source_sha256":sha,"scope_start":"2019-01-01","scope_end":"2026-09-24",
      "mainboard_rows":qry("SELECT count(*) FROM daily"),
      "normal_mature_raw_rows":qry("SELECT count(*) FROM scope"),
      "basic_valid_trading_rows":qry("SELECT count(*) FROM usable"),
      "valid_securities":qry("SELECT count(DISTINCT security_id) FROM usable"),
      "duplicate_keys":qry("SELECT count(*) FROM (SELECT security_id,d FROM daily GROUP BY 1,2 HAVING count(*)>1)"),
      "calendar_mismatch":qry("""SELECT count(*) FROM daily a WHERE NOT EXISTS (SELECT 1 FROM trade_calendar c WHERE CAST(c.calendar_date AS DATE)=a.d AND TRY_CAST(c.is_trading_day AS INTEGER)=1)"""),
      "actual_daily_limit_fields":False,"auction_fill_evidence":False,"corporate_action_cash_ledger":False,
      "effective_adjustment_records":qry("SELECT count(*) FROM adj_factors WHERE ex_date BETWEEN '2019-01-01' AND '2026-09-24'")}
    # Diagnostics only: out-of-band prices are not declared tradeable; price limits
    # need effective PIT regime evidence before account promotion.
    result["out_of_normal_range_rows"]=qry("""SELECT count(*) FROM usable WHERE
      TRY_CAST(open AS DOUBLE)>greatest(round(TRY_CAST(preclose AS DOUBLE)*1.1,2),TRY_CAST(preclose AS DOUBLE)+.01)+.00001
      OR TRY_CAST(open AS DOUBLE)<least(round(TRY_CAST(preclose AS DOUBLE)*.9,2),TRY_CAST(preclose AS DOUBLE)-.01)-.00001""")
    result["adjustflag_counts"]=db.execute("SELECT adjustflag,count(*) FROM daily GROUP BY 1 ORDER BY 1").fetchall()
    db.close()
    result["data_pass"]=result["basic_valid_trading_rows"]>0 and result["duplicate_keys"]==0 and result["calendar_mismatch"]==0
    return result

if __name__=="__main__":
    out=Path("fra01_results");out.mkdir(exist_ok=True)
    tests=fixtures()
    print("FRA01_FIXTURES "+json.dumps(tests),flush=True)
    data=source_audit(sys.argv[1])
    gate=all(t["pass"] for t in tests) and data["data_pass"]
    report={"gate":"PASS_PROXY_MECHANISM_ONLY" if gate else "BLOCK_FRA02","fixtures_passed":sum(t["pass"] for t in tests),"fixtures_total":len(tests),"data":data,"fixtures":tests,"account_promotion":False,"alpha_tested":False}
    (out/"report.json").write_text(json.dumps(report,indent=2,default=str),encoding="utf-8")
    print("FRA01_RESULT "+json.dumps(report,default=str),flush=True)
    sys.exit(0 if gate else 1)
