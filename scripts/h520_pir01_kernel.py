"""PIR01 frozen directional response kernel. Synthetic-only readiness tests.
No provider, file, network, trade, candidate-selection or archive activation code.
Caller must supply upstream-certified clean61 eligibility and exact calendar sessions.
"""
import math
import unittest
from datetime import date, timedelta

def pir01(sessions, bars, signal, *, clean61, certified):
    """Exact calendar prefix t-36..t-6 (31 closes, 30 returns).
    sessions: 37 consecutive exchange dates t-36..t supplied by certified calendar.
    bars: first 31 dates only, adjusted_close, turn_pp, market_log_return, clean.
    signal: last calendar date; no bars from t-5..t accepted.
    Reject missing, duplicate, extra or non-certified inputs; never impute.
    """
    if clean61 is not True or certified is not True:
        raise ValueError("upstream eligibility or provenance not certified")
    if len(sessions)!=37 or len(bars)!=31:
        raise ValueError("exact 31-session feature prefix required")
    days=[date.fromisoformat(d) for d in sessions]
    if any(a>=b for a,b in zip(days,days[1:])) or days[-1]!=date.fromisoformat(signal):
        raise ValueError("bad calendar ordering")
    if [r["date"] for r in bars]!=list(sessions[:31]):
        raise ValueError("bar-calendar mismatch")
    if not all(r["clean"] is True for r in bars):
        raise ValueError("unclean history")
    closes=[float(r["adjusted_close"]) for r in bars]
    turns=[float(r["turn_pp"]) for r in bars[1:]]
    if not all(math.isfinite(x) and x>0 for x in closes+turns):
        raise ValueError("nonpositive or nonfinite input")
    if any(x>100 for x in turns):
        raise ValueError("turnover outside certified feed gate")
    rr=[math.log(b/a) for a,b in zip(closes,closes[1:])]
    market=[r.get("market_log_return") for r in bars[1:]]
    out={}
    for tag,lo,hi in (("E",0,15),("L",15,30)):
        y=rr[lo:hi];v=turns[lo:hi];m=market[lo:hi]
        for name,idx in (("up",[i for i,x in enumerate(y) if x>0]),
                         ("down",[i for i,x in enumerate(y) if x<0])):
            out[tag+"_"+name+"_n"]=len(idx)
            out[tag+"_"+name+"_eff"]=(math.log(sum(abs(y[i]) for i in idx)/sum(v[i] for i in idx))
                                      if len(idx)>=3 else None)
        out[tag+"_turn"]=math.log(sum(v)/15)
        out[tag+"_ret"]=sum(y)
        out[tag+"_market"]=(sum(float(x) for x in m)
            if all(x is not None and math.isfinite(float(x)) for x in m) else None)
    def diff(a,b):
        return None if a is None or b is None else a-b
    out["down_improve"]=diff(out["E_down_eff"],out["L_down_eff"])
    out["up_improve"]=diff(out["L_up_eff"],out["E_up_eff"])
    return out

def fixture():
    # Synthetic weekday calendar, not real exchange observations.
    days=[];d=date(2030,1,1)
    while len(days)<37:
        if d.weekday()<5:days.append(d.isoformat())
        d+=timedelta(days=1)
    prices=[100.]
    for i in range(30):
        ret=0.02 if i%3==0 else (-0.02 if i<15 else -0.01) if i%3==1 else 0.
        prices.append(prices[-1]*math.exp(ret))
    rows=[dict(date=d,adjusted_close=p,turn_pp=4.,market_log_return=.001,clean=True)
          for d,p in zip(days[:31],prices)]
    return days,rows,days[36]

class Tests(unittest.TestCase):
    def calc(self,d,r,s):return pir01(d,r,s,clean61=True,certified=True)
    def test_direction_and_units(self):
        d,r,s=fixture();x=self.calc(d,r,s)
        self.assertAlmostEqual(x["down_improve"],math.log(2),12)
        self.assertAlmostEqual(x["up_improve"],0,12)
        self.assertEqual(x["E_down_n"],5);self.assertEqual(x["L_up_n"],5)
        self.assertAlmostEqual(x["E_turn"],math.log(4),12)
        self.assertAlmostEqual(x["L_market"],.015,12)
    def test_scale_invariance(self):
        d,r,s=fixture();a=self.calc(d,r,s)
        for row in r:row["adjusted_close"]*=10
        b=self.calc(d,r,s)
        self.assertAlmostEqual(a["down_improve"],b["down_improve"],12)
    def test_turnover_not_volume(self):
        d,r,s=fixture();a=self.calc(d,r,s)
        for row in r[16:]:row["turn_pp"]*=2
        b=self.calc(d,r,s)
        self.assertAlmostEqual(b["down_improve"]-a["down_improve"],math.log(2),12)
        self.assertAlmostEqual(b["up_improve"]-a["up_improve"],-math.log(2),12)
    def test_flat_window_unknown(self):
        d,r,s=fixture()
        for row in r[1:16]:row["adjusted_close"]=100.
        x=self.calc(d,r,s);self.assertIsNone(x["down_improve"]);self.assertIsNone(x["up_improve"])
    def test_missing_market_not_imputed(self):
        d,r,s=fixture();r[1]["market_log_return"]=None
        self.assertIsNone(self.calc(d,r,s)["E_market"])
    def test_bad_inputs(self):
        d,r,s=fixture()
        with self.assertRaises(ValueError):self.calc(d,r[:-1],s)
        with self.assertRaises(ValueError):self.calc(d,r+[r[-1]],s)
        with self.assertRaises(ValueError):self.calc(d,r[::-1],s)
        with self.assertRaises(ValueError):self.calc(d[:-1],r,s)
        with self.assertRaises(ValueError):self.calc(d,r,d[-2])
        with self.assertRaises(ValueError):pir01(d,r,s,clean61=True,certified=False)
        r[5]["turn_pp"]=0
        with self.assertRaises(ValueError):self.calc(d,r,s)
    def test_bridge_or_st_rejected(self):
        d,r,s=fixture();r[15]["clean"]=False
        with self.assertRaises(ValueError):self.calc(d,r,s)

if __name__=="__main__":unittest.main(verbosity=2)
