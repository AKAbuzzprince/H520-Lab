"""H520 daily-feed admission gate. Pure validation; does not trade or publish rows.

Input bundle: target_date, previous_session, observed_at (offset-aware ISO),
allowed_start/end, roster (code -> stable security_id), bars (BaoStock raw
adjustflag=3 records), actions (daily factor records), previous (code ->
security_id, date, close, factor, tradestatus), verified_initial_factors
(code -> factor as of target date). All roster/identity and calendar inputs
must be independently checked by the caller. No missing-factor imputation.
Provider revisions to old dates are not applied by this module.
Output is an aggregate receipt only; no prices or codes printed.
"""
import datetime as dt
import hashlib
import json
import math
import re
import sys
import unittest
from collections import Counter
from zoneinfo import ZoneInfo

MAIN = re.compile(r"(sz\.(00[0-3])|sh\.60[0135])[0-9]{3}$")
REQUIRED = {"date", "code", "open", "high", "low", "close", "preclose",
            "volume", "amount", "turn", "tradestatus", "isST", "adjustflag"}

def number(x):
    try:
        v = float(x)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError):
        return None

def digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False,
        separators=(",", ":"), allow_nan=False).encode()).hexdigest()

def gate(bundle):
    day = dt.date.fromisoformat(bundle["target_date"])
    prev_day = dt.date.fromisoformat(bundle["previous_session"])
    lower = dt.date.fromisoformat(bundle["allowed_start"])
    upper = dt.date.fromisoformat(bundle["allowed_end"])
    observed = dt.datetime.fromisoformat(bundle["observed_at"])
    if observed.tzinfo is None:
        raise ValueError("observed_at must carry UTC offset")
    local = observed.astimezone(ZoneInfo("Asia/Shanghai"))
    if not lower <= day <= upper or prev_day >= day:
        raise ValueError("date boundary or calendar order")
    if local.date() < day or (local.date() == day and local.hour < 18):
        raise ValueError("observation before end-of-day gate")
    roster = {k: v for k,v in bundle["roster"].items() if MAIN.fullmatch(k)}
    if not roster or any(not isinstance(v,str) or not v for v in roster.values()):
        raise ValueError("empty roster or unverified security identity")
    if len(set(roster.values())) != len(roster):
        raise ValueError("duplicate stable security identity")
    bars = {}
    for row in bundle["bars"]:
        if not REQUIRED <= row.keys():
            raise ValueError("missing raw daily fields")
        if row["date"] != day.isoformat():
            raise ValueError("wrong bar date")
        code = row["code"]
        if not MAIN.fullmatch(code):
            continue
        if code in bars:
            raise ValueError("duplicate mainboard daily bar")
        if str(row["adjustflag"]) != "3":
            raise ValueError("non-raw price")
        bars[code] = row
    actions = {}
    for row in bundle["actions"]:
        if row["dividOperateDate"] != day.isoformat():
            raise ValueError("factor date mismatch")
        code = row["code"]
        if not MAIN.fullmatch(code):
            continue
        if code in actions:
            raise ValueError("duplicate action record")
        factor = number(row["backAdjustFactor"])
        if factor is None or factor <= 0:
            raise ValueError("invalid action factor")
        actions[code] = factor
    prev = bundle["previous"]
    initial = bundle.get("verified_initial_factors", {})
    counts = Counter()
    state = {}
    for code, identity in roster.items():
        row = bars.get(code)
        if row is None:
            counts["missing_bar"] += 1
            continue
        status = str(row["tradestatus"])
        st = str(row["isST"])
        old = prev.get(code)
        flags = []
        if status not in ("0","1"):
            flags.append("unknown_trade_status")
        if st not in ("0","1"):
            flags.append("unknown_st")
        if old is not None and old["security_id"] != identity:
            flags.append("identity_change")
            old = None
        if old is not None and old["date"] != prev_day.isoformat():
            flags.append("previous_session_gap")
            old = None
        base = number(old["factor"]) if old is not None else number(initial.get(code))
        factor = actions.get(code, base)
        if factor is None or factor <= 0:
            flags.append("missing_factor")
            factor = None
        op, hi, lo, cl, pre, vol, amt, turn = (
            number(row[k]) for k in ("open","high","low","close","preclose","volume","amount","turn"))
        if status == "1":
            if (any(v is None for v in (op,hi,lo,cl,pre,vol,amt,turn))
                or min(op,hi,lo,cl,pre,vol,amt) <= 0 or hi < max(op,cl)
                or lo > min(op,cl) or not 0 <= turn <= 100):
                flags.append("invalid_normal_bar")
            if old is not None and str(old["tradestatus"]) == "1" and factor is not None:
                old_close, old_factor = number(old["close"]), number(old["factor"])
                if (old_close is not None and old_factor is not None
                    and old_close > 0 and old_factor > 0 and pre is not None and pre > 0):
                    if abs(pre*factor/(old_close*old_factor)-1) > .005:
                        flags.append("factor_bridge")
                else:
                    flags.append("missing_previous_basis")
        if status == "0":
            counts["suspended"] += 1
        if st == "1":
            counts["st"] += 1
        for flag in flags:
            counts[flag] += 1
        normal = status == "1" and st == "0" and not flags
        counts["eligible_normal"] += int(normal)
        # Quarantined records are not permitted to seed subsequent factor state.
        # A resync from independently checked factor history is required.
        if not flags:
            state[code] = {"security_id":identity,"date":day.isoformat(),
                "close":cl,"factor":factor,"tradestatus":status}
    outside = len(set(bars)-set(roster))
    fatal = sum(counts[k] for k in ("missing_bar","unknown_trade_status","unknown_st",
        "identity_change","previous_session_gap","missing_factor","invalid_normal_bar",
        "factor_bridge","missing_previous_basis"))
    receipt = {"target_date":day.isoformat(),"roster":len(roster),"bars":len(bars),
        "coverage":(len(roster)-counts["missing_bar"])/len(roster),
        "out_of_roster":outside,"action_rows":len(actions),"flags":dict(counts),
        "payload_sha256":digest({"bars":sorted(bars.values(),key=lambda r:r["code"]),
            "actions":actions,"roster":roster,"previous":prev,"initial":initial}),
        "observed_at":observed.isoformat(),"pass":fatal == 0 and outside == 0,
        "scope":"technical daily admission only; no provider license or independent alpha certification"}
    return receipt, state

def fixture():
    codes = ["sh.600001","sz.000002"]
    day, prior = "2026-09-24","2026-09-23"
    def row(code, **kw):
        v={"date":day,"code":code,"open":"10","high":"11","low":"9",
            "close":"10","preclose":"10","volume":"1000","amount":"10000",
            "turn":"4","tradestatus":"1","isST":"0","adjustflag":"3"}
        v.update(kw)
        return v
    return {"target_date":day,"previous_session":prior,
        "allowed_start":"2025-01-01","allowed_end":"2026-09-24",
        "observed_at":"2026-09-24T19:00:00+08:00",
        "roster":dict(zip(codes,["S1","S2"])),"bars":[row(c) for c in codes],
        "actions":[],"previous":{c:{"security_id":s,"date":prior,"close":10,
            "factor":1,"tradestatus":"1"} for c,s in zip(codes,["S1","S2"])},
        "verified_initial_factors":{}}

class GateTests(unittest.TestCase):
    def test_nominal_and_order_independent(self):
        b=fixture(); a,s=gate(b)
        self.assertTrue(a["pass"]);self.assertEqual(a["flags"]["eligible_normal"],2)
        b["bars"].reverse();self.assertEqual(gate(b)[0]["payload_sha256"],a["payload_sha256"])
        self.assertEqual(len(s),2)
    def test_corporate_action(self):
        b=fixture(); r=b["bars"][0]; r.update(open="5",high="5.5",low="4.5",close="5",preclose="5")
        b["actions"]=[{"code":r["code"],"dividOperateDate":b["target_date"],"backAdjustFactor":"2"}]
        a,s=gate(b);self.assertTrue(a["pass"]);self.assertEqual(s[r["code"]]["factor"],2)
    def test_unreported_action_quarantine(self):
        b=fixture();b["bars"][0].update(open="5",high="5.5",low="4.5",close="5",preclose="5")
        a,s=gate(b);self.assertFalse(a["pass"]);self.assertEqual(a["flags"]["factor_bridge"],1)
        self.assertNotIn(b["bars"][0]["code"],s)
    def test_suspension(self):
        b=fixture();b["bars"][0].update(tradestatus="0",volume="",amount="",turn="")
        a,_=gate(b);self.assertTrue(a["pass"]);self.assertEqual(a["flags"]["eligible_normal"],1)
    def test_st(self):
        b=fixture();b["bars"][0]["isST"]="1";a,_=gate(b)
        self.assertTrue(a["pass"]);self.assertEqual(a["flags"]["st"],1)
        self.assertEqual(a["flags"]["eligible_normal"],1)
    def test_missing_bar(self):
        b=fixture();b["bars"].pop();a,_=gate(b)
        self.assertFalse(a["pass"]);self.assertEqual(a["coverage"],.5)
    def test_missing_factor(self):
        b=fixture();b["previous"].pop("sh.600001");a,_=gate(b)
        self.assertFalse(a["pass"]);self.assertEqual(a["flags"]["missing_factor"],1)
    def test_identity_reuse(self):
        b=fixture();b["previous"]["sh.600001"]["security_id"]="OLD"
        a,_=gate(b);self.assertFalse(a["pass"]);self.assertEqual(a["flags"]["identity_change"],1)
    def test_duplicate(self):
        b=fixture();b["bars"].append(b["bars"][0])
        with self.assertRaises(ValueError):gate(b)
    def test_bad_adjustflag(self):
        b=fixture();b["bars"][0]["adjustflag"]="1"
        with self.assertRaises(ValueError):gate(b)
    def test_future_boundary(self):
        b=fixture();b["allowed_end"]="2026-09-23"
        with self.assertRaises(ValueError):gate(b)
    def test_before_close(self):
        b=fixture();b["observed_at"]="2026-09-24T14:55:00+08:00"
        with self.assertRaises(ValueError):gate(b)
    def test_invalid_action_date(self):
        b=fixture();b["actions"]=[{"code":"sh.600001","dividOperateDate":"2026-09-25","backAdjustFactor":"2"}]
        with self.assertRaises(ValueError):gate(b)
    def test_outside_roster(self):
        b=fixture();r=b["bars"][0].copy();r["code"]="sh.600003";b["bars"].append(r)
        a,_=gate(b);self.assertFalse(a["pass"]);self.assertEqual(a["out_of_roster"],1)

if __name__ == "__main__":
    if len(sys.argv)==2 and sys.argv[1]=="--self-test":
        unittest.main(argv=[sys.argv[0]],verbosity=2)
    elif len(sys.argv)==2:
        with open(sys.argv[1],encoding="utf-8") as f:receipt,_=gate(json.load(f))
        print(json.dumps(receipt,ensure_ascii=False,sort_keys=True))
        sys.exit(0 if receipt["pass"] else 2)
    else:
        raise SystemExit("usage: h520_feed_gate.py --self-test | local-bundle.json")
