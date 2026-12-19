# -*- coding: utf-8 -*-
"""FDT-SOURCE-ADMISSION-01 / SM01: bounded, in-platform QA only.
Run once in the authorised SuperMind research notebook, not a trading strategy.
No raw records, prices, returns, market outcomes, account information or file writes.
"""
import json
import pandas as pd
import numpy as np

CUTOFF = "2026-09-24"
SYMBOLS = ["000001.SZ", "000089.SZ", "000858.SZ",
           "600000.SH", "600237.SH", "600519.SH"]
WINDOWS = [("20190617", "20190621"), ("20220620", "20220624"),
           ("20240617", "20240621"), ("20260914", "20260918")]
ACTIVE = [f"act_{side}_{size}" for side in ("buy", "sell")
          for size in ("xl", "l", "m")]
PASSIVE = [f"pas_{side}_{size}" for side in ("buy", "sell")
           for size in ("xl", "l", "m")]
FIELDS = ACTIVE + PASSIVE
# Audit tolerance only: not an optimized trading parameter.
ROUNDING_REL = 0.005
ROUNDING_ABS_YUAN = 1.0

def _date(value):
    t = pd.Timestamp(value)
    if pd.isna(t):
        raise ValueError("INVALID_DATE")
    if t.tzinfo is not None:
        t = t.tz_convert("Asia/Shanghai").tz_localize(None)
    return t.normalize()

def _frame(mapping, symbol, columns, allowed_dates):
    if not isinstance(mapping, dict):
        raise ValueError("NOT_DICT")
    if symbol not in mapping or not isinstance(mapping[symbol], pd.DataFrame):
        return None, 0
    f = mapping[symbol]
    if not set(columns).issubset(f.columns):
        raise ValueError("REQUIRED_COLUMNS_MISSING")
    f = f.loc[:, columns].copy()
    f.index = pd.DatetimeIndex([_date(x) for x in f.index])
    if f.index.has_duplicates:
        raise ValueError("DUPLICATE_DATE")
    if any(x > _date(CUTOFF) or x not in allowed_dates for x in f.index):
        raise ValueError("OUT_OF_SCOPE_DATE")
    return f.apply(pd.to_numeric, errors="coerce"), len(f)

def _audit_block(days, flow, quote):
    out = dict(expected_keys=len(days)*len(SYMBOLS), flow_keys=0,
               quote_keys=0, missing_quote_keys=0, zero_turnover_keys=0,
               valid_trading_keys=0, missing_flow_on_positive_turnover=0,
               invalid_flow_keys=0, subtotal_exceeds_turnover_keys=0,
               zero_subtotal_on_positive_turnover=0)
    if not isinstance(flow, dict) or not isinstance(quote, dict):
        raise ValueError("NOT_DICT")
    if set(flow).difference(SYMBOLS) or set(quote).difference(SYMBOLS):
        raise ValueError("UNEXPECTED_SECURITY")
    for s in SYMBOLS:
        f, nf = _frame(flow, s, FIELDS, days)
        q, nq = _frame(quote, s, ["turnover"], days)
        out["flow_keys"] += nf
        out["quote_keys"] += nq
        for d in days:
            if q is None or d not in q.index:
                out["missing_quote_keys"] += 1
                continue
            total = float(q.at[d, "turnover"])
            if not np.isfinite(total) or total < 0:
                out["missing_quote_keys"] += 1
                continue
            if total == 0:
                # A no-turnover day is not automatically source missing or an observed zero flow.
                out["zero_turnover_keys"] += 1
                if f is not None and d in f.index:
                    vals = f.loc[d, FIELDS].to_numpy(dtype=float)
                    if not np.isfinite(vals).all() or (vals < 0).any():
                        out["invalid_flow_keys"] += 1
                    elif vals.sum() > ROUNDING_ABS_YUAN:
                        out["subtotal_exceeds_turnover_keys"] += 1
                continue
            if f is None or d not in f.index:
                out["missing_flow_on_positive_turnover"] += 1
                continue
            vals = f.loc[d, FIELDS].to_numpy(dtype=float)
            if not np.isfinite(vals).all() or (vals < 0).any():
                out["invalid_flow_keys"] += 1
                continue
            # Partial active and passive subtotals tested separately.
            # Do not add both sides or interpret order size as institutional identity.
            active = float(f.loc[d, ACTIVE].sum())
            passive = float(f.loc[d, PASSIVE].sum())
            tolerance = max(ROUNDING_ABS_YUAN, ROUNDING_REL*total)
            if active > total+tolerance or passive > total+tolerance:
                out["subtotal_exceeds_turnover_keys"] += 1
                continue
            if active == 0 and passive == 0:
                # Flag ambiguity; never impute all-small orders as valid signed flow.
                out["zero_subtotal_on_positive_turnover"] += 1
                continue
            out["valid_trading_keys"] += 1
    return out

def run_probe(calendar_fn, money_fn, price_fn):
    report = {"probe":"FDT-SOURCE-ADMISSION-01-SM01",
              "status":"BLOCK_SAMPLE_ACCESS", "cutoff": CUTOFF,
              "planned_windows":len(WINDOWS), "planned_symbols":len(SYMBOLS),
              "max_calls":3*len(WINDOWS), "calls_attempted":0, "blocks":[],
              "raw_exported":False, "alpha_tested":False,
              "investor_identity_established":False,
              "full_active_flow_measured":False,
              "live_availability_validated":False}
    for start, end in WINDOWS:
        if _date(end) > _date(CUTOFF):
            raise ValueError("REQUEST_AFTER_CUTOFF")
        block = {"start": start, "end": end}
        phase = "calendar"
        try:
            report["calls_attempted"] += 1
            dates = pd.DatetimeIndex([_date(v) for v in calendar_fn(
                start_date=start, end_date=end)])
            if (len(dates) == 0 or dates.has_duplicates or
                    any(v < _date(start) or v > _date(end) for v in dates)):
                raise ValueError("CALENDAR_INVALID")
            phase = "money"
            report["calls_attempted"] += 1
            flow = money_fn(security_list=SYMBOLS, start_date=start,
                            end_date=end, fre_step="1d", fields=FIELDS,
                            count=None, is_panel=False)
            # Stop on empty / unavailable first response; no retry.
            if not isinstance(flow, dict) or not any(
                isinstance(v, pd.DataFrame) and len(v) for v in flow.values()):
                raise ValueError("EMPTY_OR_UNEXPECTED_FLOW")
            phase = "turnover"
            report["calls_attempted"] += 1
            quote = price_fn(securities=SYMBOLS, start_date=start,
                             end_date=end, fre_step="1d", fields=["turnover"],
                             skip_paused=False, fq=None, bar_count=0, is_panel=False)
            phase = "integrity"
            block.update(_audit_block(dates, flow, quote))
            bad = sum(block[k] for k in ("missing_quote_keys",
                      "missing_flow_on_positive_turnover", "invalid_flow_keys",
                      "subtotal_exceeds_turnover_keys",
                      "zero_subtotal_on_positive_turnover"))
            block["status"] = ("PASS_SAMPLE_INTEGRITY_ONLY"
                               if bad == 0 and block["valid_trading_keys"] > 0
                               else "NOT_QUALIFIED_SAMPLE")
            report["blocks"].append(block)
            # Stop at the first integrity failure. No relaxed or retried calls.
            if block["status"] != "PASS_SAMPLE_INTEGRITY_ONLY":
                report["status"] = "BLOCK_SAMPLE_INTEGRITY"
                break
        except Exception as exc:
            # Never expose server error bodies, account details, or market records.
            block.update(status="BLOCK_PROBE", phase=phase,
                         error_type=type(exc).__name__)
            if isinstance(exc, ValueError) and str(exc) in {
                "NOT_DICT", "REQUIRED_COLUMNS_MISSING", "DUPLICATE_DATE",
                "OUT_OF_SCOPE_DATE", "UNEXPECTED_SECURITY", "INVALID_DATE",
                "CALENDAR_INVALID", "EMPTY_OR_UNEXPECTED_FLOW"}:
                block["reason"] = str(exc)
            report["blocks"].append(block)
            break
    if (len(report["blocks"]) == len(WINDOWS) and all(
         b["status"] == "PASS_SAMPLE_INTEGRITY_ONLY" for b in report["blocks"])):
        report["status"] = "PASS_SAMPLE_ACCESS_ONLY"
    return report

def main():
    try:
        from mindgo_api import get_trade_days, get_money_flow_step, get_price
    except ImportError:
        print("FDT_SM01_GATE " + json.dumps({
            "status":"BLOCK_AUTHORISED_ENVIRONMENT",
            "probe":"FDT-SOURCE-ADMISSION-01-SM01",
            "alpha_tested":False, "raw_exported":False}))
        return
    print("FDT_SM01_GATE " + json.dumps(
        run_probe(get_trade_days, get_money_flow_step, get_price),
        ensure_ascii=False, sort_keys=True))

if __name__ == "__main__":
    main()

