# FDT-SM03: schema discovery only; no market values exported.
import json
import pandas as pd
from mindgo_api import get_money_flow_step

S = ["000001.SZ", "600000.SH"]
START, END = "20260914", "20260918"
REQUIRED = {
    f"{p}_{s}_{k}" for p in ("act", "pas")
    for s in ("buy", "sell") for k in ("m", "l", "xl")
}
# These are candidate labels, not verified API fields or definitions.
CANDIDATE = {"act_buy_s", "act_sell_s", "pas_buy_s", "pas_sell_s"}

def probe(money=get_money_flow_step):
    report = {
        "probe": "FDT-SM03", "status": "BLOCK_SCHEMA",
        "cutoff": "2026-09-24", "calls": 1,
        "raw_exported": False, "alpha_tested": False,
        "full_active_flow_measured": False,
        "schemas": []
    }
    try:
        data = money(
            security_list=S, start_date=START, end_date=END,
            fre_step="1d", fields=None, count=None, is_panel=False
        )
        if not isinstance(data, dict) or set(data) != set(S):
            raise ValueError("UNEXPECTED_SECURITIES")
        for symbol in S:
            f = data[symbol]
            if not isinstance(f, pd.DataFrame) or f.empty or f.columns.has_duplicates:
                raise ValueError("INVALID_FRAME")
            d = pd.DatetimeIndex(pd.to_datetime(f.index))
            if d.tz is not None:
                d = d.tz_convert("Asia/Shanghai").tz_localize(None)
            d = d.normalize()
            if d.has_duplicates or not d.isin(pd.date_range(START, END)).all():
                raise ValueError("UNEXPECTED_DATE")
            fields = set(map(str, f.columns))
            report["schemas"].append({
                "rows": len(f),
                "fields": sorted(fields),
                "required_mid_large_present": REQUIRED.issubset(fields),
                "explicit_small_candidates_present": sorted(CANDIDATE & fields),
                "complete_small_candidate_labels": CANDIDATE.issubset(fields)
            })
        if not all(s["required_mid_large_present"] for s in report["schemas"]):
            raise ValueError("REQUIRED_FIELDS_MISSING")
        report["status"] = "PASS_SCHEMA_DISCOVERY_ONLY"
    except Exception as e:
        report["error_type"] = type(e).__name__
        if isinstance(e, ValueError) and str(e) in {
            "UNEXPECTED_SECURITIES", "INVALID_FRAME", "UNEXPECTED_DATE",
            "REQUIRED_FIELDS_MISSING"
        }:
            report["reason"] = str(e)
    print("FDT_SM03_GATE " + json.dumps(report, ensure_ascii=False, sort_keys=True))
    return report

if __name__ == "__main__":
    probe()
