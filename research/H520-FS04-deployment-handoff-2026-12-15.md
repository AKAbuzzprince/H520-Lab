# FS04 deployment handoff | 2026-12-15
Status: SYNTHETIC_FOUNDATION_COMPLETE / PRIVATE_CAPTURE_DEPLOYMENT_PENDING / NO_FORMAL_ADMISSION / NO_LIVE_ORDERS.

## Verified engineering evidence
- FS04A run 49502657663, job 152396787559: seven journal tests successful.
- FS04B run 49503401411: ten planner tests and 400 rank-list plus 400 order comparisons against pinned parent successful on 200 synthetic snapshots.
- FS04C run 49503828137, job 152400758347: 7+10+10 tests successful, verified job logs. Synthetic lifecycle covers normal fifth close, close-triggered STOP8 and blocked exit, prior-close order cap, no same-open refill, same-code holdings, risk warning, missing execution gate, corporate-action failure. Not actual fills, raw feature reconstruction, durable account resume or full independent parent engine parity.
- No further synthetic-only research branch planned. No change to frozen selection or formal B02 prospective protocol.

## Deployment gate
The existing local capture and scheduler are the next concrete action. No private archive receipt or actual admitted session has been inspected in this review. Do not count public aggregate feed receipts as warmup; do not retrieve sealed dates, retrospectively fill missed days, upload raw data to public GitHub, or label operational observations formal prospective.
Run from the repository root on a private persistent computer with Python and the repository checked out. Install the pinned client once:
    python -m pip install baostock==0.9.4
Windows PowerShell (private user directory outside Git, ACL must be checked by owner):
    python scripts/h520_scheduled_capture.py --preflight --archive "$env:LOCALAPPDATA\H520-private\raw"
At or after 20:15 Beijing time on the current approved trading day:
    python scripts/h520_scheduled_capture.py --tick --archive "$env:LOCALAPPDATA\H520-private\raw"
Optional local receipt inspection, no market access:
    python scripts/h520_capture_receipt_audit.py --archive "$env:LOCALAPPDATA\H520-private\raw"
On macOS/Linux use a private path outside Git (directory permission 0700), e.g. "$HOME/.h520-private/raw".
Do not use --tick with a historical date; scheduler has no date override. Existing captures never overwritten, at most three reserved attempts per day. Only same-day raw capture after approved gate. If local command returns hold, retain receipt and investigate actual reason, do not bypass.
Return only aggregate status, date, row count and digest to this chat. Do not upload raw payload or private ledger. First successful capture must be verified through receipt inspection; it is raw QA only. Formal admission requires independent exchange roster/calendar, stable security identity, factor continuity, timestamp/immutability and execution parity gates, and 60 eligible new-data-only warmup sessions from 2026-12-10, original cutoff unchanged.
Operational journal is separate from archive, no automatic use of manual candidate rank as certified FS-R0. Planner currently accepts synthetic inputs only, lifecycle currently in-memory synthetic state. A live-data adapter and durable account state remain incomplete; real-data validation is blocked until actual private capture evidence. No new strategy tuning and no live orders.
