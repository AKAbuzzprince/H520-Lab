# H520 local deployment and validation scope decision
China date: 2026-12-12
Status: LOCAL_DEPLOYMENT_PENDING / NO_ADMITTED_WARMUP / NO_SCORING.

## Evidence
- Shallow synthetic formula audit 48795739618 passed 1000 paths.
- Receipt QA V2 48824521179 passed 5 tests; synthetic only.
- Public daily feed run 48723801641 returned SKIP before 20:00 China time; not a successful capture.
- No verified durable private archive has been observed. No market data or sealed holdout requested by this deployment preparation.

## Local deployment
Use a private persistent computer, not an ephemeral public GitHub runner. Run from H520-Lab clone at current verified source. Requires Python 3.9+ and Asia/Shanghai tzdata (install tzdata if necessary). In a local virtual environment install the approved BaoStock 0.9.4 wheel, verifying SHA256 0bf71c6069ab5890ff3596632f9c3f8f1fbc6bfcac582c2f9d6a5c11ab2cfaf8 before installing, as in .github/workflows/h520-daily-feed-gate.yml. Do not enable paid services.
- Capture and QA: python scripts/h520_local_runner.py --archive PRIVATE_ABSOLUTE_PATH --capture
- Offline QA only: python scripts/h520_local_runner.py --archive PRIVATE_ABSOLUTE_PATH
- Execute on exchange days after 20:00 Beijing time, preferably 20:15, before midnight. No historical date override. Existing capture files never overwritten. On POSIX private dir chmod700. On Windows use a local user-only directory and check ACLs, not a shared/synced directory. No raw uploads, no live orders. Runner returns aggregate receipts, not admission.
- Local computer must be on and connected. A local scheduler is not deployed by this document; user or authorized local agent must install it. Share only aggregate receipt JSON and hash, never raw files or credentials.
- Passing QA does not certify independent roster, stable identity, factor continuity, trusted timestamps or calendar continuity. Existing SQLite archive remains development-only and is not activated.

## Resolve two challenger draft variants without expanding approval
The formal protocol research/H520-prospective-freeze-2026-12-09.md is unchanged and authoritative for formal B02. Its approved cutoff is 2027-06-30. The two separate SHALLOW drafts are unactivated alternatives, not governing protocols. In particular, 2027-12-31 and 100 matured dates in H520-SHALLOW-validation-proposal-2026-12-11.md are an unapproved extended-horizon option, not permission to collect or score after June30; the SHALLOW01 draft respects the currently approved collection scope but proposes 60 matured dates and 40 trades per arm, with possible insufficient power. Neither draft authorizes challenger scoring. Before activation select exactly one prospective preregistration, reconcile seed, sample minimum and drawdown gates, obtain explicit approval of any changed time/scope, and freeze before viewing new outcomes. No post-outcome adjustment. Under the current cutoff, 100 distinct mature scored days is impossible even before holidays: at most 145 weekdays from Dec10 to Jun30 minus 60 warmup = 85. If adequate evidence cannot be accumulated, report inconclusive. No retroactive credit for operational scanner data or missed capture.
