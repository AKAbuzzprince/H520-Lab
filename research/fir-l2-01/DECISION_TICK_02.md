# FIR-TICK-02 | Independent replication adjudication
Date: 2026-12-19 China time
Status: NOT_QUALIFIED_MEASUREMENT / UNSIGNED_BRANCH_FROZEN
Source: https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50353343355
Head: 97c9935ba8a7cf4f95a47a56ee9aa4b340afea92
Job: 155336096848; workflow conclusion: success; gate: NOT_QUALIFIED_MEASUREMENT.
Artifact: 17252028082 (fir-tick-02-unsigned-replication), sha256:c9456be7ed3db3382a740a1cc2c0cbdee554d5f3c6cccd8f11ae6bb945e29d03.
## Frozen gate result
33/36 QA days, 11/12 eligible blocks, 7,784 labelled nonzero windows. Equal-block balanced accuracy 68.3448%, weighted 68.3394%, worst leave-one-out 65.5189%, buy recall 67.6496%, sell recall 69.0400%, coverage 74.8332%, conditional accuracy 90.5015% (diagnostic only). Only 8/11 eligible blocks reach 55% strict accuracy = 72.7273%, below the preregistered 75% requirement. All support gates and remaining measurement gates pass. Failed blocks: 2023-FEB 51.67%, 2025-MAY 26.51%, 2026-AUG 35.90%; 2024-MAY ineligible. 
## Decision
Do not qualify the unsigned tick proxy for deployment or run FIR-FEED-01 parity for this proxy. No threshold change, retrospective selection of high-coverage blocks, tuning, or independent test relabeling. Conditional accuracy is not population accuracy. Same-minute measurement does not establish future flow, executable returns, or alpha. 
A separate direct signed-execution feed feasibility check may be considered, using documented legal access and field semantics, independent of the failed reconstruction. No external feed has been acquired or validated, no cost or account changes authorized, and no further experiments launched by this record. If unavailable, stop deployment research rather than substitute aggregated snapshots.
S25 and ADV/GAP untouched. Sealed historical data untouched. Research only; alpha not validated.
