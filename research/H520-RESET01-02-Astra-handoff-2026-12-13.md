# RESET01/02 closure and Astra independent handoff — 2026-12-13
Status: RESEARCH_ONLY / ALPHA_NOT_VALIDATED / FILLS_NOT_VALIDATED

## Verified evidence
RESET01 run 49073088241, source a85489e69d544ea8fdb7f88498ac07a6253a3717. RESET02 run 49087889577, source bdaf0908a6d8a02f6e806742554936f985a88a3a. All six jobs succeeded. Summary artifact 16665214094 sha256:3623f90e29bf0717f5384969d8418c17c44f3f2e44704ae1f98e06b7eae41ad4.
2364 exchange dates; 2,529,717 repair stock-days, state3 1,606,978, state7 922,739. No cooldown. State3/7 share C[t]>C[t-5] and C[t]>MA5; state7 additionally MA5<MA20. Full controls: date-industry centering, log inferred float cap, log amount20, turn20, log returns1/5/20/60, sigma20, downside RMS20, ROOM60. Same-support comparison with >=5 per arm before and after endpoint observation. Reused development, not independent inference.

| Endpoint | Raw contrast pp | Adjusted pp |
|---|---:|---:|
| Return1 | -.062943 | -.002214 |
| Return3 | .010917 | -.074271 |
| Return5 | .087680 | -.110856 |
| Return10 | .304404 | -.023546 |
| Return20 | .547066 | .200894 |
| Return30 | .596208 | .313634 |
| Return60 | .636851 | .481408 |
| Loss5 <=-10% | -1.808821 | .524809 |
| Gain5 >=10% | -1.251802 | -.090301 |
| MAE5 (signed) | .667685 | -.026807 |
| MFE5 | -.821730 | -.131287 |
| MAE20 (signed) | 1.046985 | .181454 |
| MFE20 | -1.137799 | -.204373 |

Shared RETURN5, RETURN20, LOSS5, GAIN5 counts and estimates reproduce RESET01 (floating-point precision). Four-endpoint Holm family in RESET02: RETURN20 p=.151170, LOSS5 p=.019796, MAE5 p=.393921, MFE5 p=.007199. Nominal intervals for RETURN20 [-.010196,.434250]pp, LOSS5 [.155356,.894233]pp, MAE5 [-.088504,.031126]pp, MFE5 [-.211226,-.058096]pp. No interval for 30/60d endpoints; do not claim significance.

Nested LOSS5 contrasts pp: raw -1.808821; size/liquidity -1.436922; add momentum +.966756; add volatility +.642623; add ROOM60 +.524809. This is a sequential association, not causal allocation. Not merely low-volatility: momentum control bundle is where sign changes.
RETURN60 by block pp: 2017-18 +.546765, 2019-20 +1.043725, 2021-22 +.183264, 2023-24 -.084574, 2025-26 +.942258. Four of five positive point estimates, uncertain.
State7 own day-weighted gross mean 5d .045181%, 20d .253397%, 30d .375729%, 60d .766263%; all below approximate 1% round-trip proportional 50bps cost floor (net60=(1+.007662631)*.995/1.005-1). These are each arm's own valid-date means, not necessarily same-support contrasts. No portfolio or actual fee schedule claim.

## Independent Astra task
Challenge the hypothesis that a short-cycle repair state is genuinely special, not merely a nonlinear encoding of recent price history. Read exact RESET01/02 workflow, logs, summary and sufficient statistics. Explain whether momentum controls remove confounding, overlapping price-state information, or both; no causal conclusions from nested regression. Investigate whether differences across horizons are endpoint support, delayed recovery, or economic mechanism. Design the already proposed RESET03 first entry/persistence/reentry contrast without redefining strategy, and one robust matched or stock/date FE test with overlap diagnostics. Do not tune thresholds or search auxiliary factors yet. Provide explicit stop criteria and a concise decision: continue body research, demote to state descriptor, or retire. No unsupported claim of new independent backtest; source and code required if actually run.

## Boundaries
No dates after 2026-09-24, sealed holdout or prospective changes. Daily observation exception does not authorize research. F60 and shallow remain frozen comparators. No new trading rule, deployment, account optimization or auxiliary promotion. Industry timestamp, float cap proxy, missing/blocked path selection, nonlinear overlap, stock/date clustering and exact matching remain limitations. MAE/MFE and daily barrier observations are not executable intraday profits. RESET03 not started pending independent mechanism review per governance.
