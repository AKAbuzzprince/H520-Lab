# H520 anti-overfit final research freeze — 2026-12-17

Status: RESEARCH_ONLY / HISTORICAL_REPAIR_CLOSED / SHADOW_ONLY.
This is a research decision record, not a change to S25, a live order system, or a claim of proven out-of-sample alpha.

## Evidence and audit scope
Frozen development end: 2026-09-24. No sealed sample is used in this review.
Six completed artifacts were actually opened, ZIP CRC checked, and SHA-256 matched to their GitHub metadata. All 128 available account NAV series were independently read; total return and MDD recalculated from initial capital and daily NAV. Maximum absolute arithmetic error < 4e-16. This is arithmetic verification, not independent raw-data matching or independent reproduction of the entire engine. Parent parity fields are reported as zero by the original runners.

| Study | Run ID | Artifact ID | Account paths |
|---|---:|---:|---:|
| ORTH01 | 49833502271 | 17014859813 | 14 |
| TRANSFER01 | 49834478850 | 17018540327 | 12 |
| INTERACTION01 | 49835916106 | 17016429204 | 6 |
| RANK-REPAIR01 | 49837734093 | 17019256020 | 24 |
| EXEC-REPAIR01 | 49838678501 | 17019023678 | 48 |
| REGIME-REPAIR01 | 49839891721 | 17020771111 | 24 |

## Final market-state repair decision
Reject MA20 breadth half-sizing. At 20k initial capital with conservative next-open exit and 25bp adverse sell-price stress:
| Variant | BASE50 return | COMBINED75 return |
|---|---:|---:|
| UNGATED | 43.0243% | 23.4357% |
| MA20_HALF | 23.0462% | 10.2985% |
| MA18_HALF | 24.0560% | 8.759% |
| MA22_HALF | 19.7053% | 7.13% |
| HIST_MEAN | 28.6997% | 19.83% |
| FIXED75 | 31.2424% | 15.92% |

MA20 real-vs-199 retrospective circular-shift diagnostic ranks: 156/200 and 166/200 (20k); 155/200 and 147/200 (200k). Not exact p-values. Target budget controls are not exact realised exposure matches. At 20k, BASE50 mean exposure falls from 6.06% to 3.54%, unaffordable signals rise from 42 to 110; COMBINED75 from 5.96% to 3.58%, unaffordable from 52 to 113. All four environments underperform both HIST_MEAN and FIXED75 on cumulative return. Reduced drawdown alone is insufficient.

## Freeze decisions
- STRICT: retain exact original F60/SHALLOW top-pick intersection; reject near-consensus expansion. Inherited selection edge cases remain as in original engine.
- ADV: retain prior 60 signal ADV percentile, min 20, neutral 0.5; target weight 0.125+0.25*p. Historical evidence is conditional, not universal or verified OOS.
- GAP: preserve original signal-gap multiplier (>=5 sessions 1; >=3 0.5; otherwise 0.25), including blocked signals in history. Risk/execution role; not independent causal alpha.
- STOP4: close-confirmed gross price trigger; execution only at a feasible later opening, not guaranteed realised loss bound.
- TIME5: retain original scheduled holding cap; next-open execution is a separate conservative stress variant, not a new live rule.
- Reject TOP2/3/4 and market breadth gate. No new parameter search, ranking threshold search, or regime filtering on the same development sample.

## Remaining material risks and final qualification
20k, SLIP25 ungated: BASE50 total return 43.0243%, MDD 19.5279%, CAGR 3.7492%; COMBINED75 total return 23.4357%, MDD 22.1139%, CAGR 2.1893%. COMBINED75 segments 2017-20 +2.73%, 2021-24 -9.79%, 2025-2026-09-24 +33.20%. Removing top five closed-trade log contributions leaves -22.37% (diagnostic, not a counterfactual replay). At 200k under same stress: 8.06% total return, 27.66% MDD. Recent and tail dependence remain unresolved. Shared data, repeated hypothesis selection, inherited adjusted-value proxy, price-limit assumptions, and day-bar matching cannot prove causal inference or executable auction fills. Execution stress variant also uses a different sell eligibility boundary from the strict parent's open threshold; it is a specified adverse-price scenario, not a certified worst-case bound.

Final grade: B (historical research candidate); not approved as a long-term compounding or full-capital live system. No promotion of S25. Maintain the previously authorized shadow observation unchanged; keep all new research variants separate. End historical parameter repair. Prospective evaluation should log all signals, decision-time features and budget, planned vs executable entry/exit, missed orders, fees and realized shadow P/L, with frozen fixed-weight comparator; log actual timestamps and prevent post-hoc deletion. Proposed review checkpoints 20 and 50 closed trades, process errors monitored immediately; those counts are review checkpoints, not statistical proof or permission to trade. No access to the sealed sample or retrospective relabeling. Any future architecture modification requires a new preregistered study and a new independent validation interval.
