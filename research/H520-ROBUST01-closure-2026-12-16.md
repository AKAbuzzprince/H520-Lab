# H520 ROBUST01 closure — 2026-12-16

Decision: HISTORICAL ROBUSTNESS C / PARAMETER FRAGILITY CONFIRMED / PROSPECTIVE OBSERVATION ONLY. Downgrade confidence in full-strategy historical robustness, not a new independent Astra verdict. Keep operational S25 baseline and ADV/ADV-GAP shadow observations unchanged; no real-trading promotion, no parameter replacement, no sealed data. Halt parameter search on the same historical development sample.

## Evidence and audit
Run 49790681311 completed all three jobs: RECENT 153397158933; FIVEY 153397159526; NEAR10Y 153397159376. Script commit 48d22e5fbad2816f048c8b8394f6b91c939d5906; workflow ce659affa13fc8ffca81bac1c3584b7d5e0f20c4. Each shard: 318 accounts, 954 tail checks, 312 common-entry comparisons, 6 parent NAV parity checks. Total: 954 perturbation accounts, 18 nonoverlapping reset accounts, 2862 tail checks, 936 common-entry comparisons, 18 exact baseline NAV parity checks (max error 0); baseline full-universe consensus stream parity 85/209/354 exact. All downloaded archives independently verified SHA256 and ZIP CRC, 642 entries each:
- RECENT 16996216729 a7ae28b146534d3e9c717610d67be11e3937f9d5e8eb5f8a619b859049590172
- FIVEY 16996336499 0ed256e626dc16f220befbd2131776518c650af84be7cd73019e1b8219562761
- NEAR10Y 16995948702 240f8cf73a057031a0cce28fe9b67154d796615efb3aaf16e14f35e59b44a150

## Local selection sensitivity
R25_ADV_GAP COMBINED75 near10 cumulative return %: original 36.008; turnover 3.5/4.5 -30.424/-21.31; gmax 2.5/3.5 -8.64/-12.00; volume ratio .7/.9 -31.690/-30.067; fast MA4/6 -7.08/-1.15. Joint loose/tight -38.678/-26.25. Signal Jaccard for turnover 3.5/4.5 .4673/.5172, volume ratio .7/.9 .2025/.1916; joint loose/tight .1150/.0865. The hard candidate thresholds, relative ranks and cooldown induce large signal-set changes; fragility is structural, not proof of a unique causal threshold. F-only/S-only near10 stress -25.80/-28.84%, worse than strict consensus; ablation changes trade counts so not a matched causal test.

28 selection perturbations excluding the baseline and two rank ablations; profitable in all three nested horizons under stress: FIX25 5/28, ADV 12/28, ADV-GAP 13/28. ADV-GAP selection positive counts recent/five/near10 20/14/18 out of 28. These are descriptive robustness counts, not probabilities or independent tests.

## Execution sensitivity
ADV-GAP near10 stress TIME4/5/6/7/8/9 8.86/36.01/-1.41/-10.08/-15.56/-10.63%. STOP3/4/5/6 36.18/36.01/38.59/35.64%; slope .15/.20/.25/.30/.35 19.28/25.56/36.01/34.79/37.18%. ADV history 40/60/80 29.53/36.01/36.01%; GAP variants 18.76–38.44%. This is local stability conditional on the frozen signal stream, not universal alpha. Of 22 execution challengers ADV-GAP 18 profitable across all nested stress horizons; FIX25 16 and ADV 17; some parameters are inert for a given arm and counts do not equal distinct independent strategies. GAP incremental efficacy remains unproven despite local sensitivity results.

## Nonoverlapping account resets, stress
| Arm | 2017–20 | 2021–24 | 2025–Sep24 2026 |
|---|---:|---:|---:|
| FIX25 | -7.08% | -6.12% | 18.79% |
| ADV | 4.87% | -13.16% | 25.90% |
| ADV-GAP | 4.91% | -9.88% | 33.89% |

Reset cash, position, ADV/GAP history; retains canonical causal selection cooldown. These differ from earlier nested horizon start policies and are not out-of-sample. Baseline ADV-GAP frozen closed-trade log return after removing top three positive contributions: recent +9.00%, five -5.81%, near10 -1.21%; after top five +0.62%, -12.87%, -13.80%. Tail removal is descriptive, not replay. FIX25 and ADV near10 after top3 -17.87%/-17.57%. Gains concentrated in recent era and right tail.

## Decisions
Historical robustness rating C by this audit's qualitative evidence, not a statistically calibrated probability or reversal of the existing B independent audit without external review. Keep exact current rules and separate shadow ledgers; do not promote to real capital. No choosing neighboring winners. If additional structural research is approved, next isolate selection discontinuity using pre-frozen neighborhood consensus on a new independent validation sample; do not use in-sample best parameter or sealed data. Maintain existing forward evidence requirements, missing-day accounting and risk pause. Local stability does not prove positive expectancy or generalize across strategies. Parent auction quote proxy, integer lots, adjusted-value proxy, lack of real auction depth and governance pause remain. No independent prospective data or full trial-history multiple-testing correction available. Fast MA perturbation holds the five-day return lookback constant intentionally; other factors tested one at a time plus two predeclared joint configurations, not full factorial or global robustness proof.
