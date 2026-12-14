# H520 BURST — mechanism research closure (M01–M09)

Date: 2026-12-14
Status: MECHANISM_DIAGNOSTICS_COMPLETE / ALPHA_NOT_VALIDATED / STOP_BRANCH_UNCHANGED
Development cutoff: 2026-09-24. No independent holdout inspected. No new account simulation or trading authorization. This closure records log-verified numerical outputs, not an independent reproduction of every artifact.

## Finding

Historical extreme-event intensity and price-path variables provide information about subsequent closing-limit incidence within the studied repair population. The tested directional extensions do not demonstrate reliable incremental direction prediction. First closing-limit events coincide with stronger movement among predetermined correlated peers than among random peers and at-risk controls; a preceding-day increment is not established in state7. The causal trigger remains unidentified. Do not infer true order flow, trader identity, sector membership, or causality from prices alone.

## Verified results

| Stage | Run | Finding |
|---|---:|---|
| M01 | 49213644059 | State7 1,154 days; four-group log-loss improvement 0.0193651; price path 40.00% of top-four hit-rate Shapley increment, 28.82% of log-loss increment. Attribution among correlated feature groups, not causal. |
| M02 | 49214383120 | State7 same-date recent-board vs fresh20 B5 11.5374% vs 4.5025%, 1,149 dates. Conditional fresh price-path increment +1.4870pp, 95% CI [1.1824,1.7921]pp; residual imbalance. |
| M03 | 49216000545 | Strict board vs near-board matching fails: 38 matched pairs / 15,607 treated, 18 dates, max abs pooled rank SMD .18466. No relaxation. Old board associations remain: days21–60 +3.3797pp, days61–120 +2.6366pp among recent-board-free observations; descriptive. |
| M04 | 49217520221 | State7 681 days, 87,423 tested events; extreme-count log-loss increment .000861598, 95% CI [.000499929,.001337388]; adding exact board counts beyond shocks -.0000118202, CI [-.000094789,.000069333]. |
| M05 | 49218036222 | State7 ANY intensity increment .001028223, CI [.000446545,.001878164]; signed-history direction increment -.000993532, CI [-.003762042,.001911797]. Upper intensity positive, lower alone inconclusive. Do not claim symmetric positive prediction of both tails. |
| M06 | 49219157580 | 100% feature and label coverage on inherited complete cohort, additive path error 3.19e-16. Overnight composition direction increment -.001275571, CI [-.003963454,.000936749]. |
| M07 | 49221068957 | Broad market return/breadth direction increment -.003333394, CI [-.028778596,.018177637]; exact frozen keys/features/labels and probability reconstruction, max refit daily log-loss difference 3.63e-9. No positive endpoints. |
| M08 | 49221894334 | Predetermined peer correlation .527875 vs random .002881 in formation history; 230,302/230,317 events complete. Direction improvement BASE–PEER -.000641167, 97.5% CI [-.004297009,.002653161]; RANDOM–PEER -.000021917, CI [-.003582351,.003561220]. Both primary gates fail. |
| M09 | 49222722888 | 151,238 labels/shocks replayed; state7 4,286/4,315 first-event cases supported, 713 event dates. Signed correlated-minus-random, case-minus-at-risk log-return contrast previous day +.000244267, 97.5% CI [-.000418488,.000852261]; event day +.007069672, CI [.006003613,.008112443]. Prior-day primary fails, contemporaneous primary passes. |

M09 artifact ID 16721458149, name h520-burst-m09, 64,275,988 bytes. M09 workflow commit 79e1dfbbf3a27bf035c00b4b442899ece8d7e2e3. Event-day peer and random raw components relative to broad market: +.006870602 and -.000199070 respectively (signed case-control contrast). Upper-first only: 3,587 cases, 696 dates, same-day +.007227656, prior-day +.000339616. Lower-first: 699 supported cases, 151 dates, fails minimum support; do not infer confirmed lower-only effect. State3 pooled and upper prior-day descriptive positive associations are secondary, not the frozen state7 primary. M09 compares at-risk controls with no event on that day, not controls required to have no future event; risk quintiles from frozen out-of-fold probability. Outcome-day variables are realized, not signal-date features. Peer membership is formed from preceding 60 sessions before signal month and held fixed during five-day horizon, including month boundary. Observed co-movement can arise from common shocks, reverse causation, correlated style or spillover; no intraday ordering or causal identification. One random peer draw only. Estimates are log-return differences, not arithmetic return or account P&L.

## Related trend pullback research (TPR)

TPR01 run 49216379811: 177,125 cooldown events; 20d net contrasts trend -.4272pp, pullback -.1880pp (support fails), shrink +.5635pp (point estimate only), asymmetry -.3863pp (support fails). No economic pass. TPR02 run 49217228614: 994 dates, baseline exactly replayed; relative shrink increment +.563525pp, positive gross contribution +.354505pp, negative gross contribution +.208144pp, fee contribution +.000876pp; descriptive intervals cross zero. Earlier 40-session reference descriptive. TPR03 run 49218120758: below-normal turnover relative +.817142pp, treated net -.001792%, coverage 45.03% below 70%, absolute/relative economic gate fails. No further threshold mining. These are researcher-defined video proxies, not complete replication of the speaker; strong/weak operators, weekly/monthly and T-trader clearing unobserved.

## Binding research decisions

- Do not reopen BURST economic strategy or convert hit probabilities, realized event-day peer returns, or descriptive conditional means into trading advice.
- Preserve the 2026-09-24 development cutoff and independent holdout. Reuse of development folds across many adaptive questions means their intervals are within-experiment, not global confirmatory error control.
- No additional same-data feature/threshold search as part of this branch. Directional extension failures are specific to tested variables, models and cohort, not evidence of universal price-based impossibility.
- If a distinct research branch is proposed, obtain point-in-time external information (timestamped announcements/catalysts, historical peer industry membership, or actual timestamped order flow) with coverage and publication-time checks first. Require a preregistered mechanism, negative control and independently validated economics. Do not treat coincident movement as a tradable leading signal.
- Existing CA-01 remains separate. No new data source collection or execution started by this closure.

Related economic closure: research/H520_BURST_V1_CLOSURE.md at commit 131b837245984b7cd8071a2bef910cf1f9890ec6.
