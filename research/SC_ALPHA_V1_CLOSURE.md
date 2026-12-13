# SC-Alpha V1 — development research closure

Decision: CLOSE_MICROCAP_REPLICATION_BRANCH / RESEARCH_ONLY / ALPHA_NOT_VALIDATED
Development cutoff: 2026-09-24. No holdout access, no formal account backtest.
This is a research direction decision, not a claim that all microcap strategies are unprofitable.

## Evidence register

- SC01/SC01B: size premium observed in historical equal-weight regional cohorts; residual size advantage not robust under joint matched and stress tests. Extreme size ranks are not a validated concentrated selection signal. SC05A–D established material concentration and exit risks.
- SC06A run 49144957486: 13 unresolved D10 exits, 9 later eligible quotes by D60, 4 unresolved; quotes are not actual fills.
- SC06B run 49145419838: 2 known terminal-admission violations, both size rank 1, 201 of 203 vendor registry records still lack verified decision histories. No official terminal settlements verified.
- R01 run 49146462741: 114 months, 275973 eligible security-months; 20-day controlled reversal rank coefficient positive after six-region correction in 5–10%, 10–20%, 20–30% regions. A coefficient is not long-only performance.
- R01B run 49146778525: all six long-only net-limit excess means nonpositive; no positive corrected interval. Middle 60% gross quote mean exceeded both extremes in all regions. Joint match support too low for inference.
- R02 run 49147316744: turnover expansion among relative losers failed all six primary long-only tests.
- R03 run 49147605131: low absolute five-day price displacement per turnover underperformed its regional pool in every region, before and after stress. No corrected positive controlled coefficient. Not direct market depth.
- R04A run 49148206750: on complete future quote paths, fixed membership 10-session equal-weight reset added 0.05913341 percentage points in bottom 5% after illustrative 75.2bp one-way turnover friction; six-region corrected interval [0.02410171, 0.10809241] pp. Other regions not positive after correction. Daily and five-day frequencies secondary.
- R04B run 49149212441: conditional membership change at day 10 added 0.11131112 pp relative to fixed reset in bottom 5%; corrected interval [-0.02994058,0.25474642] pp. Other five regions negative. Not an index replication.
- R05 run 49149859337 / artifact 16690794992 / commit a88453a0937d3ce8a2bda1175b6c765214628d09: 684 month-region cohorts, 2801664 uniform random subset draws, exact gross identity replay, maximum R04A replay error 2.220446049250313e-16. Bottom 5% k2/k4 exact expected gross increments 0.03855615/0.05783422 pp. Proportional increments 0.02651883/0.04390844 pp; illustrative fee-floor increments -0.01171031/-0.04068566 pp. Primary k4 95% descriptive interval [-0.05903215,-0.01105924] pp. Sub-lot fraction 89.37199797%/95.63470138%. Positive incremental draw fraction under fee floor 26.8160636%/25.56323671%. All twelve region-k average fee-floor increments negative.

## Limits

R04A/B and R05 condition on future complete quote paths, not a feasible ex-ante universe. 3159 of 275320 R04A security-month paths excluded, with disproportionately adverse original stress outcomes. R05 uses fractional weight resets, no real orders or integer rounding. The fee floor max(proportional friction, 5 yuan times nonzero tickets) is a stylized sensitivity, not actual commissions, taxes or all-in cost. Lot diagnostic is hypothetical desired trade size, not simulated fill rejection. Random draws are not independent time observations. No account CAGR or drawdown inferred. All evidence is development-only, overlapping with previous studies. Terminal history, legal settlement, corporate action return source and execution certification remain open. Formal gate BLOCKED_NOT_CERTIFIED.

## Research decision

Stop tuning extreme size rank, simple reversal, loser × turnover expansion, low price response and mechanical microcap rebalance frequency for the small concentrated account objective. Retain size as a conditioning variable and persistent profitability only as an unvalidated candidate defense. Do not reinterpret negative results as a validated reverse strategy. Do not use incomplete registry or future complete path membership as a trade filter.

## Next research entry requirements

Seek a new independent economic mechanism, not a parameter variant of an exhausted hypothesis. Prioritize a long-only payoff that can survive 2–4 positions, low turnover and minimum-ticket/lot constraints. Require observable information at decision time, an explicit counterfactual, economic magnitude, and independent falsification. Separate signal evidence from tradable portfolio evidence. Specify data availability and provenance before implementation; freeze primary metric and hypothesis family before testing. Keep 2026-09-25 onward sealed. No new strategy execution is authorized by this closure note itself.
