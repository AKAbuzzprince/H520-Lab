# H520 LIFE / REV closure — 2026-12-15 (China date)

Status: STOP_LIFE_STATE_RULE / STOP_REV01 / F60_DEVELOPMENT_ONLY / ALPHA_NOT_VALIDATED.
This closure neither changes the existing B02 prospective protocol nor admits data or authorizes orders.

## Verified run evidence
- LIFE04 run 49353927033, commit f0e52427a04ab26816a5c2dce392ae748821de83: same CORE12 candidate protocol, 1065 five-year / 771 three-year F60 events. Raw early-minus-late below-MA20 advantage +1.592831pp / +1.749957pp; adjusted intervals [+0.579663,+2.550914]pp / [+0.315858,+3.080076]pp. Windows nested and reused development.
- LIFE05 run 49354446403, commit 6a901e78b79f630b001afc8975e3901023038f4c: 14515 prefix checks, 42887/42887 common outcomes, zero difference after replacing completed-bar open eligibility with open-known proxy. Common four-cell signal dates: 104 / 70, contrast -0.137431pp / -0.106929pp. Historical source availability, actual fills and selection through outcome availability remain unverified.
- LIFE06 run 49357058618, commit f27dff879f63f5e04501775a9ee837c594f12f61: decision-session fixed effects -0.000459pp / +0.191154pp (five-year / three-year); adjusted intervals [-1.538576,+1.528327]pp / [-1.430531,+1.750027]pp. Signal-session effects -0.054755pp / +0.025611pp; intervals include zero. Within-surviving-event diagnostic -1.230300pp / -1.410327pp, no inference and not identical estimand. No evidence to promote MA20/age state exit.
- REV01 run 49473530709, commit d1baefecf994ced4c57a97a37abead436265f217: 1293 calendar sessions including warmup, 1268 trailing-20 predictor sessions, median eligible universe 3048. 598 complete mixed F60/rejected B02 dates in five years, 387 in three years. Per +0.1 reversal proxy: F60-minus-rejected effect -0.313893pp / +0.391206pp, adjusted intervals [-3.723836,+2.679623]pp / [-3.922272,+3.671166]pp. F60 absolute slopes -1.299764pp / -1.183199pp, secondary without inferential intervals. Same-day date-equal five-session F60 net -0.092543pp / +0.300979pp, rejected -0.585571pp / -0.339510pp; conditional on complete mixed dates, not account returns. Primary failed; do not scan alternative reversal windows, invert the coefficient or fit a gate.

## Decisions
1. Stop the tested LIFE state exit and REV01 predictor branches. Failure to establish conditional information is not proof that every path or market state is irrelevant. Daily price reversal does not identify quantitative traders.
2. Keep F60 original BASE5 and STOP8 as a development reference, not validated alpha or trade authorization. Existing recent account results cannot be relabeled independent, even if robust to many perturbations.
3. No parameter search, no alternative exit/rotation lookback search, no sealed dates from 2026-09-25 onward in development.
4. Existing research/H520-prospective-freeze-2026-12-09.md remains binding: primary B02, separate F60 shadow cohort only if separately admitted, first 60 new-data-only exchange sessions solely for warmup, existing cutoff 2027-06-30, no retroactive scoring or historical backfill. Do not substitute F60 for B02 based on development winner.
5. Next gate is independent evidence readiness: reconcile permitted raw daily capture receipts against exchange sessions, prove identity/factor continuity, durable private archive, full-roster same-date ranking and engine parity, decision timestamps and immutable signal/blocked-order ledger before future outcomes. Current local capture archive not inspected; no claim of actual warmup admission, live trading, or validation. Existing cutoff and thresholds remain; insufficient support means inconclusive.
6. Any fresh hypothesis must be mechanism-distinct, require a defensible new observation or prespecified independent test, and explicitly disclose research-family multiplicity before further historical experimentation.

Evidence consists of verified job logs, not independent reprocessing of every artifact. No additional simulation in this closure.
