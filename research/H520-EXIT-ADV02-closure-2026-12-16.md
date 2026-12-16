# H520 EXIT-ADV02 closure — 2026-12-16

Decision: RETAIN E00 STOP4+TIME5. T2/T3/T4 and G20/G60/M20/G20_LEAD not promoted. No parameter selection, no prospective activation, no online strategy changes.

Evidence: run 49789108015, job 153391770722, success. Artifact 16994407551, 4,792,128 bytes, GitHub-reported SHA256 2878877aed3db4c732dc535d7e2fe8c3273ad86942697dfd2d56822c03f6b. Script commit c78a4b907d9d275d1dfbc3f83ee4d87e806ee426; workflow commit b8d1fa82cb81743ba53aada0765c57ee1ec85e8c. 144 accounts, 126 same-entry paired comparisons, 432 tail tests, 126 opportunity comparisons, 18 CAP07 parity checks with zero maximum NAV error. Development only through 2026-09-24.

R25_ADV_GAP COMBINED75 cumulative net returns (%), seed 20,000:
| Policy | Recent | FiveY | Near10Y |
|---|---:|---:|---:|
| E00 |35.66798|17.69512|36.00803|
| T2 |14.17460|1.59482|-0.44584|
| T3 |19.72787|3.91060|4.96520|
| T4 |20.95814|7.35832|8.85960|
| G20 |34.98373|-3.43289|-17.75552|
| G60 |35.66798|-4.42902|-9.42126|
| M20 |31.25451|13.98294|8.62622|
| G20_LEAD |25.61941|8.94511|-6.58252|

Signal-gap summaries (completed intervals, full signal stream): recent n84 mean4.9643 median4; five n208 mean5.7981 median4; near10 n353 mean6.6544 median5. E00 attains highest or tied return in 16/18 groups and all 9 stress groups. G20 beats E00 in recent BASE50 FIX25 and R25_ADV; only R25_ADV also improves MDD (return 38.13115 vs 36.77795%, MDD 7.46888 vs 7.98572%). No positive 95% paired interval, 34 negative, unadjusted and overlapping. G60 recent GAP identical to E00. M20 sometimes reduces risk but does not provide robust uplift. Fixed 2–4 day alternatives trade more often, but net returns lower; shorter holding is not a sufficient remedy.

Rules: completed historical signal intervals through current signal close, no fill filtering, min10 intervals else 5, mean20/60 or median20, G20_LEAD minus one, round half up then clamp2..20. T+1 respected; existing COMBINED75 next-open scheduled delay, strict quotes, corporate-action adjusted-value proxy, no real auction depth or 10% prospective pause. E00 proven best among tested alternatives, not a global optimum. Periods, arms and scenarios not independent. Repeated development comparisons do not confer prospective proof. Preserve existing S25/ADV/ADV-GAP operational observation.
