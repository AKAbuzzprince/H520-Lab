# H520-FS01｜独立资金组合阶段裁决与Astra审计委托
Date: 2026-12-15
Status: DEVELOPMENT_GATE_PASS / INDEPENDENT_REVIEW_REQUIRED / ALPHA_NOT_VALIDATED.
Workflow 49489589684, job 152352680652, source commit 2906823cc8db82f3921cceacddf942c90f7379d1, artifact 16853964485, ZIP SHA256 9914a0336c777bb8fc008462b386c8fc954bdc595865e945f69bc4a837a04e73. Job completed success, 24 actual account replays, 48 account views, 12 BASE04 ledger/return parity checks. Artifact downloaded and SHA256 verified; independent aggregate recomputation of 421 daily NAV rows, sleeve sum (max error 1.46e-11 CNY), return correlation, and same-day event overlap agrees. Not independently rebuilt from underlying raw market data.

## Locked comparison
Original B02 cooled pool, frozen F60 ATR and full B02 absolute SHALLOW. 20k solo accounts; fixed 10k nominal cap per independent sleeve for 50:50 initial capital, no transfers/rebalance, both may hold same code, separate min5 commissions, integer lots, STOP8 and fifth close, original next-open proxy. Same 2025-01-02..2026-09-24 repeatedly explored development. No ratio search. 20/50bp per-side floors.

| Arm | Return 50bp | MDD | Calmar | Return 20bp | MDD | Calmar |
|---|---:|---:|---:|---:|---:|---:|
| F20 |152.3268%|14.9748%|4.9431|191.7437%|12.4503%|7.2141|
| S20 |168.5802%|16.7962%|4.8015|212.7109%|15.7395%|6.2181|
| MIX10 |162.1057%|11.9078%|6.5527|202.5547%|10.7065%|8.7795|
| F10+CASH10 |72.3004%|9.8821%|3.8954|90.6747%|8.5684%|5.5034|
| S10+CASH10 |89.8052%|9.5432%|4.8991|111.8800%|8.7811%|6.4620|
| IDEAL_BLEND (scaled 20k paths, not tradable lots) |160.4535%|12.7033%|6.0894|202.2273%|11.4641%|8.1884|

Full primary F10/S10 correlation .239438 all days, .261535 both prior close held (239 days); full capital .255234 / .284941 (250 days). Half capital 105 joint negative days / 271 either negative days; 3 joint bottom-decile-of-negative-return days, marginal counts 18/20; 18 same code close holdings out of 240 both held close days; 5 same code same entry keys. Peak-to-trough combo MDD additive contributions F -3.72975pp, S -8.17806pp. 157 closed trades and 2 terminal holdings. Separate fees CNY12952.37; F10 trades 74 closed vs F20 76; sizing changes candidate/lot feasibility. Not equal-risk or constant-weight rebalancing.

Signal panel: 398 B02 dates, 311 F-admitted, 85 same top; 299 jointly complete fixed endpoint quotes, 216 disagree complete. Disagree F/S mean .230964%/.994666%; corr .102168; gain>=10% 11.1111%/9.7222%; loss<=-8% 15.2778%/7.8704%; both loss<=-8% 3.2407%; mean difference +.763702pp nominal block interval [-.508698,+2.238185]pp. Complete-endpoint selection and no STOP8 in this panel; no causal or confirmatory inference. 87 F-empty S complete mean +.374884% (not additive account return). F/S shared long-only B02 exposure, not independent alpha or hedge.

2025 reset F/S/MIX returns 67.7926/148.8247/115.6251%, MDD 13.1769/16.7962/11.9078%; 2026 reset 84.5342/34.7871/55.0708%, MDD 22.6046/25.6760/17.2490%. 2026 MIX Calmar 4.9914 lower than F 6.1078. Separate annual resets not additive. Both costs full-period positive, lower MDD and higher Calmar than both full-capital singles; 5/5 frozen advancement gates pass. This is evidence to advance to independent review, not promotion/live trading.

## Independent Astra review assignment
Read pinned workflow, underlying source, verified artifact and logs. Independently reconstruct arithmetic, NAV, holdings, cash/lot/fees, no future-known ranking or trading status in entry, date boundaries and cooldown, adjusted return and blocked liquidation. Challenge whether diversification is simply timing/market exposure, common B02 beta, volatility and size differences, or distinct stock-specific residuals. Check paired same-day overlap, outcome attrition, conditional both-exposed correlation, sector and market residual risk with PIT verified data, tail dependence and common stress periods; compare realistic 10k sleeves vs scaled 20k paths and cash controls. Distinguish descriptive risk complementarity from independent directional alpha. Propose a fixed out-of-sample protocol with sufficient matured signal dates/trades, no selecting favorable subperiods, fixed 50:50, both original sleeves and cash controls, no new factors/thresholds/ratio search. If admissible evidence insufficient, return explicit limits and next concrete readiness gate, not a promise of future returns.

## Governance
Keep F60 and SHALLOW frozen, preserve FS01 fixed 50:50 candidate for independent review. No historical optimization or new prospective activation. Do not access sealed/restricted dates 2026-09-25 onward in this review or alter original B02 prospective protocol. No live orders. Independent archive/data/execution gate remains unresolved; separate explicit approval for prospective scope changes. Prior BASE07 fallback and COMBO01 stop decisions unchanged.
