# CONSENSUS-SIZE02 closure
2026-12-15 China date. DEVELOPMENT_ONLY / NO DYNAMIC SIZE PROMOTION / EXECUTION STRESS NEXT.
Run 49578787972 job 152664121884 success. Script commit 35afd39a552b2c5dc92dce02ec507a74fac6f0e1, workflow commit 48ec5c459e05999868f05c39c5a63f7889a65f9e. Artifact 16897354109 size 1440104 SHA256 55ca993502eefc75fd59017ac0677f8be7d8ea01a2ade06fbbdadb6284910d00 (reported by provider, not locally verified this turn). 54 accounts, 24 exact parent daily NAV parity checks zero error, no sealed data. Results read from actual job logs.
Frozen SIZE02 rules: all dynamic targets clipped [25%,100%], fallback 50%; ATR_RISK .02/max(.04,signal ATR14/close); HALF_KELLY half bounded empirical log-optimal fraction last60 prior matured independent 20k STOP4 reference trades min30; DRAWDOWN 1-3*account close DD; MARKET_VOL .01/CSI1000 trailing20 daily sample SD; CONSENSUS_MARGIN .25+.75*expanding historical percentile of min normalized top-vs-runner-up margins in both models, min20 prior valid margins, requires both runners-up. Same entry/STOP4/time exit/lots/fee floors; no intratrade changes.
|arm|50bp recent return/MDD %|50bp five return/MDD %|50bp near10 return/MDD %|20bp near10 return/MDD %|
|---|---|---|---|---|
|SIZE100|233.47/30.92|212.06/41.19|123.87/59.31|473.58/54.56|
|SIZE75|151.41/23.92|139.56/32.81|95.14/48.37|333.19/39.41|
|SIZE50|84.07/16.30|86.32/22.76|44.65/34.92|186.30/27.44|
|SIZE25|31.75/6.72|29.35/12.26|32.07/13.54|54.82/11.06|
|ATR_RISK|60.89/7.50|44.31/19.96|23.27/28.65|76.28/22.41|
|HALF_KELLY|60.76/14.47|84.09/16.27|32.65/33.35|182.88/21.06|
|DRAWDOWN|191.54/21.02|59.20/28.98|47.50/31.52|239.79/29.68|
|MARKET_VOL|134.71/15.35|101.27/37.01|44.52/51.56|231.84/45.66|
|CONSENSUS_MARGIN|82.10/17.57|80.71/22.76|38.82/38.46|181.25/27.44|
Near10 50bp dynamic Calmar .07592/.08842/.12941/.07486/.08923 respectively versus fixed25 .21441. HALF_KELLY five-year 50bp 12.98% CAGR/MDD16.27% vs fixed50 13.26%/22.76%; near10 20bp 11.29%/21.06% versus 50bp 2.95%/33.35%. No robust dominance across nested horizons and cost. Margin available for only22/41/55 agreement days, percentile ready2/21/35; actual fallback46/115/200 decisions respectively at 50bp, essentially fixed50 with sparse changes. Reference labels closed83/207/352 (both costs), two open per horizon, all attempts mechanically affordable at 20k. Historical paths differ due lot constraints and occupancy. ATR high relative volatility may encode signal strength; lower ATR risk sizing is not necessarily better stock selection; not established causally here.
Decision: stop sizing factor search. No 50bp long-horizon candidate achieves provisional CAGR>=10%, MDD<=25%. Fixed25 conservative research candidate, fixed50 intermediate, full return benchmark; no live recommendation. Next freeze executable stress comparing 25/50/100% budgets with unchanged signals/STOP4, scheduled next-open vs fifth close, conservative boundary and fee sensitivity. Do not select new parameters. Previous historical mask and adjusted-value caveats remain, no new prospective data or real orders.
