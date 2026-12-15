# H520 FS long-window replay closure — 2026-12-15
Status: LONG_RUN_STRESS_FAIL / FS_R0_SHADOW_ONLY / NO_LIVE_PROMOTION.
Run 49507375431, job 152412920133, workflow commit e979ca863912d8e74f064c610b7b7cf2c20f6830, successful. Script extends pinned Astra reconstruction (6fd0c8dae93441051f364b179b7ecc2d7a21496e). Existing MA artifact verified by script. 18 accounts and six recent FS02 NAV parity checks passed (max absolute error < 2e-10 CNY). Downloaded artifact 16862262281, 871717 bytes; independently computed ZIP SHA256 2dba463213a9ac35b8c50822996f1761f16855f74af27ca394a90be3bdadf654 matching provider, ZIP CRC passed. Independently recomputed all 18 account final equity, max drawdown, closed count, win rate and summed sleeve NAV from output ledgers. Not a new independent raw-price engine. Earlier full parent engine identity/delist/blocked exit parity remains uncertified; earlier clean61 depth parity discrepancies 10 in five-year and 12 in near-ten-year universe diagnostics. No sealed dates accessed. Near-ten-year is ~9.73 years, not exact ten.
Initial CNY20000, independent equal 10k sleeves. Same B02/F60/SHALLOW, integer lots, no external flows or annual resets, fixed upper cap or independent compound or balanced compound. Existing historical development. Calendar-time CAGR (different from earlier 252-session convention).
| Period | Mode | Return 50bp | MDD 50bp | Return 20bp | MDD 20bp |
|---|---|---:|---:|---:|---:|
| 2025-01-02..2026-09-24 (421 sessions) | fixed |162.1057%|11.9078%|202.5547%|10.7065%|
| same | independent |238.1069%|27.8887%|408.0646%|25.9191%|
| same | balanced |278.4156%|26.5177%|523.1206%|25.5811%|
| 2021-09-24..2026-09-24 (1213 sessions) | fixed |-78.9012%|82.9599%|12.5970%|66.0452%|
| same | independent |-78.9012%|82.9599%|44.2973%|66.0452%|
| same | balanced |-93.7559%|93.8559%|-64.4641%|75.3908%|
| 2017-01-03..2026-09-24 (2364 sessions) | fixed |-95.0299%|95.6509%|8.0810%|70.6247%|
| same | independent |-95.0320%|95.6490%|58.0497%|65.3338%|
| same | balanced |-93.7547%|94.6153%|-64.5250%|78.8433%|
Balanced 50bp CAGR 116.3105% / -42.5797% / -24.8177%, final 75683.12 / 1248.81 / 1249.07 CNY, closed 159/395/757, win 55.3459%/38.2278%/40.8190%. Near-ten-year annual ending NAV 12356.06,8058.63,7894.48,6075.62,6903.67,6709.64,5221.96,3283.51,2245.17,1249.07. Five-year annual ending NAV 14640.56,8219.38,5389.07,3388.78,2244.92,1248.81. 2025+ recent clean restart different from continuous paths, no causal attribution based solely on end equity; FS03C supports capital-dependent affordability. Gross index close-to-close benchmarks: recent CSI1000 +30.5853%, CSI500 +37.4742%; five-year -1.6304%/+3.3017%; near-ten-year -11.6168%/+20.6194%. No cost on index comparator.
Decision: reject FS-R0 as long-run compounding account, do not switch to independent solely based on lower cost pressure results. Retain as frozen operational shadow reference, no real orders, no changes to B02 prospective freeze. If new strategy research pursued, first establish cost-aware isolated event-level economics across history and mechanism of regime instability without capital/selection feedback; no additional historical parameter scan. No new prospective observations or data admission in this run.
