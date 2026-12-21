# FDT-V2 Research Data Infrastructure

**Research only.** No raw market data is stored in this repository or published through artifacts. Production S25 is untouched. The immutable source registry is `sources.json`; the supported 1-minute adapter is `minute_source.py`. Source changes require an explicit new version and independent daily cross-check. File paths and cryptographic digests are emitted for audit.

- Minute prices: validated on 384 stocks in FDT-12A, 2022–2025; coverage is empirical within this cohort, not universal. Underlying vendor and exact start/end bar semantics have not been resolved. Do not infer trade sign, book depth or trader intention from OHLCV.
- PIT daily reference: pinned checksum and artifact run. If absent or changed, stop; do not substitute an unverified reference. Calendar and corporate action data are read only up to 2026-09-24.
- L2: registered as conditional research inputs, not full order book reconstruction or validated live feed.
- Each new cohort/year must independently pass >=95% strict full-day quality before returns are computed. Use presignal-window completeness, not full-day totals, as feature availability.
- On-demand retrieval only: no persistent cloud copy or scheduled bulk ingest, no additional fees/resources explicitly created.

FDT-12B uses the frozen 12A hash order (ranks 4–7 per prior-sector/liquidity stratum) with zero overlap against all 384 prior names, and 2022 through 2026-07-31 observations. Fixed 2021 cohort excludes later listings; dates 2022–2025 are not new dates. Use the prior trading-day reference, 14:44 signal, 14:46–14:49 VWAP proxy, exact following market session. Sector and market decomposition is observed price co-movement, not identified order flow. No optimization, no production deployment.

**12B initial QA:** 384 additional independent files acquired; 2022–25 each >99% strict daily QA. 2026 Jan–Jul 55.36% strict due primarily to volume discrepancies, quarantined. Historical validation proceeds only on passing 2022–25; 2026 volume diagnostic is quality-only; no price outcomes tested on failed year.


**12C independent measurement update (registry v2):** 360 completely new stocks, 46,732 reference days in Jan–Jul 2026, 46,564 conditional (99.64%). Jan–Mar retains strict QA; Apr–Jul explicit daily source total multiple of 100, integer reference, positive quantities and absolute discrepancy <=50 shares, or exact. Other QA unchanged. Strict results remain recorded (25,928/46,732). quality_price_research_2026 returns distinct quality flags; callers must opt in and revalidate each month, never use it as a live feature or silently substitute for exact-share QA. Conditional qualification for price response only; validate price-only entry sensitivity, not exact-share volume factors. 2020–21 newly sampled history fails OHLC reconciliation (79.16%, 92.51%) and remains quarantined, no outcome calculation. Underlying upstream vendor method not proved.
