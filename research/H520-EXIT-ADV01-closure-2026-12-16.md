# H520 EXIT-ADV01 closure — 2026-12-16

Decision: RETAIN E00 STOP4+TIME5; E01–E09 NOT PROMOTED. No live changes, no formal prospective activation, no sealed sample access.

Evidence: workflow run 49788333061, job 153389130984, success. Artifact 16995790322 (5,787,164 bytes), SHA-256 55e87fcf5ed61cedae4084880801f031e084b8dea90ef3ed368e166ae87d4e0d independently verified after download, ZIP CRC clean, 527 entries. Script commit 560b167a91df6abe9f455db952b9679c42e6e88c; workflow commit 5da3c2dd893832a1454365480748602633b86159. 180 accounts, 162 same-baseline-entry paired comparisons, 540 closed-path tail tests, 162 opportunity comparisons, 18 CAP07 parent NAV parity checks, maximum error 0. Historical development data through 2026-09-24 only.

## Results

R25_ADV_GAP COMBINED75, seed 20,000, cumulative net returns (%):
| Exit | Recent | FiveY | Near10Y |
|---|---:|---:|---:|
| E00 | 35.66798 | 17.69512 | 36.00803 |
| E01 | 14.69384 | -6.32331 | -21.39165 |
| E02 | 19.85918 | -14.40651 | -23.81241 |
| E03 | 27.96935 | -1.27529 | -14.37577 |
| E04 | 17.49947 | -9.79450 | -25.14124 |
| E05 | 20.93981 | -14.12050 | -16.98166 |
| E06 | 5.09360 | -17.51697 | -23.40471 |
| E07 | 18.44109 | -1.78657 | -10.80699 |
| E08 | 30.16887 | -1.28140 | -11.72871 |
| E09 | 14.27876 | -23.40358 | -32.78898 |

E00 ranks first return in 17/18 mode×scenario×period groups and minimum MDD in 18/18. Only exception: recent FIX25 COMBINED75 E08 20.23926% vs E00 20.14857% (higher MDD). No challenger simultaneously exceeds E00 return and matches or improves MDD. Across 162 exploratory unadjusted paired bootstrap intervals, 0 strictly positive and 33 strictly negative. Overlap across periods, modes, and scenarios means these are not independent tests.

Near10Y R25_ADV_GAP COMBINED75:
E00 MDD 20.62354%, closed 177, mean holding 5.4915, blocked by occupancy 131, mean net peak giveback 3.33594 pp.
E08 MDD 36.06234%, closed 149, mean holding 6.40268, blocked by occupancy 128, giveback 5.33189 pp; 33 baseline-only fills, 5 alternate-only fills. Same-entry mean net delta -0.70022 pp, 95% unadjusted block interval [-1.45629,-0.02998] pp.
E09 MDD 43.70498%, closed 118, mean holding 9.27966, blocked by occupancy 166, giveback 7.39041 pp; 66 baseline-only fills, 7 alternate-only fills. Paired delta -1.53579 pp, interval [-2.70055,-0.36354] pp.
Remove largest 3 positive closed log contributions (frozen paths, not rerun): E00 -1.2087%, E08 -28.9712%, E09 -48.6328%. Right-tail dependence persists for E00; not an A-grade proof.

## Interpretation and boundary
Data reject tested longer-horizon exit extensions, including ADV-dependent 5/10/20 day caps. ADV sizing evidence does not establish positive holding-duration interaction. Same-entry comparisons reduce account path confounding, while occupancy and integer lots remain real account constraints. E00 is best among tested alternatives, not proof that exactly five sessions globally optimal. E00 keeps inherited BASE50 close/time exit and COMBINED75 delay semantics, exact STOP4 boundary, adjusted-value proxy; no actual auction queue evidence, no prospective pause governor. Dynamic exits start day 5; extension decisions on day 4. No new parameter search or automatic deployment. Preserve V2.4 and S25/ADV/ADV-GAP observation.
