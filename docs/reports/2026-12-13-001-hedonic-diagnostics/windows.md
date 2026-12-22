# How the exposure window changes the hedonic estimate

## Findings

The rental association changes sign across backward-looking windows when time controls are absent. On the same transactions from 2022 onward, the coefficient is +0.00939 (0.00349) for the preceding 91 days and −0.02196 (0.00599) for the previous calendar year. Both move close to zero after adding district-by-year and calendar-quarter effects. In both markets every pointwise 95% interval in specification 7 includes zero. Imprecision is greatest for the longer windows and later samples.

The table gives specification 7 log-price coefficients with 1 km Conley standard errors in parentheses. Each column holds transaction IDs fixed. The previous-year measure is aligned to January through December, so its overlap with the preceding 365 days depends on the transaction date.

| Exposure | Sales from 2022 | Rentals from 2022 | Sales from 2023 | Rentals in 2023 |
|---|---:|---:|---:|---:|
| Since January 2021 | 0.00309 (0.00852) | −0.00225 (0.00670) | 0.00528 (0.00946) | −0.00417 (0.00834) |
| 91 days | 0.00456 (0.00373) | −0.00059 (0.00329) | 0.00493 (0.00445) | −0.00102 (0.00478) |
| 182 days | 0.00105 (0.00466) | −0.00199 (0.00448) | 0.00385 (0.00541) | −0.00238 (0.00602) |
| 365 days | 0.00354 (0.00619) | −0.00347 (0.00570) | 0.00645 (0.00719) | −0.00327 (0.00766) |
| 730 days | — | — | 0.00614 (0.00833) | −0.00341 (0.00869) |
| Previous calendar year | 0.00558 (0.00619) | 0.00101 (0.00578) | 0.00644 (0.00801) | −0.00191 (0.00870) |
| Transactions used | 113,541 | 31,375 | 70,158 | 15,074 |

The distinction between capped and complete windows matters. Before fixed-effect exclusions, 95,239 of 168,376 sales and 30,038 of 46,424 rental listings in the capped 730-day sample have less than 730 days of history. Without time controls, the rental coefficient changes from −0.03250 (0.00561) in the capped sample to −0.00522 (0.00869) in the full-window sample. This comparison also changes calendar coverage. Among the same 2023 rental listings, the since-January-2021 coefficient is already −0.00466 (0.00834) without time controls.

## Diagnostics using later spills

For the same 159,937 sales and 43,848 rentals in specification 7, full-study exposure yields 0.00293 (0.00758) for sales and −0.00423 (0.00613) for rentals. Excluding the transaction year yields 0.00215 (0.00715) and −0.00302 (0.00590), respectively. The corresponding prior measures give 0.00211 (0.00490) and −0.00340 (0.00380). Later activity can help proxy persistent site conditions, but households could not have observed future events at the time. These estimates are exploratory. Each interval describes one estimate without correction for multiple comparisons, and differences across models have no formal test here.

## Reading the comparisons

Every specification uses log sale price or log weekly asking rent, property characteristics, LSOA fixed effects and Conley standard errors with a 1 km cutoff. One unit of exposure is one additional spill per week across the sites within 250 m. The [aggregate results](results/windows.json) retain all seven time specifications in the order defined in [common.R](common.R).

All comparisons start with properties that have at least one nearby site, valid controls and at least 30 complete days from 1 January 2021 to the transaction. This preserves the prior-to-transaction eligibility rule even for the full-period diagnostics. Sales run through 2024 and rentals through 2023. A sale uses the transfer date and a rental uses the estimated rental date. The transaction day is excluded from all backward-looking windows.

| Result key | Sample and exposure |
|---|---|
| `prior`, `prior_2022`, `prior_2023` | Measure exposure from January 2021. Keep all eligible transactions or restrict transactions to 2022 onward or 2023 onward. |
| `m03`, `m06`, `m12`, `m24` | Cap the lookback at 91, 182, 365 or 730 days. An earlier transaction uses all available history from January 2021. |
| `m03_full` through `m24_full` | Keep only transactions with the full number of days. A 730-day window first becomes available on 1 January 2023. |
| `m03_truncated` through `m24_truncated` | Keep only the earlier transactions. Their exposure equals the prior measure by construction. |
| `prev` | Use the previous calendar year. Transactions in 2021 have no eligible previous year. |
| `study`, `leave` | Use the full study period or exclude the transaction's calendar year. Either measure can include future spills. |
| `base_<key>`, `pair_<key>` | Estimate the prior and named alternative on the same eligible transaction IDs, taking the intersection separately for each alternative. |
| `common22_<key>` | Intersect the prior, 91-, 182- and 365-day, and previous-year samples for transactions from 2022 onward. |
| `common23_<key>` | Also require the full 730-day window. Keep transactions from 2023 onward. |
| `future_<key>` | Intersect the prior, full study and leave-year-out samples. This comparison checks the role of persistent site characteristics and later spill patterns. |

An unprefixed measure uses all transactions for which that measure is observed. A shorter window can recover transactions affected by evidence gaps in earlier years. The fields `n_input`, `n_short`, `n_full`, `mean_days` and the year fields describe the sample before singleton removal. The field `n` counts observations used in that regression. Each paired or common comparison uses the same IDs and checks the final counts within each specification. The field `sd_x` measures dispersion in weekly exposure after partialling out the model's other regressors and fixed effects.

For 2023-only rental estimates, a year effect adds no time variation. District-by-year effects reduce to district effects absorbed by LSOA. The linear trend is absorbed when calendar quarters are included. Consequently specifications 1, 4 and 6 have the same slope, as do 3, 5 and 7. Small differences in reported standard errors can remain with redundant fixed effects. The `single_year` flag identifies all such samples.

## Construction and checks

The [script](windows.R) reconstructs the distinct site and date intervals required by both markets from the prior transaction–site files. It clips matched events to each interval and uses the project's 12/24 counting rule separately at each site. For leave-year-out exposure, intervals before and after the omitted year are counted separately. The sum is divided by the combined number of included days and multiplied by seven. The denominator accounts for leap years.

Evidence is evaluated for the years touched by each interval. A missing return, missing reported metrics or an unmatched positive return at any contributing site makes exposure unknown. A verified site with no event in the interval contributes zero. The excluded year does not enter the leave-year-out evidence check. The annual evidence check can use information recorded after the transaction, even for a count that excludes later events.

Run [prepare.R](prepare.R) and then `Rscript docs/reports/2026-12-13-001-hedonic-diagnostics/windows.R` from the repository root. The optional `test`, `build` and `fit` arguments run the fixtures, create ignored exposure caches, or fit from those caches, respectively. Rebuild the caches after input changes. Tests cover year boundaries, missing evidence and verified zeroes. Site counts, weekly exposure and missingness matched the published prior, 365-day and study-period datasets across all 229,252 sales and 83,726 rental records in the 250 m site files before property and control restrictions.
