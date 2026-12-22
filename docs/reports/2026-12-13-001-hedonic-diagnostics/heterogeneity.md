# Do the spill gradients differ across groups?

**No difference is statistically clear with district-by-year and calendar-quarter effects.** The point estimates for coastal areas and upstream overflows are more negative in both markets across all seven time specifications. The intervals still allow material differences in either direction. For example, among sales the upstream-minus-downstream estimate ranges from −0.87 to −0.71 across specifications, yet the 95% interval in specification 7 extends from −3.50 to +2.08.

## Specification 7

The table gives **100 times the difference in log-price slopes**, with pointwise 95% intervals in brackets. Read the first six rows per extra recorded spill per week within 250 m and the last row per extra spill **hour** per week. Positive values mean a more positive slope in the first group named. Each row has its own estimation sample.

| First group minus comparison group | Sales N | Sales difference [95% CI] | Rentals N | Rentals difference [95% CI] |
|---|---:|---:|---:|---:|
| Near inland river minus farther away | 165,704 | +1.57 [−0.12, +3.25] | 45,361 | +0.63 [−0.60, +1.86] |
| Coastal minus inland | 165,704 | −1.95 [−4.48, +0.58] | 45,361 | −0.43 [−2.68, +1.82] |
| Upstream minus downstream overflow | 41,203 | −0.71 [−3.50, +2.08] | 9,308 | −0.31 [−2.81, +2.20] |
| Recent district coverage minus none | 165,591 | −0.62 [−2.10, +0.86] | 45,361 | +0.75 [−0.49, +1.98] |
| Flats minus houses | 154,697 | −0.44 [−2.47, +1.60] | 45,361 | +0.24 [−0.85, +1.33] |
| Persistent minus occasional | 98,836 | +2.69 [−4.02, +9.40] | 26,960 | +4.37 [−1.89, +10.63] |
| Dry minus wet hours | 120,631 | +0.36 [−0.24, +0.96] | 43,123 | −0.25 [−0.77, +0.27] |

Across 98 exploratory comparisons, four have unadjusted two-sided p-values below 0.05. Three occur without time controls (dry versus wet in both markets and local coverage for rentals). The fourth is rental persistence with a linear trend. None survives a Holm correction across all 98 comparisons. The smallest adjusted p-value is 0.129. These estimates give little evidence for choosing subgroups and leave considerable uncertainty, especially for persistence.

## Definitions and sample restrictions

Each comparison uses one pooled regression per market and time specification. The model includes a slope for spill exposure and its interaction with a group indicator. The indicator enters separately where property-type controls do not already capture it. All regressions retain property characteristics and LSOA fixed effects. The [seven time controls](common.R) progress from no time controls to district-by-year and calendar-quarter effects. Exposure starts on 1 January 2021 and ends immediately before the transaction day. Standard errors use the full 1 km Conley covariance matrix, including the covariance between slopes when deriving the first group's standard error. Intervals use ±1.96 standard errors.

- **River (`river`)** compares properties within 100 m of the nearest mapped inland river to all farther properties. This distance need not identify the receiving watercourse.
- **Coast (`coast`)** compares transactions with any linked overflow within 2 km of the coast to those with all linked sites farther inland. The distance comes from the 250 m property characteristics file and measures the overflow's location.
- **Flow direction (`direction`)** requires exactly one overflow within 250 m, an inland river path of positive length up to 250 m and both endpoints within 250 m of the river. Each market must have transactions on both sides of that site before fixed-effect exclusions. The upstream group has the overflow upstream and the property downstream. The regression adds straight-line and along-river distances. This restriction selects a subset with comparable paths. The model still pools sites within LSOAs, so local differences between banks or sides could matter.
- **Local attention (`news`)** compares at least one sewage-pollution article assigned to the property's district in the preceding 12 full months with zero. The [existing lookup](../../../scripts/R/09_analysis/05_news/did_attention_repeat_local_coverage.R) maps English 2011 LSOAs to their modal 2025 district by postcode count. Coverage can respond to spills and may be correlated across distances beyond 1 km. District tagging measures mentions, leaving individual awareness unobserved.
- **Property type (`flat`)** compares flats with detached, semi-detached and terraced houses, including bungalows for rentals. Sales coded Other are excluded.
- **Persistence (`persistent`)** uses transactions from 2022 onward. At least one nearby site must have positive spill duration in each of the four 2021 quarters for the persistent group. Occasional properties have activity in one to three quarters. The active site can differ by quarter. All four quarters must be observed at each site. This baseline predates transactions but overlaps the cumulative exposure measure, so the interaction can also reflect differences in exposure levels, site density or nonlinearities.
- **Dry and wet hours (`dry`)** jointly estimates the two duration slopes for transactions through 2023. A dry day has a maximum rainfall reading below 0.25 mm across the nine-cell neighbourhood on the spill day and preceding day, using the strict series. Wet hours comprise the remaining classified hours. An event spanning multiple days may contribute to both categories. The model includes total hours and dry hours, so the latter coefficient tests the difference directly. This split describes weather during discharges and cannot establish why a discharge occurred.

## Rainfall checks

The existing daily count denotes a day with a spill, which differs from the 12/24 event count. The historical [daily splitter](../../../scripts/R/utils/spill_aggregation_utils.R) also ends each day one second before midnight. To retain events spanning midnight, [heterogeneity.R](heterogeneity.R) splits the matched intervals at consecutive UTC midnights and joins the daily rainfall series by site and day. It checks all hours against each published property–site exposure before aggregation. All eligible pairs agree within 0.00001 hours.

A missing site record or unknown strict rainfall on a positive spill day excludes the entire transaction. This flags 10,598 of 172,334 sales pairs and 2,743 of 65,903 rental pairs through 2023. Before fixed-effect exclusions, 121,181 sales and 44,141 rentals remain. Rainfall gaps may select areas with better grid coverage.

## Reproduction

From the repository root, run `Rscript docs/reports/2026-12-13-001-hedonic-diagnostics/heterogeneity.R` after [preparing the transaction files](prepare.R) and [building the two river lookups](../2026-12-09-001-public-attention-updown-river/build_spatial_caches.R). The [aggregate results](results/heterogeneity.json) contain raw log slopes. Fields `b` and `se` describe the difference, `b1` and `se1` the first group, and `b0` and `se0` the comparison group. Counts `n1` and `n0` refer to estimation rows. For the dry split these count transactions with positive dry and wet hours respectively, so they can overlap. The field `eligible` counts rows before fixed-effect exclusions.
