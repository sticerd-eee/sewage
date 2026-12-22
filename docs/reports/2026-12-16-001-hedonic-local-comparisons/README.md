# How local should the hedonic comparison be?

**Use LSOA fixed effects for sales and MSOA fixed effects for rentals, and show the other geography alongside each main result.** This is the choice the [geography report](../2026-12-16-002-hedonic-geography/README.md) reaches at all three radii. The case for LSOAs is stronger for sales. For rentals, LSOAs often contain few observed homes, so the MSOA estimate leads and the LSOA estimate is shown next to it. Neither choice eliminates local confounding.

This check uses the same historical weekly spill count, property characteristics, district × year FEs and calendar-quarter FEs as the [interactive report](https://sticerd-eee.github.io/sewage/reports/hedonics.html). Sales cover 2021–2024 and rental listings 2021–2023. Coefficients and standard errors below are multiplied by 100. They describe approximate percentage differences per additional spill per week.

## Does a handful of properties determine the estimate?

| Within 250 m | Sales, MSOA | Sales, LSOA | Rentals, MSOA | Rentals, LSOA |
|---|---:|---:|---:|---:|
| Transactions | 166,068 | 165,704 | 46,045 | 45,361 |
| Distinct properties | 156,860 | 156,496 | 36,438 | 35,755 |
| Areas | 3,200 | 6,769 | 2,269 | 3,762 |
| Median properties per area | 31 | 15 | 7 | 5 |
| Share of areas with fewer than 10 properties | 19.6% | 36.2% | 58.4% | 74.5% |
| Share of identifying variation in those areas | 0.9% | 3.7% | 7.2% | 16.3% |
| Share from the highest-weight property | 0.24% | 0.29% | 0.67% | 0.85% |
| Share from the top 10 properties | 1.5% | 1.7% | 3.8% | 5.4% |
| Share from the top 1% of properties | 33.2% | 38.1% | 31.1% | 38.1% |
| Minimum properties accounting for 80% | 18,659 | 13,176 | 3,917 | 2,801 |
| Minimum areas accounting for 80% | 372 | 573 | 137 | 206 |

A property's weight is its share of the sum of squared residuals from regressing historical spill frequency on all controls and FEs. This measures its contribution to identifying variation. Its influence on the estimated slope also depends on its price residual. We pool repeat observations using the project's repeat IDs and count unmapped transactions as separate properties. The same ranking is recomputed for each specification.

Moving to LSOAs removes 37.7% of the residual variation in sales and 38.3% in rentals, including the small change in the sample. Neither market has a single dominant property. The top 1% nevertheless contribute about 38% in both markets. The distribution across areas is a separate issue. The ten highest-weight LSOAs account for 11.9% in sales and 23.5% in rentals.

## What happens when we re-estimate?

| Sample or specification | Sales, MSOA | Sales, LSOA | Rentals, MSOA | Rentals, LSOA |
|---|---:|---:|---:|---:|
| Baseline | −0.176 | +0.022 | +0.036 | −0.304 |
| Baseline Conley SE, 1 km | 0.465 | 0.453 | 0.356 | 0.332 |
| Same transactions in both specifications | −0.241 | +0.022 | +0.088 | −0.304 |
| Exclude the top 10 properties by weight | −0.225 | +0.037 | +0.046 | −0.319 |
| Exclude the top 1% by weight | −0.591 | −0.273 | −0.026 | −0.363 |
| Exclude the top 10 areas by weight | −0.095 | −0.170 | −0.057 | −0.308 |
| Exclude areas with fewer than 10 properties | −0.229 | −0.034 | +0.050 | −0.161 |
| Exclude areas with fewer than 20 properties | −0.248 | −0.236 | +0.064 | −0.423 |
| Restrict to different nearby overflow sets available in the same area and quarter | −0.421 | −0.206 | +0.156 | −0.223 |
| Replace the baseline FEs with area × year-quarter FEs | −0.098 | −0.105 | +0.050 | −0.413 |

The estimates change little when we remove the ten highest-weight homes. As a separate check, we ranked properties by the absolute sum of residual exposure times the price residual and removed each of the five highest-ranked homes individually. Across all four specifications the largest absolute movement was under 0.05 percentage points. The 1% exclusions move the sales estimates more substantially at both scales. These exclusions remove genuinely informative observations, so treat them as sensitivity checks. Thresholds refer to the original estimation sample and the regression drops any new singleton FE groups.

## Does the data set contain a local comparison of the stated size?

For each transaction, look for another property in the estimation sample with historical spill frequency differing by at least the stated amount in either direction. The percentages are shares of transactions with such a comparison. A quarter here is a particular year and quarter.

| Required comparison at 250 m | Sales, MSOA | Sales, LSOA | Rentals, MSOA | Rentals, LSOA |
|---|---:|---:|---:|---:|
| Same area, any date, 1 spill/week | 55.2% | 34.3% | 43.1% | 27.9% |
| Same area and quarter, 1 spill/week | 27.2% | 11.6% | 21.2% | 9.4% |
| Same area, quarter and property type, 1 spill/week | 16.0% | 6.2% | 16.0% | 7.1% |
| Same area and quarter, 0.25 spills/week | 55.5% | 28.0% | 42.7% | 23.3% |
| Same area and quarter, 0.1 spills/week | 64.6% | 35.9% | 51.5% | 30.9% |

The observations with a same-area, same-quarter comparison of at least one spill per week account for 82.6% and 64.7% of identifying variation in MSOA and LSOA sales regressions, and 77.5% and 60.0% in rentals. A minority of transactions contributes most of the information about large differences.

These are descriptive checks. The regression uses additive FEs, comparisons across dates and smaller differences in frequency. The share without a comparison is **not** an estimated share of extrapolation. The one-spill figure expresses a slope in convenient units. Applying it to every property as a feasible one-unit reduction requires additional assumptions. A 0.25-spill-per-week illustration may help convey scale, but rescaling alone cannot address heterogeneity.

## Does finer geography improve adjustment for local amenities?

On the separate English sample with matched flood data in the [control explorer](../2026-12-14-002-hedonic-control-explorer/REPRODUCE.md), we compare each estimate before and after adding controls for river proximity and size, the coast, flood risk, terrain and local amenities. We retain property characteristics throughout. We omit additional controls for overflow count and proximity here because they change the variation in spill exposure being compared.

| 250 m, before → after adjustment | District | MSOA | LSOA |
|---|---:|---:|---:|
| Sales | +0.89 → −0.20 | −0.19 → −0.52 | −0.04 → −0.35 |
| Rentals | +0.42 → −0.27 | +0.04 → −0.41 | −0.28 → −0.56 |

Each estimate uses its own geography's sample in the explorer. These are 162,709, 162,604 and 162,249 sales and 46,352, 46,009 and 45,323 rental listings with district, MSOA and LSOA FEs. The geography report holds the records fixed at the LSOA sample, so its sales figures differ slightly (+0.83 → −0.25 with district FEs and −0.26 → −0.57 with MSOA FEs).

The change is largest with district FEs. The additional stability from MSOA to LSOA is clearer for rentals than sales. This test uses observed local characteristics and can't rank the remaining bias from unobservables. The baseline LSOA SEs are similar to the MSOA SEs, despite the loss of variation. These findings support showing both estimates.

## Does the conclusion change with radius?

| Radius | Sales, MSOA | Sales, LSOA | Rentals, MSOA | Rentals, LSOA |
|---|---:|---:|---:|---:|
| 250 m | −0.176 | +0.022 | +0.036 | −0.304 |
| 500 m | +0.059 | −0.018 | +0.106 | −0.230 |
| 1 km | −0.442 | −0.319 | −0.164 | −0.109 |

With these time controls, only the two sales estimates at 1 km are significant at 5% using 1 km Conley SEs (p = 0.013 and 0.045). These are individual tests. The 1 km sales estimates remain negative after removing the ten highest-weight properties (−0.461 and −0.344). At 500 m and 1 km, no set of ten highest-weight properties accounts for more than 3.6% of identifying variation in either market. A wider radius changes both the sample and the exposure measure. Statistical significance alone gives no reason to prefer that radius.

## Reproduction

Run from the project root with R 4.6.0 and rv activated. The first script takes optional radii in metres. The second checks all 12 main fits against the committed [FE grid](../2026-11-16-001-hedonic-fe-specifications/results/) and gathers the aggregate [results](results.json). It uses the existing local control explorer outputs for the geography check. The explorer masks 1, 249 and 255 select property controls alone, those plus local geography, and all control groups.

```sh
Rscript docs/reports/2026-12-16-001-hedonic-local-comparisons/check.R
Rscript docs/reports/2026-12-16-001-hedonic-local-comparisons/verify.R
```

In the results, beta and SEs are in log points and shares are fractions. A missing SE indicates a point-estimate sensitivity check. The labels top001 and top01 denote the top 0.1% and 1% of properties by weight. The five single_high_score rows give individual deletion fits ordered by absolute score. The overlap file compares distinct properties. No individual identifiers are exported.
