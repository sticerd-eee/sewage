# Independent referee checks

I would accept the descriptive finding that common calendar variation accounts for most of the movement in the historical spill coefficient. The pooled coefficient cannot sustain a welfare headline. The adjusted regressions leave important questions about unobserved location quality, reliability at the margin of comparison, household beliefs and who transacts. A tight interval for one historical coefficient alone does not answer these questions.

## Independent calculation

Run these from the project root using R 4.6.0 with rv. The first two require the rebuilt transaction caches, regression results and corrected remote price indices. The third uses the annual rate panel, transaction-site pairs, and the forward labels and results from `11_forward.R`.

```sh
d=docs/reports/2026-12-13-002-hedonic-audit
Rscript "$d/review.R"
Rscript "$d/review_market.R"
Rscript "$d/review_overlap.R"
```

All three use base R linear algebra for estimation without fixest or stored regression residuals. Sharing the cleaned inputs tests estimation separately from source validation.

[Direct replication](results/review.csv) reconstructs the calendar from dates, weekly rates from counts and elapsed days, and log price from the transaction file. Recursively remove singleton fixed-effect levels. Demean on LSOA. Where local time controls apply, project within-LSOA year indicators separately in each district by QR, then partial out the remaining common regressors after the same operations. The independent implementation gives the same 14 sample sizes and all coefficients within 0.00000001. For covariance, add scores at identical coordinates, search latitude candidates and test 1 km great-circle distance directly. Apply the nominal full-parameter adjustment using one reference per additional FE dimension. The spherical standard errors are within 0.09% of the main implementation. This comparison checks calculation, without testing whether dependence ends at 1 km.

Two stress tests address omitted calendar movements. Code 8 replaces recurring calendar quarter in model 7 with separate year-quarter indicators. Code 9 uses district-by-year-quarter effects. Both retain LSOA and property controls.

| Additional time control | Sale slope (SE) | Rent slope (SE) |
|---|---:|---:|
| District × year plus year-quarter | 0.00042 (0.00460) | −0.00339 (0.00339) |
| District × year-quarter | −0.00050 (0.00460) | −0.00378 (0.00371) |

Neither produces the pooled discount. More flexible local controls can also absorb real common disamenity shocks. The richer models do not supply a natural experiment.

[Order check](results/review_order.csv) verifies the orthogonal Gelbach blocks sum to the common-sample slope shift. Grouping by year, then season, then local annual deviations assigns shared variation to earlier blocks. Directly using the jointly fitted seasonal coefficients gives +0.00248 and +0.00373 for sales and rentals, close to the orthogonal allocation of +0.00236 and +0.00409. For the ratio decomposition let K be the residual covariance, V the residual variance and 0,1 index short and long models. Changing the denominator first contributes K₀(1/V₁ − 1/V₀), or −0.00064 and −0.00276 for model 7. The remaining (K₁ − K₀)/V₁ gives +0.01159 and +0.02943. The covariance conclusion survives both orders. Add the separate estimation-sample term only once. The contrast without property controls is a sensitivity to observed mix and coefficients, not an exhaustive accounting of sales selection.

## Does the distant-market comparison transport?

The initial remote join lost records. Parallel fragments could arrive in an order inconsistent with the inherited key. A base-R ID match and an independent projection exposed the discrepancy. Clearing the key and checking every match gives 2,034,450 sales and 597,674 rental listings after fixed effects. The independent within-LSOA calculation matches the corrected national series within 0.000001 log points. This issue arose in the new benchmark. It did not explain differences between the earlier report's seven models.

[Portability](results/review_market.csv) holds the near sample to England, 165,610 sales and 45,398 rentals. Construct indices from properties with no mapped Site Group within 1 km. Regress log prices on property controls, LSOA and year-quarter indicators using within-LSOA cross-products, separately by region for the regional comparison. The restricted national index uses only category A sales or rental listings with a nonmissing rented field. The far_n column counts input records before singleton removal. The near-market model adds a single index to model 1. Its free loading estimates the association with this benchmark conditional on spills and controls. These are point-estimate diagnostics with generated indices, with no first-stage inference claimed.

| Distant index | Sale loading | Sale slope | Rental loading | Rental slope |
|---|---:|---:|---:|---:|
| National | 1.076 | +0.00076 | 0.925 | −0.00337 |
| Nine regional indices assigned by property region | 0.984 | +0.00129 | 0.992 | −0.00364 |
| Restricted national | 1.057 | +0.00111 | 0.964 | −0.00386 |

A half loading imposed on the national index leaves −0.00541 and −0.01544. The estimated loadings are closer to one. The index is a useful diagnostic because prices come from disjoint transactions and the purportedly local spill discount reappears in a remote outcome indexed only by date. Model 5 absorbs this national index mechanically. The exercise requires common trends to transport and local spills to have negligible effects on distant prices. Shared macroeconomic shocks, sale composition, changing portal coverage, national pollution concern and wider water use can all move the indices. Interpreting their loading as an identified fraction of causal bias would go too far.

## Why might rolling forecasts look negatively correlated?

A single future calendar year's local rate F is constant within an exact set of nearby sites. If u is exposure residualised on set-by-LSOA indicators and controls, u′F is exactly zero. A strong prediction for that target comes entirely from the complementary component. The separate rolling exercise removes this constraint but introduces a further issue.

Take two transactions with the same site set at t < s. Historical counts run up to each date and each future window starts seven days later. Suppose daily increments are independent and stationary conditional on the sites. For either transaction, historical and future noise are uncorrelated. Yet if s > t + 7, part of the earlier future window enters the later historical count. Therefore

    Cov(X_s − X_t, F_s − F_t) = −Cov(X_s, F_t) < 0

when there is positive activity in the overlap. Demeaning by set uses precisely such comparisons. A washout separating a transaction's own windows cannot eliminate the cross-transaction overlap.

[Clock experiment](results/review_overlap.csv) retains actual transactions, dates, monitoring selection, site memberships, prices' control variables and the exact model 7 within-set projection. It uses 200 draws per market and cohort. Draw independent Poisson increments for each site over the union of query breakpoints at a fixed intensity equal to the site's mean rate across usable years. Share increments across all relevant transactions. Compute the future from that same stream or from a second independent path at the same intensity. Each path is a count-process thought experiment. It does not impose regulatory block limits, reproduce rainfall or use a feasible real-time forecast of intensity. The observed comparison uses actual block counts.

| Market and dates | Observed within-set slope | Same path mean | Independent future mean |
|---|---:|---:|---:|
| Sales, all scored | −0.080 | −0.267 | −0.001 |
| Rentals, all scored | −0.091 | −0.302 | +0.004 |
| Sales, 2022 onward | −0.484 | −1.213 | +0.001 |
| Rentals, 2022 onward | −0.548 | −1.254 | +0.001 |

The negative sign can arise without serial dependence. The simulated magnitudes differ materially from the empirical ones. They are neither corrections nor formal p-values for a realistic discharge model. Later windows leave less residual historical variation, so a large slope can coexist with poor predictive content. Simulating independent future paths removes the mechanical covariance. The fixed-year and rolling exercises together support persistent spatial information in recorded counts. Neither demonstrates what households knew.

## Remaining objections

* **Source identity.** A composite key can verify the recorded value and date without identifying one physical dwelling or one provider row. The safeguards around individual listings should remain. Rounding evidence helps assess common weekly units, while unusual listing-level rents, duplicate ads and the date of price formation remain uncertain. A constant unit conversion only shifts the intercept in logs. Inconsistent units across dates or regions may bias slopes.
* **Monitoring.** The count algorithm and join checks do not adjudicate every historical name-to-site link, the timing of downtime, or shifts in physical assets hidden by grouping. Annual flags and latest coordinates are retrospective. The fixed-key outlet forecast is cleaner temporally, but retains outlets with stable documentation at scoring. Do not equate group-year agreement with monitor accuracy.
* **Spatial selection.** Nearby set contrasts also capture the number and siting of outlets. Exact pairing restricts the population, retains few effectively informative contrasts and balances only observed attributes. Reweighting cannot recover unsupported LSOA-years. Listing controls and dwelling type measure quality incompletely. The evidence cannot distinguish an omitted premium for water access from a discount for flood risk or a small net effect.
* **Simulation and inference.** The historical-noise scenario draws latent exposure conditional on recorded exposure. Its Gaussian term can produce negative realisations, so interpret it as a linear index. The stable proxy includes overlapping years and the local trajectory is estimated from these prices. These are imposed stress cases. Distinguish structural coverage from coverage of the fitted projection, and rejection under nonzero drift from size-controlled power. The simulation MDE is a recentered normal approximation in log percentage points. Four hundred draws imply at most 2.5 percentage points of Monte Carlo standard error for a rejection share. Two-way district and year-quarter clustering faces only 12 or 16 quarters.
* **Economic claims.** Equivalence at ±1% in the main adjusted samples is conditional on the recorded contrast, selected population and inference convention. In the 9,127 explicitly marked, promptly dated English rental records, model 7's 90% interval is [−1.32%, +0.53%]. The target population and precision change. The future-rate ratio also needs a stable mapping from future environmental conditions to expected and perceived disamenities. The observed gradient cannot by itself rule out meaningful informed willingness to pay.
