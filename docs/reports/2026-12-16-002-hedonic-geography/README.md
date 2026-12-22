# Choosing spatial fixed effects for the hedonic regressions

**Current table for the empirical notes.** Run `Rscript scripts/R/09_analysis/02_hedonic/hedonic_spatial_fes.R` from the repository root. The [R script](../../../scripts/R/09_analysis/02_hedonic/hedonic_spatial_fes.R) produces `output/tables/hedonic_spatial_fes.tex` directly from the processed data. The [table preview](output/pdf/hedonic_spatial_fes.png) counts each transaction separately and uses district × year FEs without quarter controls. The cutoff of fewer than ten transactions is descriptive. All locations in the common estimation sample contribute.

The exploratory analysis below groups repeated transactions by property, so its property counts and concentration measures differ from the transaction-based table.

[Open the local report](../2026-12-16-002-hedonic-geography.html) for all 36 estimates and 11 diagnostic tables. The time selector switches every relevant diagnostic between year-quarter FEs and district × year plus calendar-quarter FEs.

## My recommendation

Use **LSOA FEs for sales** and **MSOA FEs for weekly asking rents**, consistently across 250 m, 500 m and 1 km. Put the other geography alongside each main result. If comparable specifications across markets are the overriding priority, I'd use MSOAs for both and show LSOAs alongside them. District FEs are useful for showing how the estimates change as comparisons become more local.

I'd lead with district × year plus calendar-quarter FEs given the concern about local price growth. Year-quarter FEs allow common quarterly shocks to vary freely across years, which the first model doesn't. I also estimated district × year plus year-quarter FEs to allow both. Table 10 compares all three on identical transactions. The choice of time controls doesn't change my recommendation on geography.

My criteria are how well the controls account for pre-existing differences between neighbourhoods, whether there's enough local variation to estimate the slope, and whether that variation is informative about subsequent spills. There's no direct measure of the remaining bias. I wouldn't choose the FEs by the sign or significance of the estimate.

## What changes the decision?

**Districts are too broad for the main comparison.** On the matched sample, adding the full set of measured local amenities and risks changes the district coefficient by a median of 0.67 percentage points across the 12 market, radius and time combinations. The corresponding changes are 0.34 with MSOAs and 0.27 with LSOAs. At 250 m in sales, with district × year plus calendar-quarter FEs, the district estimate goes from +0.83 to −0.25 on the same records. This sensitivity makes it hard to separate spill exposure from differences between neighbourhoods.

**For sales I give considerable weight to pre-existing neighbourhood prices.** I constructed a local price index from 4.47 million earlier sales. Adding the 500 m index changes the MSOA estimate by 0.36–0.64 percentage points across the six sales models, compared with 0.05–0.23 for LSOAs. A 250 m index gives the same ranking. The LSOA standard errors are similar to or smaller than the MSOA ones. Only 0.5–3.7% of the LSOA identifying variation comes from areas with fewer than ten observed properties.

There is counterevidence. Adding the measured amenities to sales regressions moves the LSOA estimate at least as much as the MSOA estimate in several cases. Earlier prices may already reflect longstanding pollution, so controlling for them could remove part of the relationship of interest. I use this as a sensitivity check. It doesn't establish which coefficient is unbiased.

**For rents I give more weight to the availability of comparable homes.** LSOAs with fewer than ten observed homes supply 12.6–16.3% of the variation, against 1.3–7.2% for MSOAs. The highest-weight 1% of rental properties supply roughly 37–42% with LSOAs. In the 250 m and 500 m rental samples, adding the 500 m price index shifts the MSOA estimate by at most 0.08 percentage points. At 1 km the change is about 0.26, versus 0.10 with LSOAs. Measured amenities also move rental coefficients less with LSOAs at every radius. These are reasons to keep the LSOA results prominent, especially at 1 km.

### Is the estimate coming from just a few properties?

Removing the ten homes with the largest absolute regression scores together changes any of the 36 estimates by at most 0.15 percentage points. Removing the highest-weight 1% can change a coefficient by as much as 0.45 points. Moving from MSOA to LSOA FEs absorbs 36–45% of residual exposure variation on identical records. Concentration matters even when no handful of properties dominates.

The following percentages show how often another property of the same type sold or was listed within the same area and year-quarter with a difference in historical spill frequency of at least the indicated size. Each pair gives **MSOA / LSOA**. These are common samples within each market and radius.

| Market | Radius | 0.25 spills per week | 1 spill per week |
|---|---:|---:|---:|
| Sales | 250 m | 35.4 / 16.2 | 16.0 / 6.2 |
| Sales | 500 m | 50.4 / 23.1 | 25.9 / 10.2 |
| Sales | 1 km | 60.8 / 28.6 | 36.2 / 13.1 |
| Rents | 250 m | 31.9 / 17.9 | 16.1 / 7.1 |
| Rents | 500 m | 37.5 / 18.1 | 17.9 / 7.0 |
| Rents | 1 km | 44.2 / 20.0 | 22.9 / 7.8 |

The regression pools smaller differences and comparisons across dates and property types. It doesn't require exact pairs. One spill per week is a convenient unit for reporting the slope. A claim about changing every household's exposure by that much would rely heavily on the assumed linear relationship. Table 9 re-estimates the models where direct comparisons exist. At 250 m in sales, restricting to LSOA comparisons at least 0.25 apart changes the district × year plus calendar-quarter LSOA estimate from +0.02 to −0.51 (SE 0.67). The uncertainty is substantial and the population changes. At 1 km the sales estimates stay negative in this check.

### Spill history and timing

In the full samples, historical spill frequency predicts later spill frequency less well within LSOAs than within MSOAs. But 2021 Q1 alone supplies 24–32% of LSOA identifying variation from just 5–7% of records. These early transactions use very short spill histories. For the 2024 outcome, limiting the predictor sample to 2022–23 raises the LSOA slopes from 0.46–0.54 to about 0.75–0.82. The corresponding MSOA slopes rise from 0.53–0.62 to about 0.75–0.87. This reduces my concern that LSOAs inherently leave little useful information about future spills.

I'd report estimates excluding 2021 transactions as a sensitivity check. The 250 m sales coefficients diverge across the two geographies in this sample and remain imprecise. At 500 m the LSOA rental estimate with year-quarter FEs changes from −0.36 to −0.10. Prediction of later realised spills doesn't reveal households' expectations.

### Reading the results

The most consistent negative association is for sales at 1 km. It is significant at 5% in all six original specifications, with 100β between −0.73 and −0.32. Its magnitude is sensitive to the earlier price index. With district × year and calendar-quarter FEs, the 1 km sales estimate on the 500 m index sample changes from −0.47 to +0.17 with MSOAs and from −0.33 to −0.10 with LSOAs. I'd describe this as an association.

At 500 m in rentals the LSOA estimate is −0.36 with year-quarter FEs (p ≈ 0.049) and −0.23 with district × year and calendar-quarter FEs (p ≈ 0.22). On identical records, the LSOA minus MSOA difference is −0.36 with the first set of time controls and −0.34 with the second. Approximate district-clustered 95% intervals are [−0.71, −0.01] and [−0.70, +0.03]. This is the clearest disagreement and is sensitive to the specification. These are individual comparisons among many.

Changing the radius changes both exposure and the eligible sample. Holding transactions fixed across all three radii leaves 114,080 sales and 26,485 rental listings. The 1 km sales estimate under district × year plus calendar-quarter FEs is then −0.63 (SE 0.33) with MSOAs and −0.12 (SE 0.37) with LSOAs. The common sample selects properties close to an overflow with usable records at every radius. I wouldn't infer that the disamenity grows with distance.

## Methods and reproduction

- The original samples cover sales in 2021–24 and listings in 2021–23. The outcome is log sale price or log weekly asking rent. Exposure sums weekly spill rates for nearby overflows from January 2021 to the transaction. All specifications include property type, plus new build status and tenure for sales or bedrooms and bathrooms for rentals. The project masks exposure where a linked site is missing. District is derived from the LSOA name as in the published models.
- The original fits use model-specific singleton removal. I verified sample size, property count, coefficient, 1 km Conley SE, residual sum of squares and property count for 80% of variation against the committed [FE grid](../2026-11-16-001-hedonic-fe-specifications/results/). Common samples remove singletons recursively across all six FE structures. Holding records fixed changes the original estimates by less than 0.07 percentage points within each market and radius.
- Weights are squared residuals from regressing exposure on all controls, divided by their sum. Sum them across observations of each property using repeat IDs, with unmatched observations treated as distinct. For influence, sum residual exposure times the price residual by property before taking the absolute value. The ranking approximates influence and each deletion is an actual refit. For paired SEs, subtract the two vectors of district sums of these signed scores normalised by their respective exposure sums of squares. Sum the squared differences, multiply by G/(G−1) for G districts and take the square root. This allows arbitrary dependence within districts and assumes independence across districts.
- Table 4 uses the matched English sample with flood data, retaining at least 97.5% of the common records. The five groups exclude the number and proximity of overflows, which would change the interpretation. Table 5 uses mean residual log prices from standard category A sales in 2015–19, removing property type, tenure, new build status and year-quarter FEs. The index requires ten sales within the stated distance and excludes the focal coordinate. It may include the effect of persistent pollution and unmeasured property quality.
- Table 7 sums the event-based annual counts for the original set of overflows and converts them to a weekly rate. Each linked site must have a reported zero or a positive annual report with matched events. The outcome year is strictly later than every transaction used. Table 11 adds FEs for each area's distinct sets of linked overflows. The share left measures variation after absorbing all such fixed spatial differences. The set-specific regression is a timing check.
- All JSON files use unscaled slopes and shares. The HTML multiplies price slopes and SEs by 100. Conley SEs use the project's 1 km convention. The support thresholds, earlier price indices and exclusions are exploratory diagnostics.

Run from the repository root with R 4.6.0 in the project's rv environment. The local inputs include processed housing, repeat ID and spill data, the [spatial analysis caches](../2026-12-14-001-spatial-hedonics/REPRODUCE.md) and the [annual reliability cache](../2026-12-13-002-hedonic-audit/reliability.md). Only aggregate outputs are written to this report directory.

```sh
export SCALE_TMP="$(mktemp -d)"
folder=docs/reports/2026-12-16-002-hedonic-geography
for task in prep compare paired balance prices history forward support restricted common_radii
do
  Rscript "$folder/$task.R" || exit 1
done
python3 "$folder/build.py"
```

The temporary directory stores property-level working files. Keep it private and remove it after use. To rebuild the report from existing aggregates, only the final Python command is needed. It writes `docs/reports/2026-12-16-002-hedonic-geography.html`, which the repository ignores.
