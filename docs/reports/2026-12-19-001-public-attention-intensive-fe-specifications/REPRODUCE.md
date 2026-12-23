# Public attention and spill intensity under alternative fixed effects

Each cell estimates the coefficient on weekly spill count × log cumulative
articles in a regression of log sale price or log weekly asking rent. The
page embeds only aggregate results. Its equations and controls work offline.

## Rebuild

From the repository root, build the standalone HTML from the 12 saved JSON
files using Python 3 and its standard library.

```bash
report=docs/reports/2026-12-19-001-public-attention-intensive-fe-specifications
python3 "$report/build_page.py"
```

The HTML sits beside this directory and is ignored by Git.

## Refresh estimates

Use R 4.6.0 with the project's rv library and processed data. From the
repository root, run the following to regenerate all 852 estimates shown in the report.

```bash
report=docs/reports/2026-12-19-001-public-attention-intensive-fe-specifications
unset SEWAGE_TIME_FE
for radius in 250 500 1000; do
  for market in sales rentals; do
    for design in cross repeat; do
      Rscript "$report/attention_fe_grid.R" "$design" "$market" "$radius" || exit 1
    done
  done
done
python3 "$report/build_page.py"
```

Each job writes a separate file. The largest jobs use over a million
transactions. The loop runs them sequentially to limit peak memory.

## Samples

- The cross-section uses the complete cases from `did_articles_prior.R`
  for every specification, including fits without property controls. Join
  `house_price.parquet` or `zoopla/zoopla_rentals.parquet` to the corresponding
  `cross_section/<market>/prior_to_*` records under `data/processed`.
  Sales controls are property type, new build status and tenure. Rentals
  use property type and counts of bedrooms and bathrooms.
- Require an overflow inside the selected radius. Sum 12/24-rule counts
  across those overflows from January 2021 to the transaction date and use
  the resulting `spill_count_weekly_avg`. Keep recorded zeros and drop
  unknown exposure, including incomplete annual reporting. Changing radius
  changes both the sample and the overflows contributing to exposure.
- Use the quarterly article helper on `lexis_nexis/monthly_search_hits.parquet`.
  Sum UK articles from March 1989 through the previous quarter, treating
  absent months as zero, then take the natural log. Transactions start in
  2021 Q1. Sales end in 2024 Q4 and rentals in 2023 Q4.
- Link transactions via `repeated_transactions/repeated_<market>.parquet`.
  Each unmapped transaction counts as a separate property across properties.
  For the within-property analysis, require a mapped group with consistent
  geography and at least two distinct eligible transaction dates. Remove
  groups with changing type or, for rentals, bedroom or bathroom counts.
  Restrict repeat sales to types D, F, S and T. Apply the project's
  `prune_attention_repeat_sample` within this window and radius using property,
  year-quarter, MSOA × year and property type × year-quarter effects.
  Individual fits can lose further singletons.

The source intensive-margin tables include some transactions in Wales.
We retain them for comparability. Counts before fit-specific singleton
removal are shown below. Repeat counts follow eligibility and pruning.

| Market | Radius | Across | In Wales | Within | In Wales |
|---|---:|---:|---:|---:|---:|
| Sales | 250 m | 155,103 | 115 | 10,075 | 2 |
| Sales | 500 m | 489,133 | 363 | 40,056 | 18 |
| Sales | 1,000 m | 1,034,401 | 709 | 88,900 | 42 |
| Rentals | 250 m | 43,906 | 2 | 13,291 | 0 |
| Rentals | 500 m | 127,957 | 15 | 41,264 | 0 |
| Rentals | 1,000 m | 255,121 | 127 | 85,086 | 35 |

## Reading the grids

The page starts at 1,000 m with Conley standard errors. Numbered outlines
mark the five specifications per market for the presentation slides. Across
properties these are no controls, property controls, then property controls and
MSOA effects with a linear trend, with a linear trend and calendar-quarter
effects, and with year effects. Shading marks the last, the headline
specification. The checkbox exposes the additional time specifications
without property controls. Controls stay synchronized across sections.

- Both designs include the spill level, which can vary within a property.
  The national article main effect enters unless dated quarter or month
  effects absorb it. Only the linear-trend rows add a common trend.
- Across properties, 20 time settings and four location columns give 61
  distinct fits after accounting for nested effects. Run these with and
  without property controls. Within properties, property effects absorb
  location, leaving 20 fits. Two markets and three radii give
  (122 + 20) × 2 × 3 = 852 fits.
- Each fit has Conley (1 km), MSOA-clustered, LSOA-clustered and HC1
  standard errors. Stars use two-sided t tests with each covariance
  estimator's degrees of freedom. A dash marks a redundant location column.
  An unidentified interaction is marked “Not identified”.
- Residualise the interaction against the other regressors and fixed effects
  on the fitted sample. The Frisch–Waugh–Lovell check requires the recovered
  coefficient to agree within 0.0001 Conley standard errors. Brackets divide
  the residual sum of squares by its counterpart without time or location
  controls for the same market, radius, design and property controls.
  Within-property baselines always retain property effects.
- Pool squared residuals by property. Effective properties equal the inverse
  sum of squared property shares. The 80% count is the smallest number of
  properties accounting for 80% of variation, starting with the largest.
  The mixed-area share counts variation from observations whose included
  geographic and area-by-time groups each contain both zero and positive
  exposure. Pure time and property effects do not enter this test.
