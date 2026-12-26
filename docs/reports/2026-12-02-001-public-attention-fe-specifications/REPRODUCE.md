# Public attention estimates under alternative fixed effects

The report follows the two cumulative article tables in the main slides.
Each cell reports the coefficient on Near × log(Articles) from a separate
regression of log sale price or log weekly asking rent. The HTML embeds only
aggregate estimates and loads KaTeX from a CDN for the equations.

## Rebuild the page

From the repository root, using the saved JSON files alone, run

```bash
report=docs/reports/2026-12-02-001-public-attention-fe-specifications
python3 "$report/build_page.py"
```

The builder writes the gitignored
`../2026-12-02-001-public-attention-fe-specifications.html`. Numbered
outlines mark the slide specifications.

- Across properties and for Surfers Against Sewage, five columns per market:
  no controls, property controls, then property controls and MSOA effects
  with a linear trend, with a linear trend and calendar-quarter effects,
  and with year effects.
- Within properties, three columns per market. Property effects enter with
  a linear trend, with a linear trend and calendar-quarter effects, and
  with year effects.

Shading marks the headline specification, the last column in each list. The
numbered outlines appear with the Near trend included. The slides use 1,000 m.
At other radii the outlines mark the corresponding specifications.

Across properties, the first row has no property or time controls and the
second adds property controls only. Every later row keeps property controls.
Within properties, the first row has property effects only and every later
row keeps them.

## Re-estimate

Use R 4.6.0 with the project's rv library and processed data. Run one job at
a time from the repository root, because the sales jobs need 13 to 16 GB of
memory. Each job writes only aggregate results. `SEWAGE_TIME_FE` must be
unset, because the sourced scripts stop when it asks for year-quarter effects.
The four 500 m filenames retain their original names. Other radii use
`_250m` and `_1000m` suffixes.

```bash
report=docs/reports/2026-12-02-001-public-attention-fe-specifications
unset SEWAGE_TIME_FE
for radius in 500 250 1000; do
  for design in cross repeat; do
    for market in rentals sales; do
      Rscript "$report/attention_fe_grid.R" "$design" "$market" "$radius" || exit 1
    done
  done
done
python3 "$report/build_page.py"
```

## Samples

- Near means the nearest storm overflow is at most 250, 500 or 1,000 m
  away. Far means more than 1,000 m and at most 2,000 m. Exclude all other
  distances. The 1,000 m boundary belongs only to Near at the largest radius.
- Across properties, use the 2014 windows in
  `scripts/R/09_analysis/05_news/did_attention_cross_long_window.R`.
  Sales run through 2024 and rentals through 2023. Sales controls are
  property type, new build status and tenure. Rental controls are property
  type, bedrooms and bathrooms. The property identifier comes from
  `data/processed/repeated_transactions/repeated_<market>.parquet`.
  Each transaction outside that mapping counts as a separate property.
- Within properties, use the long-run repeat panel and sample restrictions
  in `attention_repeat_sample_utils.R` for sales in 2014–2024 and rentals
  in 2014–2023. Sales follow its `sales_recent` sample, which keeps
  properties sold at least twice from 2014 whether or not earlier sales
  enter the fit. Rebuild the panel for each radius, then prune with property,
  year-quarter, MSOA × year and property type × year-quarter effects.
  Print the property and observation counts at 1,000 m to compare with the pipeline's.
  Individual fits can lose further singletons.
- Both designs use the log of cumulative UK LexisNexis articles on sewage
  spills from March 1989 through the quarter preceding the transaction.
  A full set of dated quarter or month effects absorbs this national series.
  Otherwise it enters separately. Property effects absorb the Near indicator
  in the repeat panel.

## Specifications

The Near trend switch adds Near × t, where t is the number of years since
2022 Q3 measured in quarterly steps. A common trend enters in rows labelled
Linear trend. With the Near trend on, it also enters in the Year and
District x year rows, whose effects do not absorb a trend that moves by
quarter. Calendar quarter and month denote
seasonal effects. Year-quarter and year-month assign a separate effect to
each dated period.

- Across properties, 20 time specifications cross four location columns.
  Area-by-time effects absorb the same or coarser location effects. Show
  the fit in the corresponding area column and omit redundant columns.
  This gives 61 controlled fits plus 4 uncontrolled baseline fits (no time
  controls) for each Near trend setting, or 130 per market and radius.
- Within properties, the same 20 time specifications each include property
  effects, which absorb every location effect. The two Near trend settings
  give 40 fits per market and radius.
- All four standard errors use the same fit. Conley uses the project's
  1 km cutoff. The alternatives are MSOA clustering, LSOA clustering and
  heteroskedasticity-robust HC1. Stars use two-sided p-values with each
  covariance estimator's degrees of freedom.

## Identifying variation

Partial out the other regressors and fixed effects from Near × log(Articles)
on each fitted sample. The estimator checks that the residual reproduces
the interaction coefficient by the Frisch–Waugh–Lovell theorem.

- Brackets show the residual sum of squares divided by the corresponding
  baseline, holding market, radius, controls and Near trend fixed. Across
  properties the baseline has no location or time controls. Within properties
  it has property effects only.
- Sum squared residuals by property. Effective properties equal the inverse
  sum of squared property shares. The 80% count is the smallest number of
  properties whose combined share reaches 80%, starting with the largest.
- Mixed areas contribute the share of squared residuals from observations
  for which every included geographic or area-by-time group contains both
  near and far properties. Pure time and property effects do not enter this
  test. Without geographic effects the share is 100%.

## Surfers Against Sewage

Section 3 reruns the SAS local-attention specification on the across-property
grid. `sas_fe_grid.R` builds the sample and the attention measure with the
functions the SAS scripts use, in `sas_local_attention_utils.R`. Run it from the repository root.
Each job takes a few minutes.

```bash
report=docs/reports/2026-12-02-001-public-attention-fe-specifications
for radius in 500 250 1000; do
  for market in rentals sales; do
    Rscript "$report/sas_fe_grid.R" "$market" "$radius" || exit 1
  done
done
python3 "$report/build_page.py"
```

- The sample keeps near and far properties with at least one storm
  overflow within 2 km linked to an SSRS location, as in the SAS script.
  Sales run from 2021 Q2 to 2024 Q4 and rentals from 2021 Q2 to 2023 Q4.
  The Near radius changes only the Near band. The 2 km area is fixed.
- \(A_{it}\) is the log cumulative SAS push notifications from January 2021
  through the previous quarter at the SSRS locations linked to those
  overflows. It varies across properties, so time effects never absorb
  its main effect.
- Rows, columns, standard errors and diagnostics follow the across-property
  grid. At 1,000 m with the Near trend, the numbered cells reproduce the
  ten columns of the SAS table.
