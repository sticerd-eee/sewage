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

The builder validates all 1,752 fits and writes the gitignored
`../2026-12-02-001-public-attention-fe-specifications.html`. Pass
`--slide-tables /path/to/slides/tables` to check the 500 m estimates,
Conley standard errors, Near trend and article coefficients, and observation
counts against the two original LaTeX tables at their published precision.

- `did_articles_prior_extensive_trend_2014_full.tex` has five columns per
  market. The first excludes property characteristics. The second includes
  them. The third and fourth add MSOA or LSOA effects plus year and calendar
  quarter effects. The fifth uses LSOA, district × year and calendar quarter.
- `did_attention_repeat_extensive_trend_only.tex` has two columns per market.
  Both include property and calendar quarter effects, paired with MSOA × year
  or LSOA × year effects.

The numbered outlines use the table's column order with the Near trend
included. At 250 and 1,000 m they mark the corresponding specifications.

## Re-estimate

Use R 4.6.0 with the project's rv library and processed data. Run one job at
a time from the repository root. Each job writes only aggregate results.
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

A job checkpoints each fit in `results/<name>.json.partial` and replaces the
JSON file only after the grid is complete. Repeat the interrupted command
with unchanged inputs and code to resume. Move the partial file aside before
restarting with different inputs or specifications.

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
  in `attention_repeat_sample_utils.R` for sales in 1995–2024 and rentals
  in 2014–2023. Rebuild the panel for each radius, then prune with property,
  year-quarter, MSOA × year and property type × year-quarter effects.
  Check the pipeline's original property and observation counts at 500 m.
  Individual fits can lose further singletons.
- Both designs use the log of cumulative UK LexisNexis articles on sewage
  spills from March 1989 through the quarter preceding the transaction.
  A full set of dated quarter or month effects absorbs this national series.
  Otherwise it enters separately. Property effects absorb the Near indicator
  in the repeat panel.

## Specifications

The Near trend switch controls only Near × t, where t is the number of
years since 2022 Q3 measured in quarterly steps. A common trend enters
only in rows labelled Linear trend. Calendar quarter and month denote
seasonal effects. Year-quarter and year-month assign a separate effect to
each dated period.

- Across properties, 20 time specifications cross four location columns.
  Area-by-time effects absorb the same or coarser location effects. Show
  the fit in the corresponding area column and omit redundant columns.
  This gives 61 fits for each combination of property controls and Near
  trend, or 244 per market and radius.
- Within properties, six time specifications cross four year or area-by-year
  columns. All include property effects. The two Near trend settings give
  48 fits per market and radius.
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
  it has property and year effects only.
- Sum squared residuals by property. Effective properties equal the inverse
  sum of squared property shares. The 80% count is the smallest number of
  properties whose combined share reaches 80%, starting with the largest.
- Mixed areas contribute the share of squared residuals from observations
  for which every included geographic or area-by-time group contains both
  near and far properties. Pure time and property effects do not enter this
  test. Without geographic effects the share is 100%.
