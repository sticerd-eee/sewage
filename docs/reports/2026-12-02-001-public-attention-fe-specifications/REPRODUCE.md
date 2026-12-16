# Public attention estimates under alternative fixed effects

This folder holds a robustness page for the two public-attention tables in the
main body of the slide deck. The across-property table is
`did_articles_prior_extensive_trend_2014_full` and the within-property table is
`did_attention_repeat_extensive_trend_only`. Each cell of the page is one
regression of log price on Near × log(Articles), and the grids show how that
coefficient moves with the fixed effects, with and without the Near trend.

## Outputs

- `../2026-12-02-001-public-attention-fe-specifications.html` is the results
  page. It is gitignored.
- The across-property grids cross location fixed effects (none, district,
  MSOA, and LSOA) with time fixed effects (none, year, year plus calendar
  quarter, year-quarter, district by year alone, and district, MSOA, or LSOA
  by year with calendar quarter or year-quarter). Area-by-year effects that
  absorb the column's location effects are not estimated. Each market has 62
  regressions.
- The within-property grids all have property fixed effects. They cross year
  or area-by-year fixed effects (district, MSOA, or LSOA) with within-year
  fixed effects (none, calendar quarter, or year-quarter). Each market has 24
  regressions.
- `results/<design>_<market>.json` holds the estimates, one file per design
  (`cross` or `repeat`) and market (`sales` or `rentals`). These are
  committed, so the page can be rebuilt without rerunning the regressions.

## Run order

From the repository root, one run at a time:

```bash
Rscript docs/reports/2026-12-02-001-public-attention-fe-specifications/attention_fe_grid.R cross rentals
Rscript docs/reports/2026-12-02-001-public-attention-fe-specifications/attention_fe_grid.R cross sales
Rscript docs/reports/2026-12-02-001-public-attention-fe-specifications/attention_fe_grid.R repeat rentals
Rscript docs/reports/2026-12-02-001-public-attention-fe-specifications/attention_fe_grid.R repeat sales
python3 docs/reports/2026-12-02-001-public-attention-fe-specifications/build_page.py
```

The across-property grids take about 5 minutes (rentals) and 13 minutes
(sales). The within-property grids take about 2 minutes (rentals) and 18
minutes (sales). Memory peaks at about 13 GB for across-property sales and
about 16 GB for within-property sales, so the runs should not overlap. The
grids run with `SEWAGE_TIME_FE` unset, because the scripts they source stop
when it asks for year-quarter effects. The page builder shows empty cells for
any results file that does not exist yet. The page loads KaTeX from a CDN to
typeset the equations, so it needs a network connection to display them.

## Inputs

- The across-property samples come from `build_window_sample()`,
  `radius_sample()` and `build_article_measures()` in
  `scripts/R/09_analysis/05_news/did_attention_cross_long_window.R`, on the
  2014 windows (sales 2014 to 2024, rentals 2014 to 2023).
- The across-property samples take their property identifier from
  `data/processed/repeated_transactions/repeated_<market>.parquet`.
- The within-property samples come from `prepare_market_data()` in
  `scripts/R/09_analysis/05_news/did_attention_repeat_trend.R`, which calls
  `build_attention_repeat_samples()` in `attention_repeat_sample_utils.R`.
- The grid script sources these files into its own environment and calls only
  their sample functions. Their `main()` functions, which write to `output/`,
  do not run.

## Definitions

- Near is 1 when the nearest storm overflow is within 500m and 0 when it is
  between 1km and 2km away.
- log(Articles), written \(A_t\) on the page, is the Cumulative Article
  Stock, the log of the UK media article count from March 1989 to the end of
  the year-quarter before the transaction's year-quarter.
- The trend, written \(t\) on the page as on the slides, is years since
  2022 Q3, the year-quarter of the Google Trends peak. The Near trend is
  Near times the trend.
- The page writes the specifications in the slide deck's notation and adds
  the terms the slides lack. Year fixed effects are written as area-by-year
  effects whose area is the whole sample.
- Year-quarter is a fixed effect for each quarter of each year. Calendar
  quarter is a fixed effect for the quarter of the year (1 to 4).
- District is the local authority district, taken from the LSOA name.
- The main effect of log(Articles) is in every regression, and fixest drops
  it where the fixed effects absorb it. The main effect of the trend is in
  every regression with the Near trend unless the fixed effects absorb it.
  They absorb it when they include year-quarter effects, or calendar-quarter
  effects together with year or area-by-year effects. The results record the
  absorbed terms in `dropped`.
- The slide table's columns without fixed effects do not include the main
  effect of the trend, so the cells without time fixed effects differ from
  those columns. The first of those columns in each market also has no
  property characteristics, which every across-property regression on the
  page includes.
- The diagnostics use the residual of Near × log(Articles) after regressing
  it on all the other regressors and the fixed effects of a cell, in the
  cell's estimation sample. By the Frisch–Waugh–Lovell theorem this residual
  carries all the variation that identifies the coefficient, and the script
  checks that it reproduces the coefficient.
- The variation retained, shown in square brackets, is the sum of squares of
  that residual in a cell divided by the same sum in a reference cell under
  the same Near trend setting. Across properties the reference is the cell
  with no fixed effects. Within properties it is the cell with only property
  and year fixed effects. Every other cell adds fixed effects to its
  reference, so the share cannot exceed 100%. Observations that a regression
  drops because its fixed effects fit them perfectly would have a zero
  residual, so the two sums compare the same sample.
- A property is a `repeat_id`, the hash of the normalised address. In the
  across-property samples a transaction outside the repeat mapping (no
  address key, or a same-day conflict at its address) counts as a property
  of its own, which is about 1% of sales and no rentals.
- The effective number of properties is the squared sum of each property's
  sum of squared residuals divided by the sum of their squares. It equals
  the number of properties when every property has the same sum and falls as
  the variation concentrates in fewer properties.
- The 80% count is the smallest number of properties whose sums of squared
  residuals, taken from the largest down, reach 80% of the total.
- The results also store the variance share (the residual sum of squares
  over the total sum of squares of Near × log(Articles)), the 90% count, the
  same statistics by observation, and the effective number of MSOAs. The
  page does not show them.
- The share from mixed areas is the part of the sum of squared residuals that
  comes from observations whose location-based fixed-effect cells (location,
  and area by year) all contain both near and far observations. Property and
  pure time effects do not count. Regressions with no location-based effects
  count every observation as mixed.
- Conley standard errors use a 1km cutoff (`spatial_vcov()`). Robust standard
  errors are HC1. The clustered standard errors cluster by MSOA or by LSOA.
  All four come from the same fit.
