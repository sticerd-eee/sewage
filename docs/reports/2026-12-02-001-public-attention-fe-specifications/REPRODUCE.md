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
  quarter, year-quarter, and district, MSOA, or LSOA by year alone or with
  calendar quarter or year-quarter). Area-by-year effects that absorb the
  column's location effects are not estimated. Each market has 62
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

The across-property rentals grid takes about six minutes, at about five
seconds per regression. An across-property sales regression takes about 18
seconds and the sales sample peaks at about 8 GB of memory. Building the
within-property sales sample peaks at about 15 GB of memory, so the runs
should not overlap. The page builder shows empty cells for any results file
that does not exist yet. The page loads KaTeX from a CDN to typeset the
equations, so it needs a network connection to display them.

## Inputs

- The across-property samples come from `build_window_sample()`,
  `radius_sample()` and `build_article_measures()` in
  `scripts/R/09_analysis/05_news/did_attention_cross_long_window.R`, on the
  2014 windows (sales 2014 to 2024, rentals 2014 to 2023).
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
- The trend, written \(\tau_t\) on the page, is years since 2022 Q3, the
  year-quarter of the Google Trends peak. The Near trend is Near times the
  trend.
- The page writes the specifications in the slide deck's notation and adds
  the terms the slides lack. Year fixed effects are written as area-by-year
  effects whose area is the whole sample.
- Year-quarter is a fixed effect for each quarter of each year. Calendar
  quarter is a fixed effect for the quarter of the year (1 to 4).
- District is the local authority district, taken from the LSOA name.
- The main effect of log(Articles) is in every regression, and the main
  effect of the trend is in every regression with the Near trend. fixest
  drops them where the fixed effects absorb them. The results record the
  dropped terms in `dropped`, which the hover text lists under their
  variable names.
- The slide table's columns without fixed effects do not include the main
  effect of the trend, so the cells without time fixed effects differ from
  those columns. The first of those columns in each market also has no
  property characteristics, which every across-property regression on the
  page includes.
- The variance share is the variance of Near × log(Articles) after absorbing
  a cell's fixed effects, divided by its total variance in the same
  estimation sample. It does not partial out the other regressors, so it is
  not comparable across cells.
- An observation is in a mixed cell when every location-based fixed-effect
  cell it belongs to (location, and area by year) contains both near and far
  observations. Property and pure time effects do not count. Regressions with
  no location-based effects count every observation as mixed.
- Conley standard errors use a 1km cutoff (`spatial_vcov()`). Robust standard
  errors are HC1. All four standard errors come from the same fit.
