# Hedonics under alternative fixed effects

This folder holds an updated version of the page sent to Clare in November
2026 and the accompanying quarter fixed effects PDF. The page regresses log
price on average weekly spill events from January 2021 to the transaction
date. The radius selector changes both the property sample and the overflows
included in each property's exposure. The PDF retains the 250 m specification.

## Outputs

- `../2026-11-16-001-hedonic-fe-specifications.html` is the results page. It
  shows sales and rentals estimates for every location fixed effect (none,
  district, MSOA, and LSOA) in columns. The first row has no property or
  time controls and the second adds property controls only. Every later row
  keeps property controls and adds time controls: a linear trend with or
  without calendar-quarter effects, common time fixed effects,
  district-by-time effects or MSOA-by-year-quarter effects. Switching between
  250 m, 500 m and 1000 m (default) preserves the standard error and exposure
  window selections. The exposure window switch replaces exposure since
  January 2021 with exposure over the 365 days before the transaction, for
  transactions from 2022 onward.
  Brackets give the identifying variation retained
  and each cell has a tooltip with sample size and concentration measures.
  Blue outlines and numbers mark the five specifications for the presentation
  slides, in slide order: no controls, property controls, then property
  controls and MSOA effects with a linear trend, with a linear trend and
  calendar-quarter effects, and with year effects. Shading marks the last,
  the headline specification. The HTML is gitignored.
- `../2026-11-16-001-hedonic-fe-specifications-qtr-fe-tables.pdf` has four
  pages. Page 1 is the February 2026 quarter fixed effects table, compiled
  unchanged from its original file. Pages 2 to 4 are the paper's current
  quarter fixed effects table with standard errors clustered by LSOA,
  clustered by MSOA, and heteroskedasticity-robust. It is gitignored.
- The HTML embeds `results/fe_grid.json` (250 m), `results/fe_grid_500m.json`
  and `results/fe_grid_1000m.json`, and the twelve-month grids
  `results/fe_grid_12m_{250,500,1000}m.json`. The 250 m file keeps its
  original name because other diagnostics read it. The PDF uses `results/qtr_fe_alt_se.json`
  and the LaTeX tables in `results/tables/`.

## Run order

To rebuild the HTML from saved results, run the following from the repository root.

```bash
python3 docs/reports/2026-11-16-001-hedonic-fe-specifications/build_page.py
```

To refresh the estimates first, use R 4.6.0 with the project's rv library.
Each radius estimates 112 specifications (56 per market: 4 uncontrolled baseline
cells plus 52 controlled cells). Passing `all` runs all three radii in one
session; omitting the argument runs 250 m only.

```bash
for radius in 250 500 1000; do
  Rscript docs/reports/2026-11-16-001-hedonic-fe-specifications/hedonic_fe_grid.R "$radius" || break
done
```

The twelve-month grids read exposure built by `prior_12m_exposure.R`, which
writes it to the gitignored `cache/` folder. The upstream and downstream
report reads the same cache. Build it once (about 30 minutes), then run each
radius with the `12m` argument.

```bash
report=docs/reports/2026-11-16-001-hedonic-fe-specifications
Rscript "$report/prior_12m_exposure.R"
for radius in 250 500 1000; do
  Rscript "$report/hedonic_fe_grid.R" "$radius" 12m || break
done
```

The PDF has a separate workflow.

```bash
Rscript docs/reports/2026-11-16-001-hedonic-fe-specifications/hedonic_qtr_fe_alt_se.R
python3 docs/reports/2026-11-16-001-hedonic-fe-specifications/build_tables_pdf.py
```

The page loads KaTeX from a CDN to typeset the equations. The controls and
tables work offline.

## Inputs

- `data/processed/house_price.parquet` and
  `data/processed/zoopla/zoopla_rentals.parquet` for prices, dates, and
  property characteristics.
- `data/processed/cross_section/{sales,rentals}/prior_to_{sale,rental}` for
  spill exposure at each of the three radii.
- `prior_12m_exposure.R` reads the transaction dates, the site pairs within
  1000 m in `data/processed/cross_section/{sales,rentals}/prior_to_*_site`,
  the matched events and the site group crosswalk in
  `data/processed/matched_events_annual_data/`.
- `data/processed/repeated_transactions/repeated_{sales,rentals}.parquet`
  links transactions at the same property through `repeat_id`. Each
  transaction outside this mapping counts as a separate property.
- `build_tables_pdf.py` also reads two tables from Dropbox: the February 2026
  table in `01_projects/sewage/output/tables/` and the paper's current quarter
  fixed effects table in the Overleaf `tables/` folder, which it uses as the
  template for pages 2 to 4.

## Definitions

- District is the local authority district, taken from the LSOA name.
- The twelve-month window ends on the transaction date and opens 365 days
  earlier. Only transactions from 2022 onward enter, so every window spans
  the full 365 days (sales 2022–2024, rentals 2022–2023). An overflow with
  an incomplete record in any year the window touches makes the exposure
  unknown, and the transaction drops out. This is the committed
  fixed-window rule (`scripts/R/utils/fixed_window_exposure_utils.R`) applied
  to all three radii. At 250 m it reproduces every column of
  `data/processed/cross_section/{sales,rentals}/prior_12m_to_*` for these
  transactions. It is not the capped version, where 2021 transactions use
  the time since January 2021.
- The common linear trend is `(qtr_id - 1) / 4`, measured in years from
  2021 Q1 at quarterly intervals. Both trend specifications include this
  regressor in the price equation and in the residualisation below.
- Calendar quarter and calendar month are the quarter (1 to 4) and month (1 to
  12) of the year, which capture seasonality separately from the year.
- For each cell, residualise weekly spill exposure against all included
  controls and fixed effects using exactly the observations retained by the
  price regression. The script checks that these residuals recover the
  reported spill coefficient by the Frisch–Waugh–Lovell theorem.
- The bracketed percentage divides the cell's residual sum of squares by
  that of the specification without location or time controls for the same
  radius, market, exposure window and property characteristics setting. The
  first row is measured against its own first cell and every other row
  against the first cell of the property controls only row.
  This captures both absorption and changes in sample size from singleton
  removal.
- The tooltip reports transactions, distinct properties, effective properties
  (the inverse sum of squared property shares of residual variation), and the
  minimum number of properties accounting for 80% of variation. Pool squared
  residuals over transactions at the same property before computing shares.
- Each property has an overflow within the selected radius. For the mixed-group share,
  each included location or area-by-time FE group for a transaction must
  contain both zero and positive weekly spill exposure. Sum squared residuals
  for qualifying transactions and divide by the cell total. With no spatial
  FE the restriction is vacuous and the share is 100%.
- Conley standard errors use a 1km cutoff (`spatial_vcov()`). Robust standard
  errors are HC1. All p-values use the t distribution with the degrees of
  freedom fixest attaches to each variance estimate. An area-by-time
  specification appears from the column of its own area onwards. In that
  column the redundant location fixed effect is left out of the model.
