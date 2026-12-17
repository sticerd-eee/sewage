# Hedonics under alternative fixed effects

This folder holds an updated version of the page sent to Clare in November
2026 and the accompanying quarter fixed effects PDF. The page regresses log
price on average weekly spill events from January 2021 to the transaction
date. The radius selector changes both the property sample and the overflows
included in each property's exposure. The PDF retains the 250 m specification.

## Outputs

- `../2026-11-16-001-hedonic-fe-specifications.html` is the results page. It
  shows sales and rentals estimates for every combination of location fixed
  effects (none, district, MSOA, and LSOA) and time controls. These include
  no time controls, a linear trend with or without calendar-quarter effects,
  common time fixed effects, district-by-time effects and MSOA-by-year-quarter
  effects. Switching between 250 m (default), 500 m and 1000 m preserves
  the standard error and property characteristics selections.
  Brackets give the identifying variation retained
  and each cell has a tooltip with sample size and concentration measures.
  Blue outlines and numbers mark the corresponding columns of
  `slides/tables/hedonic_count_continuous_prior_250m.tex` in the Overleaf
  slide deck. Columns 6 and 12 include LSOA, district-by-year and common
  calendar-quarter fixed effects. The HTML is gitignored.
- `../2026-11-16-001-hedonic-fe-specifications-qtr-fe-tables.pdf` has four
  pages. Page 1 is the February 2026 quarter fixed effects table, compiled
  unchanged from its original file. Pages 2 to 4 are the paper's current
  quarter fixed effects table with standard errors clustered by LSOA,
  clustered by MSOA, and heteroskedasticity-robust. It is gitignored.
- The HTML embeds `results/fe_grid.json` (250 m), `results/fe_grid_500m.json`
  and `results/fe_grid_1000m.json`. The 250 m file keeps its original name
  because other diagnostics read it. The PDF uses `results/qtr_fe_alt_se.json`
  and the LaTeX tables in `results/tables/`.

## Run order

To rebuild the HTML from saved results, run the following from the repository root.

```bash
python3 docs/reports/2026-11-16-001-hedonic-fe-specifications/build_page.py
```

To refresh the estimates first, use R 4.6.0 with the project's rv library.
Each run estimates 208 specifications. Omitting the argument runs 250 m only.

```bash
for radius in 250 500 1000; do
  Rscript docs/reports/2026-11-16-001-hedonic-fe-specifications/hedonic_fe_grid.R "$radius" || break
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
- `data/processed/repeated_transactions/repeated_{sales,rentals}.parquet`
  links transactions at the same property through `repeat_id`. Each
  transaction outside this mapping counts as a separate property.
- `build_tables_pdf.py` also reads two tables from Dropbox: the February 2026
  table in `01_projects/sewage/output/tables/` and the paper's current quarter
  fixed effects table in the Overleaf `tables/` folder, which it uses as the
  template for pages 2 to 4.

## Definitions

- District is the local authority district, taken from the LSOA name.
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
  radius, market and property characteristics setting.
  This captures both absorption and changes in sample size from singleton
  removal. The JSON also stores the within-sample ratio to total exposure
  variation as `share_var_left`.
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
