# Upstream and downstream spill exposure under alternative fixed effects

This is a local companion to the three main upstream–downstream tables in
`slides/short_pres.tex`. The two markets share the same 52 estimable combinations
of four location columns and 15 time rows as the hedonic report. Each model
runs with and without property characteristics. The seven grids contain
1,456 regressions per exposure window. The four bin views share one regression
per specification.

The tables show the first row without property or time controls and every
other row with property controls. Blue outlines and numbers mark the five
specifications for the presentation slides, in slide order: no controls,
property controls, then property controls and MSOA effects with a linear
trend, with a linear trend and calendar-quarter effects, and with year
effects. Shading marks the last, the headline specification. The exposure window switch replaces exposure since January 2021
with exposure over the 365 days before transactions from 2022 onward.

## Rebuild

Run from the repository root. Only Python 3 and the fourteen saved JSON
files are needed to rebuild the HTML.

```sh
report=docs/reports/2026-12-15-001-upstream-downstream-fe-specifications
python3 "$report/build_page.py"
```

The generated sibling HTML is gitignored. The tables, controls and diagnostic
tooltips work offline. The equations use KaTeX from a CDN and show their TeX
source when it is unavailable.

To refresh estimates, use R 4.6.0 with the project's rv library. The reference
run used fixest 0.14.1. From the same shell, run

```sh
Rscript "$report/estimate.R"
python3 "$report/build_page.py"
```

The twelve-month grids (`results/*_12m.json`) read per-overflow exposure
from the hedonic report's gitignored `cache/` folder. Build it with that
report's `prior_12m_exposure.R` first, then run

```sh
Rscript "$report/estimate.R" 12m
```

The scripts read the price, rental, repeated-transaction and prior-to-transaction
site files under `data/processed`. They also need `spill_house_signed.csv`
and `spill_rental_signed.csv` in the `upstream_downstream/output` directory
beside the resolved data directory.
No Overleaf files or downloaded HTML are needed to estimate or render.

## Sample definitions

The sample construction follows the three upstream/downstream R scripts on
the `az/upstream-downstream` branch at Git commit `1395591`. Both ends of a
river pair must be within 250 m of the river. Positive signed distance means
the overflow is upstream. Missing weekly count or duration marks a missing
spill record. Recorded zero counts are valid. All models use complete property characteristics even when the
controls are switched off.

| Model | Straight-line limit | Along-river limit | Exposure |
|---|---|---|---|
| Nearest | 1000 m | 250, 500 or 1000 m | Closest overflow on each side, breaking river-distance ties by straight-line distance |
| Weighted | Selected limit | 250, 500 or 1000 m | Sum of weekly counts divided by each site's river distance in metres, by direction |
| Binned | 250 m | 250 m | Sums by direction in (0, 50], (50, 100], (100, 150] and (150, 250] metres |

In the twelve-month window each overflow's weekly count covers the 365 days
before the transaction, and a site's record counts as missing when any year
the window touches is incomplete. Only transactions from 2022 onward enter,
so every window spans the full year (sales 2022–2024, rentals 2022–2023).
The site pairs, distances and sample rules are otherwise the same.

The nearest sample requires both sides and drops pairs with zero distance or
missing records at either selected site. The two river distances always enter
as controls. The other models drop transactions with a missing record anywhere
within the straight-line limit, before restricting to positive river distances
with a known direction. They allow one-sided exposure and assign zero to
empty directions and bins.

## Inference and diagnostics

The difference is upstream minus downstream from the same model. Each variance
uses the full covariance matrix, including the cross term. Tests use the
method-specific t degrees of freedom. The default is Conley with a fixed 1 km
cutoff in every section, as on the slides. Daggers flag
the 48 models where fixest adjusted a non-positive-definite Conley matrix on
the reference run. They appear only when Conley is selected.

For the difference, substitute (U − D)/2 and U + D for the two exposures.
The coefficient on the first variable is the difference. All other bins,
controls and fixed effects remain in the regression. The grid computes the
equivalent residuals jointly from the demeaned design and checks that they
recover each coefficient. Each retained percentage divides the residual sum
of squares by the baseline without location or time controls, matching the
market, distance, bin, coefficient, exposure window and property controls.

Squared residuals are pooled by property through the repeat-transaction
mapping. Unmapped transactions count separately. Each spatial fixed-effect
group must contain both zero and positive exposure for the directional
mixed-group diagnostic, or both signs of U − D for the difference. Ties
count towards neither sign. Without spatial effects this share is 100%.

## Validation

The reference run matched the 12 columns of the slide tables at the time and their difference tables
for nearest at all three distances, weighted at 1000 m and all four bins.
