# Hedonic diagnostics, 13 December 2026

[Open the offline report](../2026-12-13-001-hedonic-diagnostics.html). The HTML embeds the aggregate estimates, charts, controls and table exports. It works in a browser with JavaScript enabled, without a network connection. The project ignores generated HTML. Only this local report directory and its sibling HTML are needed for this exercise. No deployment step is involved.

## Rebuild the page

From the repository root, using Python 3 and the saved JSON files, run

```sh
d=docs/reports/2026-12-13-001-hedonic-diagnostics
python3 "$d/build_report.py"
```

The builder checks the seven model keys and verifies baseline estimates across independent analyses. [report.html.in](report.html.in) contains the text for this dated snapshot. [report.js](report.js) draws the tables and charts. Revisit the fixed narrative, including the window summary in the JavaScript, if the data or model definitions change.

## Re-estimate

Use R 4.6.0 with the repository's rv environment and local processed data. The 250 m, 500 m and 1 km transaction files, matched events and site-year crosswalk, transaction–site files, 365-day and study-period exposures, prior characteristics, daily rainfall panel, quarterly site activity, district news panel and spatial lookups are required. The scripts use the existing [hedonic grid](../2026-11-16-001-hedonic-fe-specifications/results/fe_grid.json) for checks. If either river cache is absent, first follow the [spatial cache instructions](../2026-12-09-001-public-attention-updown-river/REPRODUCE.md).

```sh
set -e
d=docs/reports/2026-12-13-001-hedonic-diagnostics
for task in prepare time influence tails grid windows spatial shape heterogeneity
do
  Rscript "$d/$task.R"
done
python3 "$d/build_report.py"
```

Use a new R session for each script. Intermediate transaction data belong exclusively in the ignored cache. Do not share that folder. Each script replaces its own aggregate outputs. Running prepare also refreshes the six property samples. Only the single HTML file is needed to read the report.

## Checks and interpretation

- [Common models](common.R) use the previously agreed order of time controls and the project's 1 km Conley covariance. [Preparation](prepare.R) uses the recorded transaction value in the prior files. Eligibility requires complete property controls and for baseline models both spill count and duration. No winsorisation occurs here.
- [Time](time.R) checks all 14 original slopes, standard errors, sample sizes and residual sums of squares against the previous report. It verifies the covariance decomposition and agreement of two one-sided equivalence tests with inclusion of the 90% interval. [Influence](influence.R) checks that the quarter contributions sum to the fitted slope. Cross-quarter correlations in the narrative use unweighted Pearson correlations of quarterly mean x and adj.
- [Tails](tails.R) uses R's default type 7 quantiles in levels. Capped regressions verify observation identities. Removing the top 1% by partial leverage refits the complete model. [Grid](grid.R) checks observation identities and reproduces all 208 original estimates within 1e-7 before comparing them to the pooled 1% cap.
- [Windows](windows.md) documents event clipping, matched samples and future information. [Spatial models](spatial.md) detail radius-specific coverage, sites in each ring, distance weighting and joint tests. [Group comparisons](heterogeneity.md) cover the availability of rainfall through 2023, split durations, geographic definitions and adjustment for 98 comparisons.
- [Nonlinear models](shape.R) preserve ties at positive quartiles, distinguish the jump at zero from the conditional slope and test slope changes with the full Conley covariance. The baseline uses 12/24 events per week. Duration results use hours per week.
- The [appendix glossary](GLOSSARY.md) defines the report-specific comparisons. General exposure definitions follow [CONCEPTS.md](../../../CONCEPTS.md).
