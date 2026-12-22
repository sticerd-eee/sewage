# Hedonic control explorer

The standalone page is `../2026-12-14-002-hedonic-control-explorer.html`. Open it directly in a modern browser. All results, equations and styles work offline. The project ignores generated HTML. The two aggregate files in `results/` and the page sources are sufficient to rebuild it. The repository holds `results/metadata.json` but not the 16.5 MB `results/grid.bin`, which the re-estimation below writes.

## Rebuild or test the page

Run from the repository root.

```sh
d=docs/reports/2026-12-14-002-hedonic-control-explorer
python3 "$d/build.py"
node "$d/test.cjs"
```

The build only uses Python's standard library. The optional test uses Playwright and local Chromium. The defaults point to the existing installations on this Mac. Set `PLAYWRIGHT_MODULE` and `CHROMIUM` to override those paths on another Mac. The browser test disables network access and checks the rendered coefficient, SE, stars, retained variation and coefficient change for each of the 958,464 display combinations. It also checks the radius selector, sample sizes, saved references, default view, hover and keyboard diagnostics, and five viewport widths.

## Re-estimate

The estimation uses R 4.6.0 with the repository's rv library and fixest 0.14.1. The batched calculation uses Apple Accelerate and clang++ from the macOS command line tools. These requirements apply only to estimation.

1. Prepare the 250 m, 500 m and 1,000 m samples and five spatial lookup tables following the [spatial report instructions](../2026-12-14-001-spatial-hedonics/REPRODUCE.md). Reuse the Sales and Rentals RDS files for each radius and the hydro, size, terrain, history and land parquet files in that report's cache. Its design helper imports the December econometric audit's common definitions. The additional monthly time index and repeat-property IDs come from the project transaction and repeated-transaction tables.
2. Keep the saved November grid JSON and the December spatial report's `results/grid.csv` and `results/coverage.csv` available for independent benchmark comparisons.
3. Run the following command from the repository root.

```sh
bash docs/reports/2026-12-14-002-hedonic-control-explorer/run.sh
```

The script processes the radii in order using two R workers per radius by default. Set `WORKERS` to change the number of concurrent workers. Each writes one local checkpoint per market and fixed-effect structure after all 768 models in the block finish. The 250 m checkpoints remain in `cache/`. The others are in `cache/500/` and `cache/1000/`. Progress is logged in `cache/<radius>-<worker>.log`. Rerunning the command resumes missing blocks and repeats validation. When changing source data, estimator code or control definitions, move the explorer's existing cache to a separate directory before starting a fresh run. The cache and all prior reports stay local. No publishing or book build is involved.

## Model design

The tables cover 52 distinct combinations of location and time controls in each market. The district-by-time rows show the district-absorbed model in the district column. Redundant cells are blank. All three spill indices use the same site links within the selected radius. Rates enter as a sum with weights 1, 2 raised to −distance/100, or 100/distance. Distances are in metres. The infrastructure block always includes the count of sites and adds the sum of weights for either distance-weighted index.

All eight groups use the definitions on the page and the spatial report's transformations. Within each radius every control and exposure choice uses the same complete-case English sample with matched flood data. Counts before fixed-effect exclusions are shown below.

| Radius | Sales | Rental listings |
|---|---:|---:|
| 250 m | 162,729 | 46,385 |
| 500 m | 510,992 | 135,140 |
| 1,000 m | 1,084,586 | 269,635 |

The November report used 166,192 sales and 46,424 listings at 250 m before the additional geographic restrictions. Changing radius changes both sample composition and the set of sites used to measure exposure. The reference stores the selected controls for the current session. Each comparison applies the current radius and exposure measure to both sets of controls. Reset returns to 250 m and clears the reference.

For each market and fixed-effect structure the estimator obtains the sample and degrees-of-freedom corrections from fixest. It removes the fixed effects from all regressors and log prices once. For each subset it solves the normal equations and projects both the residual exposure and outcome residuals. The C++ routine multiplies these vectors row by row to form scores, sums them by cluster or coordinate, and pools squared exposure residuals by property. Its Conley neighbour list is checked against the installed fixest implementation. The 1 km hard cutoff uses the package's triangular distance. The estimator uses the scalar variance before optional joint covariance repair, consistent with the December spatial report. Stars use the t distribution, with residual degrees of freedom for the Conley and HC1 errors and the number of clusters minus one for the clustered errors.

Validation reruns all 208 original models on the November samples and compares the matched estimates with 136 direct fits at 250 m and 12 each at 500 m and 1,000 m. It checks all four standard errors and property diagnostics. The 630 spatial comparisons cover three radii, both markets, three measures, seven time structures and five comparable control sets. Validation also checks every model's dimensions, numerical values, sample consistency and nested residual sums of squares. Maximum discrepancies are recorded in `results/metadata.json`.

## Aggregate data layout

The binary grid uses zero-based indexing. For each of 239,616 records the index is `(((radius_index * 3 + exposure) * 256 + mask) * 2 + market) * 52 + cell`. Radii, exposures and markets follow the order in metadata. The metadata cell numbers run from 1 to 52, so subtract one for indexing. The eight bits of the mask follow the checkbox order with property characteristics in the least significant bit.

The first region contains eight little-endian doubles per record in this order.

1. Coefficient
2. Conley SE
3. MSOA SE
4. LSOA SE
5. HC1 SE
6. Exposure residual sum of squares divided by the corresponding no-location, no-time value
7. Effective property count
8. Share of identifying variation in mixed groups

A separate region beginning at byte 64 × N contains one unsigned 32-bit property count for the 80% threshold per record. The final region at byte 68 × N stores the number of stars in four two-bit fields from least to most significant, in the same order as the standard errors. Sample sizes and property counts are shared within a fixed-effect cell and stored in metadata. No transaction-level values are distributed.
