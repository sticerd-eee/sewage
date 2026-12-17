# Spatial controls in hedonic models

Run each command from the project root. The HTML embeds aggregate estimates and has no external runtime dependencies. The repository ignores generated report HTML. Share the single file in `docs/reports`. Neither the raw inputs nor the local cache should be shared with it.

## Rebuild the page from aggregate results

```sh
d=docs/reports/2026-12-14-001-spatial-hedonics
python3 "$d/build.py"
node "$d/test.cjs"
```

The optional UI test uses the local Playwright and Chromium paths on this Mac and saves a screenshot in `cache/`. To use it on a fresh checkout, create that directory first and point the two paths at local installations.

## Inputs for a complete rerun

Use R 4.6.0 with the project's rv library. The common formula builder comes from the 13 December econometric audit. This report never writes to the older reports. Keep the 13 December diagnostics' `results/spatial.json` for the replication checks, and the 9 December public-attention report’s `cache/signed_inland_pairs.parquet` for river direction. Its `build_spatial_caches.R` constructs that file from OS Open Rivers and the site projection. Check `session.txt` for R versions. Use the same version of fixest because the fast Conley calculation calls two internal routines.

The local inputs are the project sale and listing tables, cross-section property and property–site partitions, prior characteristics, the OS Open Rivers WatercourseLink layer, the 2024 generalised UK national boundaries, active Waterbase locations in 2018, the 2016 IHDTM ASCII grids and the 11 November 2026 UK OpenStreetMap PBF. Paths appear in `sample.R`, `hydro.R`, `locations.py`, `drainage.py`, `osm.py`, `shore.R` and `mechanism.R`.

The following public downloads are version-sensitive. Verify the hashes below before replacing cached files. Retain the source edition for exact replication.

```sh
d=docs/reports/2026-12-14-001-spatial-hedonics
mkdir -p "$d/cache" "$d/results"
uv venv --python 3.12 "$d/cache/env"
py="$d/cache/env/bin/python"
uv pip install --python "$py" -r "$d/requirements.txt"
curl -fsSL 'https://environment.data.gov.uk/api/file/download?fileDataSetId=fb921496-1788-4fc2-b469-7b51e2a45553&fileName=Postcodes_Risk_Assessment_All.csv' -o "$d/cache/flood.csv"
curl -fsSL 'https://environment.data.gov.uk/api/file/download?fileDataSetId=ed73f2e8-a3c2-44db-952d-6e359c7c3987&fileName=Recorded_Flood_Outlines.gpkg.zip' -o "$d/cache/historic.zip"
curl -fsSL 'https://api.os.uk/downloads/v1/products/Terrain50/downloads?area=GB&format=ASCII+Grid+and+GML+%28Grid%29&redirect' -o "$d/cache/terrain.zip"
md5 "$d/cache/flood.csv" "$d/cache/historic.zip" "$d/cache/terrain.zip"
unzip "$d/cache/historic.zip" -d "$d/cache"
```

| File | MD5 |
|---|---|
| flood.csv | ebf8ff6b8cb24a84241fd53b449a440a |
| historic.zip | 3a6dfbfa0d21603a5c8f4c940d7b5071 |
| terrain.zip | feba9008db55cdcb5c5e5b7896e3428b |

## Estimation

```sh
set -e
Rscript "$d/sample.R"
Rscript "$d/hydro.R"
"$py" "$d/osm.py"
"$py" "$d/locations.py" land
"$py" "$d/locations.py" history
"$py" "$d/locations.py" size
"$py" "$d/terrain.py"
"$py" "$d/drainage.py"
Rscript "$d/estimate.R" Rentals,Sales 250,500,1000 eligible,shared
for script in importance stress mechanism shore flood split rings verify collect
do
  Rscript "$d/$script.R"
done
python3 "$d/build.py"
```

The cleaning step clears inherited Arrow sort metadata before joining partitioned files. It checks site counts, minimum distances, spill sums and transaction keys. Estimates use the original fixed-effect exclusions for each model, followed by demeaning and least squares on the same observations. Covariances use 1 km triangular-distance Conley scores with the fixest degrees-of-freedom adjustment. Here triangular refers to the package's distance calculation. The covariance kernel has a hard cutoff. The joint matrix for all nuisance coefficients can be indefinite. Direct checks disable its optional eigenvalue repair and compare the scalar estimates with those in the report. The joint ring tests require positive-definite ring covariance blocks.

The 50 m drainage check follows IHDTM outflow through ordinary and uphill-routed cells to a mapped river, lake or sea. Invalid codes and unresolved paths are excluded from that check. The land-cell runoff variables use cumulative catchment counts at the point, the largest land-cell count in the surrounding 3 × 3 grid, and its log divided by one plus percentage slope. They are terrain proxies only. The separate river/sea and surface-water WMS downloads and a planning-zone archive were incomplete and excluded. No point-level addresses or postcodes were sent to an external service.

## Tables

* `grid.csv` contains all seven time structures. Each record is a coefficient or contrast. The joint rings contribute multiple rows per regression. `x` is the summed weekly rate, `expw` the exponential sum, `idw` inverse distance, `floor10` capped inverse distance and `avg` the exponential mean. The eligible sample uses English records with a flood postcode match. Shared observations pass the original filters at all three radii. `se_delta` is the paired standard error of the change from base, `se_after` from matched site presence. `top1` is the top percentile's share of residual sum of squares. `eq_bound` is the maximum absolute 90% interval endpoint in percent for the IQR.
* `parts.csv` gives the exact base-to-full slope decomposition. For each added variable, multiply its full price coefficient by minus its auxiliary slope on exposure conditional on base controls. Sum within groups. Contributions sum to the coefficient change. Correlated infrastructure features can generate large offsetting allocations. `importance.csv` instead removes whole groups from the full model, with paired errors for the coefficient shifts. These changes do not add up.
* `coverage.csv` and `flood.csv` separate selection from the hazard adjustment. `stress.csv` holds the reference IQR fixed. `heterogeneity.csv` gives the 64 subgroup tests. `shore.csv` contains follow-ups chosen after seeing that screen.
* `split.csv` holds observations fixed. Let R be residual exposure after controls and P residual exposure after adding postcode effects. The orthogonal components P and R − P generate the two slopes. Their weights are their squared norms divided by R′R. For a subgroup, the other group's exposure is a nuisance regressor. The decomposition concerns the source of the covariance and does not by itself identify a causal effect.
* `bands.csv` reports joint 1 km tests and contrasts. In `mechanism.csv`, b1 and b2 refer to downstream and upstream homes for directional tests, and to 250–500 m and 0–250 m for the outer test. The hours rows use b1 only. `direct_checks.csv` contains direct feols verification. `collect.R` stops on disagreement with benchmarks and direct estimates.

The source links, data limitations, scope of multiple-testing corrections and interpretation are in the HTML. All model choices and follow-ups are exploratory.
