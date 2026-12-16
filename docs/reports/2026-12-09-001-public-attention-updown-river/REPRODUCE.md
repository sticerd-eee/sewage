# Public Attention Extensions: Upstream vs. Downstream & Distance to River

Exploratory refinements to the main-slide near–far public attention design (`did_articles_prior_extensive_trend_2014_full` and `did_attention_repeat_extensive_trend_only`), all estimated on **2014–2024 (sales)** and **2014–2023 (rentals)** with **1 km Conley standard errors** and flexible **2D location × time FE grids** (matching `2026-12-02-001-public-attention-fe-specifications`).

1. **Idea 1 (Upstream vs. Downstream Overflows):**
   - Binary `UpstreamSpill = 1` (overflow upstream of house, house downstream) vs. `0` (placebo) across `R ∈ {50, 100, 250, 500, 1000}` m (`inlandRiver` links only, lateral distance to river ≤ 250 m), under both *Nearest overflow along river* and *Exclusive direction*.
   - Pure spatial inverse river-distance weighting `W_U = sum(100 / max(r_ij, 10))` and `W_D = sum(100 / max(r_ij, 10))` at `R ∈ {250, 500, 1000}` m with formal Wald `Up − Down` tests.
   - Full 2D FE grid (62 across + 24 within specs) and annual event studies (ref = 2019, joint 2014–2018 pre-trend p-value) on every slice.
2. **Idea 2 (Near River vs. Far from River):**
   - Distance to nearest OS Open Rivers `inlandRiver` link across six bands (three contiguous, three donut) × four CSO-vicinity splits (`All England`, `CSO ≤ 2 km`, `CSO > 2 km`, `CSO > 5 km`).
   - Full 2D FE grid (62 across + 24 within specs) and annual event studies on all 24 `(band × CSO split)` combinations per market.

## Caching & Run Order

Spatial lookups are cached in gitignored `cache/` (`signed_inland_pairs.parquet`, `coord_river_cso_dist.parquet`), and each regression slice caches individually under `results/`. Reruns skip already-cached slices unless `--force` is passed.

```bash
# 1. Build spatial caches (~40 s)
Rscript docs/reports/2026-12-09-001-public-attention-updown-river/build_spatial_caches.R

# 2. Run Idea 1 slices (can run in parallel by market/mode)
Rscript docs/reports/2026-12-09-001-public-attention-updown-river/run_idea1_updown.R rentals all
Rscript docs/reports/2026-12-09-001-public-attention-updown-river/run_idea1_updown.R sales all

# 3. Run Idea 2 slices (can run in parallel by market/split)
Rscript docs/reports/2026-12-09-001-public-attention-updown-river/run_idea2_river_dist.R rentals all_splits
Rscript docs/reports/2026-12-09-001-public-attention-updown-river/run_idea2_river_dist.R sales cso_gt_2km
Rscript docs/reports/2026-12-09-001-public-attention-updown-river/run_idea2_river_dist.R sales cso_le_2km
Rscript docs/reports/2026-12-09-001-public-attention-updown-river/run_idea2_river_dist.R sales all

# 4. Build self-contained HTML report (< 1 s)
python3 docs/reports/2026-12-09-001-public-attention-updown-river/build_page.py
```
