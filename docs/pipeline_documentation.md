# Pipeline and Scripts Documentation

This document provides the extended documentation for the R pipeline and the main script structure in this repository. It is intended to sit behind the root `README.md`, which provides the higher-level project overview.

## Pipeline Overview

The core R workflow is organised into six ordered layers:

1. **`01_data_ingestion/`**: acquire and standardise raw EDM inputs.
2. **`02_data_cleaning/`**: clean and harmonise public and restricted source data.
3. **`03_data_enrichment/`**: build spill aggregations, rainfall joins, and dry-spill indicators.
4. **`04_feature_engineering/`**: create spatial matches and derived treatment variables.
5. **`05_data_integration/`**: link company event records to Site Groups and annual returns.
6. **`06_analysis_datasets/`**: assemble the final cross-sections and panels used in estimation.

The main analysis scripts live separately in `scripts/R/09_analysis/`, while validation notebooks and targeted checks live in `scripts/R/testing/`.

## Main Pipeline Scripts

### 01_data_ingestion

- `edm_individ_data_standardisation.R`: standardises historical EDM archive files.
- `fetch_edm_api_data_2024_onwards.R`: downloads timestamped EDM API snapshots for the live England-only feed.
- `scripts/python/01_data_ingestion/download_lexis_nexis_candidate_articles.py`: downloads the LexisNexis Candidate Articles as ZIPs of Word files into `data/raw/lexis_nexis/candidate_articles/`, 2,500 articles per person per day. The run guide is `docs/lexis_nexis_candidate_articles_download.md`.

### 02_data_cleaning

- `clean_consented_discharges_database.R`: cleans the consented discharges database.
- `clean_lr_house_price_data.R`: cleans the 1995–2024 Land Registry Price Paid
  history from an explicit year-to-source manifest, assigns content-stable
  string `house_id` values, and writes paired long-run and 2021–2024
  study-window candidates. The study window is always a
  pure filter of the long-run table from the same run.
- `clean_zoopla_data.R`: cleans safeguarded 2014–2023 Zoopla rental data,
  removes exact duplicates, assigns content-stable string `rental_id` values,
  and writes paired long-run and 2021–2023 study-window candidates. The study
  window is always a pure filter of the long-run table from the same run.
- `combine_annual_return_data.R`: combines annual return workbooks.
- `convert_individ_raw_data_to_rdata.R`: converts historical EDM files into parquet outputs.
- `process_edm_api_json_to_parquet_2024_onwards.R`: processes raw API snapshots into parquet outputs.
- `combine_individ_edm_data.R` writes the 2021–2024 company records to `data/processed/spills/spill_events.parquet`. This is the event input for the study.
- `combine_api_edm_data_2024_onwards.R` writes API records from 2024 onwards to `data/processed/spills/spill_events_api.parquet`. Keep this feed separate because the company files already cover 2024.
- `clean_rainfall_data.R`: prepares rainfall inputs and site-grid lookup files.
- `clean_lexis_nexis.R`: converts the LexisNexis search_1 DOCX exports (one article per file, in `data/raw/lexis_nexis/search_1_zip/`) to `article_corpus.parquet`, keyed by the DOCX filename (`file`). It writes `monthly_search_hits.parquet`, keyed by `month_id`, with one row per occupied month. Its `article_count` includes every search hit and feeds the descriptive figure and `05_news` analyses. Sources the helper `scripts/R/utils/nexis_docx_conversion.R`, which is not run standalone.

### 03_data_enrichment

- `classify_lexis_nexis_articles.R` classifies articles in a named model run. `combine_lexis_nexis_classifications.R` combines three runs into article labels and monthly coverage counts.
- `extract_lexis_nexis_events.R` extracts events and place mentions from covered articles. `adjudicate_lexis_nexis_extractions.R` reconciles three named extraction runs or rebuilds a saved decision run offline. See [LexisNexis coverage and event extraction](#lexisnexis-coverage-and-event-extraction).
- Geographic matching, candidate retrieval, review and export use the same adjudicated article and event keys. Follow the [matching](#match-place-mentions-and-build-the-geographic-review-queue) and [location review](#review-and-export-event-locations) instructions in order.
- `aggregate_spill_stats.R`: reads the matched event feed and Site Group-year crosswalk,
  applies the Environment Agency 12/24 counting method at Site Group grain, and writes
  `site_group_spills_yearly.parquet`, `site_group_spills_monthly.parquet`, and `site_group_spills_quarterly.parquet` under
  `data/processed/spills/`. Monthly and quarterly outputs retain both
  explicit calendar columns and the stable `month_id` / `qtr_id` keys.
- `create_annual_return_lookup.R`: constructs cross-year site lookup tables. The orchestration lives in the numbered script; graph resolution, conflict audits, and the optional (off-by-default) random-forest matching live in `scripts/R/utils/annual_return_lookup_{graph_utils,audit_utils,rf_matching}.R`. The canonical files live under `data/processed/sites/`. The edges, audits, and diagnostics live in its `annual_return_lookup_audit/` subfolder.
  - `annual_return_lookup.parquet` / `annual_return_lookup.xlsx`: canonical cross-year lookup (one row per canonical site).
  - `annual_return_lookup_edges.parquet`: kept match edges behind the lookup.
  - Pre-resolution conflict audit (refreshed every run, zero-row when clean): `annual_return_lookup_conflict_summary.parquet`, `annual_return_lookup_conflict_records.parquet`, `annual_return_lookup_conflict_edges.parquet`, `annual_return_lookup_resolution_kept_edges.parquet`, `annual_return_lookup_resolution_dropped_edges.parquet`, `annual_return_lookup_conflicts.xlsx`.
  - Post-resolution diagnostics (`annual_return_lookup_post_resolution_*.parquet`, `annual_return_lookup_post_resolution_conflicts.xlsx`): written only when the final same-year safety net trips; a healthy run deletes any stale copies, so their absence is the expected state.
- `create_unique_spill_sites.R`: builds one row per Canonical Spill Site in the Annual Return Lookup, keyed by `site_id_canonical`. The repeated `site_id` column records Site Group membership; availability, location, operation, closure, and commissioning fields remain canonical metadata.
- `build_site_group_characteristics.R`: publishes
  `data/processed/sites/site_group_characteristics.parquet`,
  keyed uniquely by Site Group `site_id`. It combines 2021–2024 bathing- and
  shellfish-designation histories with continuous Site Coast Distance. The
  coastline is the dissolved England, Wales, and Scotland boundary from the
  ONS December 2024 Countries BGC product (EPSG:27700), licensed under the Open
  Government Licence v3.0; contains OS data © Crown copyright and database
  right 2024. `distance_to_coast_m` measures the nearest Mean High Water tidal
  line—including tidal reaches of rivers such as the Thames and Severn. It is
  neither distance to open sea nor a receiving-water classification.
- `aggregate_rainfall_stats.R`: writes yearly, monthly, and quarterly Site Group totals in `data/processed/rainfall/`. Only the yearly series also retains a compatibility copy, `spill_blocks_rainfall_yr.parquet`.
- `identify_dry_spills.R`: identifies dry spills using spill and rainfall information.
- `aggregate_dry_spill_stats.R`: integrates dry-spill metrics into the main aggregation outputs.
- `aggregate_daily_spill_rainfall.R`: constructs a balanced site-day spill and rainfall panel.

### 04_feature_engineering

- `match_lexis_nexis_articles_to_districts.R` writes one row per qualifying article and English May 2025 district, retaining the mentions and features behind the assignment.
- `site_house_sale_match.R`: spatially matches house sales to the unique Site Group projection using a configurable radius (currently 10 km) and writes `n_site_groups` as the nearby-group count.
- `site_rental_match.R`: spatially matches rental listings to the unique Site Group projection using a configurable radius (currently 10 km) and writes `n_site_groups` as the nearby-group count.
- `compute_spill_stats.R`: builds enhanced spill statistics and treatment indicators.
- `site_nearest_long_run_match.R`: matches every distinct property coordinate in the long-run sales and rental histories to its nearest usable Site Group and writes `data/processed/proximity/coordinate_nearest_site_group_long_run.parquet`, keyed on the coordinate pair. It feeds `05_news/did_attention_repeat_extensive.R`.

### 05_data_integration

- `merge_individ_annual_location.R`: links spill events to Site Groups and annual-return evidence through the Site Group Register. Outputs under `data/processed/spills/matched_events/`: `site_group_crosswalk.parquet` (one row per Site Group, year, and company), `spill_events_matched.parquet` (pure event grain), `spill_events_unmatched.parquet` (reason-coded), `annual_returns_unmatched.parquet`, and `near_miss_report.parquet`. The crosswalk retains membership, annual status, group spill totals, representative location, and event-match evidence; canonical commissioning and operation metadata are deliberately excluded. Manual match decisions live in `data/processed/spills/matched_events_manual_overrides.csv`.

### 06_analysis_datasets

Stage 06 writes to `data/processed/analysis_datasets/`, except for `data/processed/lexis_nexis/district_month.parquet` and the two Model Location files in `data/processed/model_estimation/`, `msoa_spill_exposure.csv` and `msoa_characteristics.csv`. Stages 01 to 05 must never read these outputs. The [dataset manifest](dataset_manifest.tsv) identifies each producer.

- `build_lexis_nexis_district_month.R` combines district assignments with national classified coverage to build the monthly panel used by the local repeat-property regression.
- `house_site_spills.R` and `rental_site_spills.R`: publish the unmasked measurement layer — one row per eligible transaction × nearby Site Group within the maximum radius, carrying the window-clipped spill hours, the 12/24-rule spill count, the pair distance, and the four atomic evidence flags, with no missingness masking. The published prior-exposure datasets are derivations over these tables; the tables publish through the staged gate but stay off the public enumerated list, with their schemas pinned in `test_prior_exposure_contracts.R`.
- `cross_section_sales.R` and `cross_section_rental.R`: publish the fixed-window `study_period` sales (2021–2024) and rental (2021–2023) cross-sections from matched individual EDM events at 250, 500, and 1,000 m. Events are clipped to the window and spill counts recomputed under the 12/24 rule, the same measurement the prior-to-transaction builders use. They retain every source transaction and distinguish eligible zero exposure, unknown annual evidence, and spatial ineligibility.
- `cross_section_sales_ea.R` and `cross_section_rental_ea.R`: publish the same cross-sections to `study_period_ea` from EA annual-return evidence instead. Both families share one pipeline in `cross_section_study_period_utils.R` and one missingness rule, so their outputs differ only in the exposure numbers; `scripts/R/testing/verify_study_period_exposure_sources.R` reports the difference.
- `cross_section_prior_to_sale.R` and `cross_section_prior_to_rental.R`: build prior-to-transaction exposure at property-radius grain. This remains a separate estimand from the fixed-period product, now differing from it only in window.
- `cross_section_prior_12m_to_sale.R` and `cross_section_prior_12m_to_rental.R`: build the twelve-month Fixed-Window Spill Exposure at 250, 500, and 1,000 m, for transactions with a Site Group within each radius. They also publish the property–overflow pairs behind it to `cross_section/sales/prior_12_months_to_sale_site_group_pairs/` and `cross_section/rentals/prior_12_months_to_rental_site_group_pairs/`, partitioned on `radius`, for the upstream/downstream tables.
- `build_prior_characteristics.R`: reads the closed prior-to-transaction
  products and existing property–Site Group lookups without rebuilding either.
  It publishes joinable Hive-partitioned companions keyed by transaction ID and
  `radius` at
  `data/processed/analysis_datasets/cross_section/sales/prior_characteristics/` (`house_id`) and
  `data/processed/analysis_datasets/cross_section/rentals/prior_characteristics/` (`rental_id`).
  These companions contain nearby-Site-Group coast ranges, designation
  summaries, and market/radius/measure-specific spill-intensity bands. Their
  cutoffs and reconciliation counts are keyed by `market`, `radius`, and
  `measure` in
  `data/processed/analysis_datasets/cross_section/prior_intensity_cutoffs.parquet`. The companion
  boundary keeps the existing prior-exposure schemas and paths unchanged.
- `house_spill_prior_to_sale.R` and `rental_spill_prior_to_rental.R`: build sale- and rental-spill prior-exposure datasets from raw matched events.
- `site_panel_sales.R` and `site_panel_rental.R`: build site-level panels.
- `house_panel_within_radius.R` and `rental_panel_within_radius.R`: build within-radius property panels.
- `sale_panel_exp.R` and `rental_panel_exp.R`: export the general panel datasets.
- `grid_long_difference_sales.R` and `grid_long_difference_rentals.R`: build grid-level long-difference datasets at 250, 500, and 1,000 m, partitioned on `radius`, at `data/processed/analysis_datasets/long_difference/sales_grid_yearly/` and `data/processed/analysis_datasets/long_difference/rentals_grid_yearly/`.
- `msoa_spill_exposure.R`: builds one row per Model Location (2011 MSOA in the structural model) at `data/processed/model_estimation/msoa_spill_exposure.csv`. It holds Model-Location Spill Exposure at 250, 500 and 1,000 m under Known-Years Averaging, its missing-evidence variants, the matching counts of nearby Site Groups, and Area Spill Density. Besides pipeline outputs it reads Census 2021 postcode resident counts (`data/raw/census/postcode_estimates_2021/pcd_p001.csv`, Nomis table P001), the ONS postcode directory (`data/raw/geography/uk_postcodes/2602_uk_postcodes.csv`) and the 2011 MSOA boundaries (`data/raw/shapefiles/MSOA_shapefile_2011/`). It keeps small-user postcodes only, so residents of large-user postcodes, such as some colleges and campuses, are not counted. It takes the list of Model Locations from `data/processed/model_estimation/PW_centroids_MSOA_2011_tidy.csv`. An optional first argument names a different output folder.
- `msoa_characteristics.R`: builds one row per Model Location at `data/processed/model_estimation/msoa_characteristics.csv`, with its district, land area, population-weighted centre, distance to the nearest named river and to the coast, elevation, and 2011 Census shares of household spaces by accommodation type (`data/raw/census/accommodation_type_2011/ks401ew_msoa_2011.csv`, Nomis table KS401EW for 2011 MSOAs). District and land area come from `data/raw/model_estimation/SAM_MSOA_DEC_2011_EW.csv`, the coast from `data/raw/shapefiles/UK_Nations/`, and rivers and elevation from `data/raw/rivers/`. It reads no spill data. An optional first argument names a different output folder.
- `repeat_sales.R` and `repeat_rentals.R`: thin market-specific entries over
  `scripts/R/utils/repeat_transactions_utils.R`. They build deterministic
  transaction-to-`repeat_id` mappings from the long-run cleaned supersets and
  publish large-group, extreme-price-ratio, and same-day review tables. Two
  transactions sharing an address and a date contradict each other, so every
  conflicting row is excluded from the mapping and routed to the same-day
  review; `repeat_count` is counted only over the survivors. The manifest
  reports address-key completeness (`key_coverage`, `keyed_count`) separately
  from same-day exclusion (`same_day_excluded_count`, `mapped_count`), because
  the two measure different data-quality failures and carry different floors.
  Persisted `repeat_count` is defined over the full long-run input; consumers
  that filter the date window must regroup after filtering. Both entries publish
  their own outputs: each run stages `*_candidate.parquet` files and, once its
  checks pass, promotes all four onto the canonical paths, so a successful run
  leaves the live datasets current with no manual move. A failed run promotes
  nothing and leaves the previous generation in place, which is also the only
  copy of it — publication keeps no backup.

## LexisNexis coverage and event extraction

### Run on a selected corpus

Run from a private project copy with R 4.6.0 and the rv library loaded. Give it
its own writable `data/processed/lexis_nexis/`, `output/` and run destinations.
The cleaner reads private DOCX ZIPs from `data/raw/lexis_nexis/search_1_zip/`.
Run `Rscript scripts/R/02_data_cleaning/clean_lexis_nexis.R` to import them. Set
`data` to the directory containing `article_corpus.parquet` and
`monthly_search_hits.parquet` from `clean_lexis_nexis.R`.
The fresh model steps require an authenticated CLI and the private extraction
examples. Set `LEXIS_NEXIS_EXTRACTION_EXAMPLES` to the examples you intend to use.

```sh
set -e
stage=scripts/R/03_data_enrichment
data=data/processed/lexis_nexis
corpus="$data/article_corpus.parquet"
months="$data/monthly_search_hits.parquet"
runs="$data/llm_runs"
coverage="$data/coverage/study_a"
judgments="$data/adjudications"
export LEXIS_NEXIS_EXTRACTION_EXAMPLES="$data/extraction_examples.md"

for i in 1 2 3; do
  Rscript "$stage/classify_lexis_nexis_articles.R" --sample=all \
    --run-id="study_a_vote_$i" --seed="$i" --tool=claude --model=claude-opus-5-5 \
    --corpus="$corpus" --runs-dir="$runs"
done
Rscript "$stage/combine_lexis_nexis_classifications.R" \
  --source-runs=study_a_vote_1,study_a_vote_2,study_a_vote_3 \
  --runs-dir="$runs" --corpus="$corpus" --monthly="$months" --output-dir="$coverage"

labels="$coverage/article_coverage_labels.parquet"
for i in 1 2 3; do
  Rscript "$stage/extract_lexis_nexis_events.R" \
    --run-id="study_a_extract_$i" --seed="$i" --tool=codex --model=gpt-6-astra \
    --corpus="$corpus" --labels="$labels" --runs-dir="$runs"
done
Rscript "$stage/adjudicate_lexis_nexis_extractions.R" --mode=fresh \
  --run-id=study_a_decisions --seed=4 --model=gpt-6-astra --effort=medium \
  --source-runs=study_a_extract_1,study_a_extract_2,study_a_extract_3 \
  --corpus="$corpus" --labels="$labels" --runs-dir="$runs" --output-root="$judgments"
```

Each classification or extraction run can use its own `--tool=claude|codex`
and a model supported by that CLI. The example uses repeated runs of one model
within each stage. `combine_lexis_nexis_classifications.R` assigns each coverage
label and pathway by a two-of-three majority, then takes the reason and quote
from the first listed run matching both final labels. It checks every occupied
month's total against `monthly_search_hits.parquet` before writing the labels,
monthly counts and `run_info.json` into an unused directory.

The extractor and the adjudicator read the labels file named in `--labels` and
have no default. `benchmark_lexis_nexis_coverage.py` reads
`article_coverage_labels.parquet` from its data directory, so copy the file
there by hand from the coverage directory you choose.

`adjudicate_lexis_nexis_extractions.R` uses exactly three named extraction runs
over the same covered article IDs.
When all three agree on event and place content and at least one supplies valid
verbatim evidence, the first qualifying run supplies the accepted record.
Other articles go to the separately selected Codex adjudication model. Each
model run keeps its settings, upstream inputs and cached responses beside its
tables. Repeat the same command to resume an interrupted model run. Give
different inputs or model settings a new run ID. The worker count, the time-out
and the adjudicator's token ceiling may change between resumes. Do not start
the same run ID in two sessions at once. If that happens, stop both and resume
once.

The informal-area and shared-name examples in the public rules use fictional
places. Completed adjudications replay with the instructions saved in the
decision run. To resume an unfinished older model run, use a separate private
copy of the code and prompts from that run. Restore its exact `extraction.md`
and `adjudication_extraction_definitions.md` under `scripts/prompts/lexis_nexis/`,
select its original private worked examples, and repeat the original command.
Both stages check the prompt digest when resuming.

### Rebuild saved decisions offline

Select a complete saved decision run and an unused output name. Replay reads
its ordered extraction run IDs, selected articles, seed, model, instructions,
candidate mappings and decisions. It checks the source tables, article text,
evidence and provenance before writing the rebuilt tables. The source path,
model, manifest digest and decision-cache digest are in `replay_info.json`.

```sh
Rscript "$stage/adjudicate_lexis_nexis_extractions.R" --mode=replay \
  --decision-run="$judgments/study_a_decisions" --run-id=study_a_rebuilt \
  --corpus="$corpus" --labels="$labels" --runs-dir="$runs" --output-root="$judgments"
```

For geographic matching, select the directory of the desired adjudication
or offline rebuild as the input. All four tables below come from that directory.

| Table | Unique key | Content |
|---|---|---|
| `article_status.parquet` | `article_id` | Every selected article, including pending review or errors |
| `extractions.parquet` | `article_id` | Accepted articles, including those with zero events |
| `events.parquet` | `article_id, event_index` | Events linked to the accepted article |
| `mentions.parquet` | `article_id, event_index, mention_index` | Places linked to their event |

`provenance.json` links each accepted event and mention to the candidate records.
The originating decision run holds the per-article candidate-to-source mappings
in `mappings/`. Flagged proposals stay in `proposed/` pending review.

### Match place mentions and build the geographic review queue

Select a private adjudication, its corpus and unused output directories. The
matcher reads the geographic sources listed in
`scripts/config/lexis_nexis_geographic_sources.csv`. Use `--reference-root` to
point to a project directory containing those assets. Where the adjudication
recorded a corpus digest, the corpus must match it.

```sh
Rscript "$stage/match_lexis_nexis_place_mentions.R" \
  --adjudication-dir="$judgments/study_a_rebuilt" --corpus="$corpus" \
  --output-dir="$data/geographic_matches/study_a"

Rscript "$stage/find_lexis_nexis_location_candidates.R" \
  --match-dir="$data/geographic_matches/study_a" --mode=replay \
  --response-dir="$data/saved_provider_responses" --output-dir="$data/location_search/study_a"
```

The mention decision carries its article, event and adjudication run, which is
the name of the adjudication directory. Reference geometry describes the
identified feature. Each stage records its inputs in `run_info.json`.

| Matching table | Key | Contents |
|---|---|---|
| `mention_resolution.parquet` | `mention_id` | Status and reason for every place mention |
| `resolved_places.parquet` | `mention_id, entity_id` | Accepted identities |
| `candidate_places.parquet` | `mention_id, component_index, entity_id` | Register identities considered, with the reason each was accepted or rejected |
| `retrieved_reference_records.parquet` | `entity_id` | Register record for each candidate identity |
| `reference_geometry_index.parquet` | `geometry_id` | Candidate geometries held in `reference_places.gpkg` |
| `retrieval_keys.parquet`, `retrieval_registry.parquet` | | Register names and identities read by the candidate search |

| Retrieval table | Key | Contents |
|---|---|---|
| `location_queries.parquet` | `query_id` | Distinct normalized name and place type, with provider eligibility |
| `location_candidates.parquet` | `query_id, provider, candidate_id` | Unreviewed local identities, OSM objects and EA permit versions |
| `location_review_queue.parquet` | `article_id` | Articles with unresolved mentions, including articles with zero candidates |
| `location_query_mentions.parquet` | `mention_id` | Each queued mention, its parent article and event, direct status and optional query ID |
| `location_search_outcomes.parquet` | `query_id, provider` | Hit counts, skipped queries, errors and result limits |
| `location_search_receipts.parquet` | `query_id, provider, page` | Request URL, relative path of the saved response and HTTP status |

For a fresh retrieval, choose a new output directory, pass `--mode=fresh` and
omit `--response-dir`. Eligible searches send the normalized place label or asset
name to the provider. Responses are saved beside the output in
`<output-dir>.responses/`. Repeating an interrupted run reuses its saved
responses and asks again for those that failed. An HTTP 403 or 429 stops the run.
OSM returns up to five records per search. EA returns up to three pages of 1,000
records. A capped query or a provider error stays visible alongside the
candidates already retrieved.

### Review and export event locations

Several stages write logs to `output/log/` even when an output directory is
supplied. Keep the corpus, completed workbook, provider responses and model
decisions in private storage. From the preceding
matching example, use the same labels, match and search. The saved location
run must be compatible with that queue, corpus, prompt and schema.

```sh
match="$data/geographic_matches/study_a"
search="$data/location_search/study_a"
saved=${LN_SAVED_LOCATION_RUN:?Set the directory of the compatible saved location run}
locations="$data/location_resolution_runs"
products="$data/products/study_a"
Rscript "$stage/resolve_lexis_nexis_place_mentions.R" --mode=replay \
  --run-id=study_a_replay --runs-dir="$locations" --match-dir="$match" \
  --search-dir="$search" --reuse-dir="$saved"
Rscript "$stage/build_lexis_nexis_location_data.R" \
  --run-dir="$locations/study_a_replay" --output-dir="$products/geography"
```

If you already have a complete selected decision run, pass it directly to the
exporter. It reads its recorded match and search directories, cached provider
responses and any ancestor import receipts. Preserve the referenced paths when
moving a run. Keep any private mention-level reuse review with its run and pass
it to the resolver with `--reuse-review` when rebuilding those decisions.

For fresh location decisions use `--mode=fresh`, a new run ID,
`--article-ids=FILE` (one queued article ID per line), `--model` and `--effort`.
Select the entire queue to create a complete run, or supply a compatible
`--reuse-dir` for the remaining articles. The exporter can use a saved
Gazetteer cache. `--fetch-imports=true` requests a new download. The default
export runs offline.

Inspect `mention_decisions.parquet` by `mention_id` for identity, evidence that
the event happened there, and geographic scope. Follow `reference_links` from
that mention to `reference_entities` and the GeoPackage via `entity_id`.
`reference_geometry_index` describes the mapped features, `context_links` pairs
unresolved mentions with located siblings, and `event_locations` summarises
events that have mentions. The export's `run_info.json` names its upstream runs.

### Build the figures, district panel and local regression

Set `geo_data` to a private data root containing
`processed/spills/site_group_spills_yearly.parquet` and
`processed/spills/matched_events/site_group_crosswalk.parquet`. Set
`LN_LAD_BOUNDARY` if the complete May 2025 UK BGC shapefile is held separately. Start with
the selected export and its coverage labels. The dates below are for the
1989–July 2026 corpus. Set the funnel's date range and period breaks for other
corpora. The district maps have fixed 2021–24 and 2014–24 comparison windows.

```sh
geo_data=${LN_MAP_DATA:?Set the private data root for spill inputs}
lad=${LN_LAD_BOUNDARY:-"$geo_data/raw/shapefiles/local_authorities_uk_bgc/LAD_MAY_2025_UK_BGC_V2.shp"}
pairs="$products/article_districts.parquet"
figures="$products/figures"
plots=scripts/R/09_analysis/01_descriptive
Rscript "$plots/lexis_nexis_article_funnel.R" --labels="$labels" \
  --export-dir="$products/geography" --output-dir="$figures" \
  --first-year=1989 --last-month=2026-07 --period-starts=2021,2025
Rscript scripts/R/04_feature_engineering/match_lexis_nexis_articles_to_districts.R \
  --export-dir="$products/geography" --districts="$lad" --output="$pairs"
Rscript "$plots/lexis_nexis_district_maps.R" --labels="$labels" \
  --assignments="$pairs" --districts="$lad" --data-dir="$geo_data" --output-dir="$figures"
Rscript scripts/R/06_analysis_datasets/build_lexis_nexis_district_month.R \
  --labels="$labels" --assignments="$pairs" --districts="$lad" \
  --output="$data/district_month.parquet"
```

The two funnel PDFs count distinct articles. The three map PDFs show articles
per district and average annual spill counts. The map script prints Spearman
correlations for raw counts, counts adjusted for land area, and spills per
observed overflow. The district Parquet contains nested mention evidence for
each `article_id, LAD25CD` pair and stores the source export metadata and
boundary filename. A London-wide mention supplies no district.

The panel has one row per English `LAD25CD, month` from the first through the
last classified month, including quiet months. `own_count` and `national_count`
are monthly flows. `own` and `elsewhere` are month-end log cumulative stocks.
National coverage includes covered articles without a district. Keep the chosen
label file, assignments, boundary version and build command with the panel.

The local regression reads `data/processed/lexis_nexis/district_month.parquet`
in the project where it runs. Use a separate private project data layout for
each candidate. Provide the two long-run property histories in `transactions/`, the sales and
rentals repeat-ID mappings in `analysis_datasets/repeat_transactions/`, and
`proximity/coordinate_nearest_site_group_long_run.parquet` under
`data/processed/`. It also reads `data/raw/geography/uk_postcodes/2602_uk_postcodes.csv`
and `Documents/LSOA (2011) names and codes UK as at 12_12.csv` under that same
postcode directory. Run the analysis with the output redirection used for
other news tables:

```sh
Rscript scripts/R/09_analysis/run_tools/run_redirected.R \
  local_coverage_study_a scripts/R/09_analysis/05_news/did_attention_repeat_local_coverage.R main
```

Read `temp/analysis_runs/local_coverage_study_a/tables/ln_own_elsewhere_within.tex`.
Each transaction takes the stocks at the end of the preceding quarter. The
selected model uses property and year fixed effects, a linear time trend, a
Near trend, and 1 km Conley standard errors. The serial analysis runner
includes the local table once the panel and property inputs are installed, as
does the parallel public-attention job list.

To run the local paper regression, provide the selected district-month panel,
the postcode and LSOA lookup files, and the transaction, repeat-property and
nearest-site inputs described above. To rebuild the panel, retain the selected
article–district assignments and classified articles. To recreate the assignments,
retain the selected geography export, boundaries and reference layers. Replaying
the location decisions also requires the saved run, its ancestors, matching and
search inputs, and Gazetteer import cache. Keep those files together in durable
private project storage with their manifests and checksums.

The [exploratory analysis guide](../scripts/R/testing/lexis_nexis/README.md)
covers further regressions of the near-far price gap on local coverage.

### Reproduce the classifier appendix

In an isolated `data/processed/lexis_nexis/`, provide the selected corpus, the
saved original `hand_labels.parquet`, `llm_runs/v2_hand_run1` and `v2_hand_run2`,
the completed `hand_label_review_v2.xlsx` with its selection Parquet, and
`hand_label_checks_v3.csv`. The two R builders write the blank workbook in
`review_template/` and the revised reference in `hand_labels_v3.parquet`.
For the October comparison the saved original labels are the earliest verified
starting point. For offline scoring, put the selected coverage labels beside
the revised reference and copy the three saved held-out prediction Parquets
into a new private scoring directory.

```sh
Rscript "$stage/build_lexis_nexis_review_workbook.R"
Rscript "$stage/build_lexis_nexis_hand_labels.R"
python scripts/python/09_analysis/benchmark_lexis_nexis_coverage.py score \
  --data-dir="$data" --run-dir="${LN_SCORE_DIR:?Set the private prediction directory}"
```

The resulting `classifier_benchmark.csv` gives full-sample and reviewed-subset
scores. The original October row-level supervised predictions are unavailable.

### Reproduce the October classification and adjudication

Use the original `search1_articles.parquet` beside the private October `llm_runs`
directory. Its exact bytes match the corpus digest in the historical model manifests.
Use the current `monthly_search_hits.parquet` and choose an unused directory
for candidates.

```sh
stage=scripts/R/03_data_enrichment
data=data/processed/lexis_nexis
archive=/path/to/private/october/llm_runs
reference_data=$(dirname "$archive")
corpus="$reference_data/search1_articles.parquet"
candidate="$data/checkpoints/october_rebuild"
decision=adj_full_astra_medium_20261019_batch5_workers4

Rscript "$stage/combine_lexis_nexis_classifications.R" \
  --source-runs=v3_full_opus_run1,v3_full_opus_run2,v3_full_astra_run1 \
  --runs-dir="$archive" --corpus="$corpus" \
  --monthly="$data/monthly_search_hits.parquet" --output-dir="$candidate/coverage"
Rscript "$stage/adjudicate_lexis_nexis_extractions.R" --mode=replay \
  --decision-run="$archive/$decision" --run-id=october_2026 \
  --runs-dir="$archive" --corpus="$corpus" \
  --labels="$candidate/coverage/article_coverage_labels.parquet" \
  --output-root="$candidate/adjudications"
```

The archive's extraction priority is `ext_full_codex_run1`, `ext_full_fable_run1`,
`ext_full_opus_run1`. Its middle input contains 985 articles from Fable batches
1–197 and 149 from `ext_full_fable_fill_astra` for unfinished batches 198–227.
The merged rows retain `source_run`. Use that saved merged export and the
corrected decision for one article in `raw/`. The decision run retains the
earlier records under `manual_corrections/`.

Check the saved source digests and compare the linked tables with the private
reference before using this rebuild. The expected coverage count is 1,134 of
1,399 articles. Run this comparison from the same shell.

```sh
Rscript - "$candidate" "$archive/$decision" "$reference_data" "$data" <<'RS'
args <- commandArgs(trailingOnly = TRUE)
coverage <- file.path(args[1], "coverage")
rebuilt <- file.path(args[1], "adjudications", "october_2026")
votes <- jsonlite::read_json(file.path(coverage, "run_info.json"))
decisions <- jsonlite::read_json(file.path(rebuilt, "replay_info.json"))
read_table <- function(dir, name) arrow::read_parquet(file.path(dir, paste0(name, ".parquet")))
labels <- read_table(coverage, "article_coverage_labels")
u2 <- file.path(args[4], "article_corpus.parquet")
stopifnot(nrow(labels) == 1399L, sum(labels$sewage_pollution_coverage) == 1134L,
  votes$corpus_sha256 == "d00b0a5b9052ac0be3bdabcf7d919fb6339d88ce54a12a6d016de0c853c2cbbb",
  unname(tools::sha256sum(u2)) == "642ff383069af420e369b6f7b23e8653d5fd7781bb8458cd17d0cbd8eae68dea",
  identical(arrow::read_parquet(u2), read_table(args[3], "search1_articles")),
  identical(labels, read_table(args[3], "search1_articles_classified")),
  identical(read_table(coverage, "monthly_coverage_counts"), read_table(args[3], "search1_monthly_coverage")),
  identical(vapply(votes$source_runs, `[[`, character(1), "sha256"), c(
    "b6d9e2c3bbd4e74534d52e0ef82429dd985046986cc9efd3a9dcc666b0427cd4",
    "6545f5280bef923cb638aab62212016a74bf8190bdfdf637c2cca3d2d9b3f32d",
    "7f28a9499df75398272ed49c780418da47f061124b96fbdeb87e4e20c13c6e32")),
  decisions$manifest_sha256 == "12a05328dbdeaeee3c4ffbd4cb9b0d38b2895ceb08caa2d0bc089488e0cbcbf5",
  decisions$decision_cache_sha256 == "1e9bfd16a7f220a5893492a08f5dc0c29e11ae72af7e296139b930edabf6d5a4")
for (name in c("article_status", "extractions", "events", "mentions", "routing", "votes", "split_diagnostics")) {
  stopifnot(identical(read_table(rebuilt, name), read_table(args[2], name)))
}
RS
```

## Analysis Scripts

The `scripts/R/09_analysis/` folder contains the main descriptive, hedonic, repeat-sales, long-difference, news, upstream/downstream, and dry-spill analysis scripts. These are organised by empirical approach rather than by pipeline layer. The upstream/downstream scripts read signed river distances from `spill_house_signed.csv` and `spill_rental_signed.csv` in `data/processed/upstream_downstream/`.

### Analysis runner

From the repository root, use R 4.6.0 with the `rv` project library activated
by `.Rprofile`. The runner invokes plain `Rscript`; do not add `--vanilla`
or install packages at runtime.

```bash
bash scripts/R/09_analysis/run_all_analysis.sh --dry-run
bash scripts/R/09_analysis/run_all_analysis.sh
```

`--dry-run` prints the active script order and checks that each script exists.
The default run stops at the first failure; `--keep-going` continues and returns
a nonzero status if any script fails. Data ingestion and dataset construction
are separate prerequisites. `scripts/python/utils/convert_paper_tables_to_beamer.py`
turns the script tables into slide tables. The three Local Salience entry points run immediately
after their parents, in this relative order (other analyses run between them):

| Parent, relative to `scripts/R/09_analysis/` | Immediately following script |
|---|---|
| `02_hedonic/hedonic_continuous_prior.R` | `02_hedonic/hedonic_continuous_prior_salience.R` |
| `05_news/did_trends_prior.R` and `05_news/did_articles_prior.R` | `05_news/did_attention_prior_salience.R` |
| `05_news/did_trends_prior_extensive.R` and `05_news/did_articles_prior_extensive.R` | `05_news/did_attention_prior_extensive_salience.R` |

Each salience script also runs directly with `Rscript` from the root.
The main runner estimates only the selected paper groups. The executable report
owns historical reproductions and exploratory variants.

### Heterogeneity by Local Salience

The paper uses **overlapping Salience Groups**, as confirmed in the
[refactor plan](plans/2026-09-03-001-refactor-salience-report-and-paper-scripts-plan.md)
and defined in [CONCEPTS.md](../CONCEPTS.md):

- **All Bathing:** positive reported bathing-water association in any year 2021–2024, coastal or inland.
- **All Coastal:** site coast distance at most 2 km, including bathing locations.
- **All Inland:** site coast distance above 2 km, including bathing locations.

Group counts must not be added together. Missing coast excludes Coastal/Inland
membership but does not negate an observed bathing-water association. Positive bathing
evidence prevails over other unknown evidence; unresolved evidence does not
establish Bathing membership. Coast distance follows the tidal Mean High Water
line, including estuarine and tidal-river banks. Greater London is excluded using
transaction `region == "London"`. Recreational use and the value of nearby water
are hypothesised salience mechanisms. These proxies do not establish individual
swimming, direct discharge, continuous designation or designation at transaction date.

#### Paper specifications and outputs

The three scripts run five analyses, each on sales 2021–2024 and rentals 2021–2023. Paths in the first
column are relative to `scripts/R/09_analysis/`.

| Script | Focal coefficient | Output prefix P |
|---|---|---|
| `05_news/did_attention_prior_extensive_salience.R` | Near × Post | `did_trends_prior_extensive_salience_groups` |
| `05_news/did_attention_prior_extensive_salience.R` | Near × log cumulative articles | `did_articles_prior_extensive_salience_groups` |
| `05_news/did_attention_prior_salience.R` | Weekly spill count × Post | `did_trends_prior_salience_groups` |
| `05_news/did_attention_prior_salience.R` | Weekly spill count × log cumulative articles | `did_articles_prior_salience_groups` |
| `02_hedonic/hedonic_continuous_prior_salience.R` | Weekly spill count | `hedonic_count_continuous_prior_salience_groups` |

Extensive Near is 0–1,000 m inclusive; Far is >1,000 m and ≤2,000 m.
Intensive and hedonic use properties within 1,000 m. All groups use the nearest
Site Group. All models include parent property controls, MSOA and year FE, and
Conley SEs with a 1 km cutoff. Extensive models add a linear trend interacted
with Near. Hedonic retains the parent's joint count/hours availability
restriction. Post begins in 2022 Q3, inclusive; Articles is log cumulative UK
coverage from March 1989 to the end of the quarter before the transaction.

For each prefix P:

| Path | Contents |
|---|---|
| `output/tables/P.tex` | Six columns: Inland, Coastal, Bathing water for each market. Same format as `did_trends_prior_extensive.tex`: three decimals, significance stars, SEs in parentheses, controls/FE rows, N and adjusted R-squared. Geography labels retain the overlapping All Inland/All Coastal/All Bathing definitions. |
| `output/regs/P.rds` | `models[[market]][[group]]`, `counts`, `results` and `settings`. Group keys: `bathing`, `coastal`, `inland`. |
| `output/logs/P_cell_counts.csv` | Before/after London counts, estimation input, final N, estimator removals and extensive support cells, keyed by market/group. |
| `output/logs/P_results.csv` | Exposure/attention estimates, SEs, 95% CIs, p-values and N. |

Each script contains configuration, preparation, estimation, export and execution
sections. Shared nearest-site selection, group membership,
sample audits, table formatting, and results export live in
`scripts/R/utils/salience_group_utils.R`. Estimation remains in each script.
No exploratory variants or historical model dependencies remain in these
entry points.

#### Inputs

The analyses read coast and designation by `site_id` from
`sites/site_group_characteristics.parquet`. They use
`proximity/sales_site_group_pairs_within_10km.parquet` and
`proximity/rentals_site_group_pairs_within_10km.parquet` to select the nearest
Site Group within 2 km, breaking ties by `site_id`. They read prices, controls,
and regions from `transactions/sales.parquet` and `transactions/rentals.parquet`.
Prior exposure comes from
`analysis_datasets/cross_section/{sales,rentals}/prior_to_{sale,rental}/`.
The report's exploration also reads the `prior_characteristics/` companions.
All these paths are under `data/processed/`. Articles use
`data/processed/lexis_nexis/monthly_search_hits.parquet`.

#### Executable report and historical outputs

[The QMD report](reports/2026-09-03-003-heterogeneity-by-salience-report.qmd)
loads saved results by default and embeds the full historical exploration.
It renders definitions, coefficient plots, results, sample counts and audits:

```bash
quarto render docs/reports/2026-09-03-003-heterogeneity-by-salience-report.qmd --to html
```

Append `-P reestimate:true` to explicitly rerun all five paper scripts and the
exploration. Missing saved bundles fail clearly without triggering a fit.
The rendered report states which mode was used.

The report reads a saved original-classification map with Coastal sites inside
and outside Greater London distinguished. Regenerate it separately:

```bash
Rscript docs/reports/2026-09-03-003-heterogeneity-by-salience-report/map_coastal_classification.R
```

The map uses the original site distances, representative crosswalk coordinates,
ONS 2024 country boundaries and the union of the 33 E090 local authorities from
May 2025. Its site categories do not represent the property-level London exclusion.

The original five prefixes are the paper prefixes with `_groups` removed.
For those original prefixes, the report preserves:

- `output/regs/P.rds`: `models[[variant]][[market]][[stratum]]`, unrestricted
  models, parent-reproduction checks, counts and variants.
- `output/tables/P_{coast_bathing,intensity,robust_coast10km,robust_london,robust_dropunknown}.tex`:
  five tables per attention specification; hedonic omits intensity.
- `output/logs/P_{cell_counts,nearest_site_coverage,reproduction}.csv`:
  sample support, characteristic coverage and unrestricted reproduction.

The four-way family is coastal bathing, coastal not bathing, inland bathing,
inland not bathing. Intensity uses published positive-exposure median bands at
500 m for extensive Near and 250 m for intensive; zero and unknown bands are
excluded. Both extensive intensity comparisons contain the full Far group.
Robustness changes the coast rule to 10 km, retains London, or drops unresolved
bathing evidence. Historical strata retain their original common missing-coast
exclusion. Before/After counts describe the hypothetical London drop; final N
follows the actual estimation policy.

The earlier **exclusive** three-way comparison (pooled Bathing, Coastal
non-bathing, Inland non-bathing) was removed from the report; the
[exclusive three-way memo](reports/2026-09-03-002-salience-three-way-results.md)
is the retained record of its definitions and results, and its saved
`salience_three_way` artifacts under `output/` are no longer rewritten.

The [four-way memo](reports/2026-09-03-001-heterogeneity-by-salience-results-memo.md)
and the exclusive three-way memo remain dated historical snapshots. Contract
tests source the QMD's definition chunks through
`scripts/R/testing/salience_report_test_setup.R` without fitting the full
model grid.

## Detailed Execution Order

### Layer 01: Data Ingestion

1. `edm_individ_data_standardisation.R` — standardise historical EDM archive files.
2. `fetch_edm_api_data_2024_onwards.R` — download raw 2024+ EDM API snapshots.

### Layer 02: Data Cleaning

3. `clean_consented_discharges_database.R` — clean the consented discharges database.
4. `clean_lr_house_price_data.R` — create paired 1995–2024 long-run and
   2021–2024 study-window Land Registry candidates in one run; promote the
   validated candidates to `data/processed/transactions/sales_long_run.parquet` and
   `data/processed/transactions/sales.parquet` together.
5. `clean_zoopla_data.R` — create paired 2014–2023 long-run and 2021–2023
   study-window Zoopla candidates in one run; promote the validated candidates
   to `data/processed/transactions/rentals_long_run.parquet` and `data/processed/transactions/rentals.parquet` together.
6. `combine_annual_return_data.R` — combine annual return workbooks.
7. `convert_individ_raw_data_to_rdata.R` — convert standardised historical EDM files to parquet.
8. `process_edm_api_json_to_parquet_2024_onwards.R` — process raw API JSON snapshots into parquet.
9. `combine_individ_edm_data.R` — combine the 2021–2024 individual EDM parquet files.
10. `combine_api_edm_data_2024_onwards.R` — combine the 2024+ API parquet files.
11. `clean_lexis_nexis.R` — convert the LexisNexis search_1 DOCX exports to article-level data and monthly counts (sources the `nexis_docx_conversion.R` helper); feeds the `05_news` analysis.

### Layer 03: Data Enrichment

12. `create_annual_return_lookup.R` — build cross-year site lookup tables.
13. `merge_individ_annual_location.R` — attach event records to Site Groups and publish the Site Group crosswalk.
14. `create_unique_spill_sites.R` — resolve canonical metadata and create the one-row-per-`site_id_canonical` inventory.
15. `build_site_group_characteristics.R` — publish Site Group coast and designated-water characteristics after canonical membership and the Site Group projection are available.
16. `aggregate_spill_stats.R` — produce Site Group-keyed spill aggregations from matched events and group-year status.
17. `clean_rainfall_data.R` — clean rainfall inputs and site-grid lookups.
18. `aggregate_rainfall_stats.R` — aggregate rainfall by year, month, and quarter.
19. `identify_dry_spills.R` — identify and classify dry spills.
20. `aggregate_dry_spill_stats.R` — integrate dry-spill metrics into the main spill aggregations.
21. `aggregate_daily_spill_rainfall.R` — construct the balanced site-day spill-and-rainfall panel; feeds the `07_dry_spills` and `01_descriptive` analysis.

### Layer 04: Feature Engineering

22. `site_house_sale_match.R` — create house-to-site spatial matches using the configured radius (currently 10 km).
23. `site_rental_match.R` — create rental-to-site spatial matches using the configured radius (currently 10 km).
24. `compute_spill_stats.R` — build enhanced spill statistics and treatment indicators.
25. `site_nearest_long_run_match.R` — match each distinct long-run sales and rental coordinate to its nearest usable Site Group; feeds the long-run attention regression.

### Layer 05: Data Integration

The Site Group merge runs at step 13, after the annual return lookup and before the spill aggregations.

### Layer 06: Analysis Datasets

26. `house_site_spills.R` — publish the unmasked sales measurement layer at transaction–Site Group grain.
27. `rental_site_spills.R` — publish the unmasked rental measurement layer at transaction–Site Group grain.
28. `cross_section_sales.R` — build the fixed 2021–2024 sales `study_period` cross-section from matched individual EDM events.
29. `cross_section_rental.R` — build the fixed 2021–2023 rental `study_period` cross-section from matched individual EDM events.
30. `cross_section_sales_ea.R` — build the fixed 2021–2024 sales `study_period_ea` cross-section from EA annual-return evidence.
31. `cross_section_rental_ea.R` — build the fixed 2021–2023 rental `study_period_ea` cross-section from EA annual-return evidence.
32. `cross_section_prior_to_sale.R` — derive prior-to-sale sales cross-sections from the measurement layer.
33. `cross_section_prior_to_rental.R` — derive prior-to-rental rental cross-sections from the measurement layer.
34. `build_prior_characteristics.R` — publish sales and rental property-radius companion characteristics and the combined cutoff audit after both prior-exposure products exist.
35. `house_spill_prior_to_sale.R` — derive the sale-spill prior-exposure dataset from the measurement layer.
36. `rental_spill_prior_to_rental.R` — derive the rental-spill prior-exposure dataset from the measurement layer.
37. `site_panel_sales.R` — build site-level sales panels.
38. `site_panel_rental.R` — build site-level rental panels.
39. `house_panel_within_radius.R` — build within-radius house panels.
40. `rental_panel_within_radius.R` — build within-radius rental panels.
41. `sale_panel_exp.R` — export the general sales panel.
42. `rental_panel_exp.R` — export the general rental panel.
43. `grid_long_difference_sales.R` — build the sales long-difference grid dataset at three radii.
44. `grid_long_difference_rentals.R` — build the rental long-difference grid dataset at three radii.
45. `repeat_sales.R` — build the long-run sales repeat mapping and review tables.
46. `repeat_rentals.R` — build the long-run rental repeat mapping and review tables.
47. `msoa_spill_exposure.R` — build spill exposure for the structural model's Model Locations.
48. `msoa_characteristics.R` — build district, housing-stock and geography characteristics for the Model Locations.

## Dependency Notes

- Steps 1 and 2 can run in parallel.
- Steps 3 to 6 are independent; step 5 is only needed for rental workflows.
- Steps 7 and 9 prepare the company records used in step 13. Steps 2, 8, and 10 maintain the separate API feed and are optional for the 2021–2024 study.
- Step 11 supplies raw search counts to the national news analyses and descriptive figure, and the corpus to the local coverage pipeline above.
- Steps 17 to 21 form the rainfall and dry-spill sub-pipeline.
- The layer-06 scripts build on spill aggregations and spatial matching outputs.
- The cleaned long-run/study pairs are one atomic data generation: never rebuild
  or promote one member independently. All ID-keyed artifacts must regenerate
  after either pair changes.
