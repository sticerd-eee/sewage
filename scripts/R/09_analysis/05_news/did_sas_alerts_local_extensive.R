# ==============================================================================
# SAS Alerts DiD Analysis (Local Notifications, Extensive Margin)
# ==============================================================================
#
# Purpose: Estimate whether local public attention, measured by Surfers Against
#          Sewage (SAS) notifications linked to nearby overflows, changes the
#          price gap between properties near to and far from an overflow.
#
# Author: Thoriq Akbar
# Date: 2026-11-09
#
# Inputs:
#   - data/processed/sas/site_group_ssrs_link.parquet
#   - data/processed/sas/site_group_bathing_water_status.parquet
#   - data/processed/sas/ssrs_location_coverage_yearly.parquet
#   - data/processed/sas/sas_notifications.parquet
#   - data/processed/sas/sas_notifications_codebook_rule.parquet
#   - data/processed/sas/sas_spills.parquet
#   - data/processed/sas/sales_ssrs_location_pairs_within_5km.parquet
#   - data/processed/sas/rentals_ssrs_location_pairs_within_5km.parquet
#   - data/processed/transactions/sales.parquet
#   - data/processed/proximity/sales_site_group_pairs_within_10km.parquet
#   - data/processed/transactions/rentals.parquet
#   - data/processed/proximity/rentals_site_group_pairs_within_10km.parquet
#
# Outputs:
#   - output/tables/did_sas_alerts_local_extensive.tex
#   - output/tables/did_sas_alerts_local_extensive_lsoa.tex
#   - output/tables/did_sas_alerts_local_extensive_district_year.tex
#   - output/tables/did_sas_alerts_local_extensive_time_fe.tex
#   - output/tables/did_sas_alerts_local_extensive_robust_window.tex
#   - output/tables/did_sas_alerts_local_extensive_robust_rule.tex
#   - output/tables/did_sas_alerts_local_extensive_robust_coordinate.tex
#   - output/tables/did_sas_alerts_local_extensive_robust_area.tex
#   - output/tables/did_sas_alerts_local_extensive_estimates.csv
#   - output/tables/did_sas_alerts_local_extensive_attrition.csv
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop(
    "Package `here` is required to run this script. ",
    "Install project dependencies first with `rv sync`.",
    call. = FALSE
  )
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "dplyr",
  "fixest",
  "forcats",
  "here",
  "modelsummary",
  "purrr",
  "rio",
  "tibble",
  "tidyr",
  "tinytable"
)

check_required_packages(REQUIRED_PACKAGES)

source(
  here::here("scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"),
  local = TRUE
)
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
source(here::here("scripts", "R", "09_analysis", "05_news", "sas_local_attention_utils.R"),
       local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news", "sas_spec_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

SAS_DIR <- here::here("data", "processed", "sas")

CONFIG <- list(
  comparison = list(
    comparison_id = "1000_vs_1000_2000",
    comparison_label = "0-1000m vs 1000-2000m",
    near_min = 0L,
    near_max = 1000L,
    far_min = 1000L,
    far_max = 2000L
  ),
  # Local attention comes from the overflows within this radius of the property
  area_radius = 2000L,
  # The coordinate-match robustness check uses the nearest Safer Seas and Rivers
  # Service (SSRS) location within this radius
  ssrs_radius = 2000L,
  # Trailing window in quarters
  window = 4L,
  ssrs_lookup_paths = c(
    sales = file.path(SAS_DIR, "sales_ssrs_location_pairs_within_5km.parquet"),
    rentals = file.path(SAS_DIR, "rentals_ssrs_location_pairs_within_5km.parquet")
  ),
  output_dir = here::here("output", "tables")
)

out_path <- function(suffix) {
  file.path(CONFIG$output_dir, paste0("did_sas_alerts_local_extensive", suffix))
}

# Regressors of interest, and the coefficients kept from each fit.
CORE <- "near_bin + attention + near_bin:attention + near_bin:trend"
TERMS <- c("attention", "near_bin:attention", "near_bin:trend")

SAS_LOCAL_NOTE <- paste0(
  "$\\\\log (\\\\text{local SAS notifications})$ is the natural logarithm of the cumulative ",
  "number of reconstructed Surfers Against Sewage subscriber notifications, ", SAS_TIMING,
  ", summed over the distinct Safer Seas and Rivers Service ",
  "(SSRS) locations linked to the storm overflows within 2km ",
  "of the property. Overflows are linked to SSRS locations through the bathing water named ",
  "in the Environment Agency annual returns. The sample keeps properties with at least one ",
  "linked overflow within 2km, no overflow of unknown bathing-water ",
  "status within 2km, all linked SSRS locations on the SSRS platform ",
  "throughout the period counted, and at least one notification "
)
SAS_COORDINATE_NOTE <- paste0(
  "$\\\\log (\\\\text{local SAS notifications})$ is the natural logarithm of the cumulative ",
  "number of reconstructed Surfers Against Sewage subscriber notifications, ", SAS_TIMING,
  ", at the nearest Safer Seas and Rivers Service (SSRS) location in England that appears ",
  "in the SAS spill records, within 2km of the property, instead of the SSRS locations ",
  "linked to its overflows. The sample keeps properties whose matched location was on the ",
  "SSRS platform throughout the period counted and sent at least one notification "
)


# ==============================================================================
# 2. Setup
# ==============================================================================

initialise_environment <- function() {
  invisible(lapply("dplyr", function(pkg) {
    suppressPackageStartupMessages(library(pkg, character.only = TRUE))
  }))
}


# ==============================================================================
# 3. Inputs and Local Attention Measures
# ==============================================================================

load_inputs <- function() {
  list(
    transactions = load_transactions(),
    lookups = load_nearest_distances(CONFIG$comparison$far_max),
    sas = load_sas_overflow_link(SAS_DIR),
    sas_window = load_sas_overflow_link(SAS_DIR, window = CONFIG$window),
    sas_codebook = load_sas_overflow_link(
      SAS_DIR, notifications_file = "sas_notifications_codebook_rule.parquet"
    )
  )
}

# Attention from the overflows within radius of the property.
attach_area_attention <- function(base, market, sas, radius = CONFIG$area_radius) {
  spec <- MARKETS[[market]]
  attach_overflow_attention(base, spec$lookup_path, spec$id_col, radius, sas)
}

# Attention at the nearest SSRS location in England that appears in the SAS
# spill records, within the radius of the property. Ties go to the first
# location key.
attach_coordinate_attention <- function(base, market, sas) {
  nearest <- arrow::open_dataset(CONFIG$ssrs_lookup_paths[[market]]) |>
    filter(.data$country == "England", .data$in_feed, .data$distance_m <= CONFIG$ssrs_radius) |>
    select(id = all_of(MARKETS[[market]]$id_col), "location_key", "distance_m") |>
    collect() |>
    arrange(.data$id, .data$distance_m, .data$location_key) |>
    distinct(.data$id, .keep_all = TRUE) |>
    select("id", "location_key")

  with_ssrs <- base |>
    inner_join(nearest, by = "id") |>
    inner_join(sas$cum, by = c("location_key", "qtr_id"))
  covered <- filter(with_ssrs, .data$covered)
  dat <- covered |>
    filter(.data$cum_notif > 0) |>
    mutate(attention = log(.data$cum_notif))
  list(
    data = dat,
    attrition = tibble::tibble(
      radius = CONFIG$ssrs_radius, n_base = nrow(base), n_ssrs_within = nrow(with_ssrs),
      n_covered = nrow(covered), n_positive = nrow(dat), share_zero = mean(covered$cum_notif == 0)
    )
  )
}


# ==============================================================================
# 4. Estimation Samples
# ==============================================================================

build_samples <- function(comparison, inputs) {
  # National near-far sample, from 2021 Q2 (2021 Q1 has no prior-quarter stock)
  base <- map_markets(function(m) {
    build_near_far_sample(m, comparison, inputs$transactions, inputs$lookups) |>
      filter(.data$qtr_id >= 2L)
  })
  cat(sprintf("  National near-far sample: sales %d, rentals %d\n",
              nrow(base$sales), nrow(base$rentals)))

  variants <- list(
    main = purrr::imap(base, attach_area_attention, sas = inputs$sas),
    window = purrr::imap(base, attach_area_attention, sas = inputs$sas_window),
    codebook = purrr::imap(base, attach_area_attention, sas = inputs$sas_codebook),
    area3000 = purrr::imap(base, attach_area_attention, sas = inputs$sas, radius = 3000L),
    area5000 = purrr::imap(base, attach_area_attention, sas = inputs$sas, radius = 5000L),
    coordinate = purrr::imap(base, attach_coordinate_attention, sas = inputs$sas)
  )
  list(
    data = purrr::map(variants, function(v) purrr::imap(v, ~ finalise_sample(.x$data, .y))),
    attrition = purrr::map_dfr(variants, function(v) {
      purrr::map_dfr(v, "attrition", .id = "market")
    }, .id = "variant")
  )
}


# ==============================================================================
# 5. Estimation
# ==============================================================================

run_estimation <- function(samples) {
  cat("\nEstimating main table...\n")
  main <- fit_layouts(samples$main, CORE, year_trend = TRUE)

  cat("Estimating time-FE grid...\n")
  grid <- estimate_both(samples$main, grid_formulas(CORE), TERMS,
                        table = "time_fe", variant = "main")

  cat("Estimating robustness variants...\n")
  main_formulas <- layout_formulas(CORE, year_trend = TRUE)
  window <- fit_both(samples$window, main_formulas)
  codebook <- fit_both(samples$codebook, main_formulas)
  coordinate <- fit_both(samples$coordinate, main_formulas)
  areas <- purrr::map_dfr(c("area3000", "area5000"), function(v) {
    estimate_both(samples[[v]], headline_formulas(CORE, year_trend = TRUE), TERMS,
                  table = "robustness", variant = v)
  })

  list(
    main = main,
    window = window,
    codebook = codebook,
    coordinate = coordinate,
    estimates = bind_rows(
      purrr::map_dfr(main, tidy_both, TERMS, table = "main", variant = "main"),
      grid,
      tidy_both(window, TERMS, table = "robustness", variant = "window"),
      tidy_both(codebook, TERMS, table = "robustness", variant = "codebook"),
      areas,
      tidy_both(coordinate, TERMS, table = "robustness", variant = "coordinate")
    )
  )
}


# ==============================================================================
# 6. Table Export
# ==============================================================================

# Share of the national near-far sample kept by one variant, for the notes.
sample_share_note <- function(attrition, variant) {
  a <- filter(attrition, .data$variant == .env$variant)
  share <- setNames(100 * a$n_positive / a$n_base, a$market)
  sprintf("(%.0f\\\\%% for sales and %.0f\\\\%% for rentals of the national near--far sample). ",
          share[["sales"]], share[["rentals"]])
}

export_tables <- function(fits, attrition, comparison) {
  purrr::iwalk(fits$main, function(models, layout) {
    export_near_far_table(
      models, comparison,
      measure = "local SAS notifications",
      title_measure = "Local SAS Alert Notifications via Overflow Links",
      measure_note = paste0(SAS_LOCAL_NOTE, sample_share_note(attrition, "main")),
      label = "tbl:did-sas-alerts-local-extensive",
      path = out_path(".tex"), layout = layout
    )
  })
  export_near_far_table(
    fits$window, comparison,
    measure = "local SAS notifications",
    title_measure = "Local SAS Alert Notifications via Overflow Links",
    title_extra = "Trailing 4-Quarter Notifications",
    measure_note = paste0(
      SAS_LOCAL_NOTE, sample_share_note(attrition, "window"),
      "In this table, the count covers only the 4 quarters before the transaction quarter. ",
      "The sample starts in 2022 Q1, the first quarter with a full 4-quarter window. "
    ),
    period = SAS_WINDOW_PERIOD,
    label = "tbl:did-sas-alerts-local-extensive-robust-window",
    path = out_path("_robust_window.tex")
  )
  export_near_far_table(
    fits$codebook, comparison,
    measure = "local SAS notifications",
    title_measure = "Local SAS Alert Notifications via Overflow Links",
    title_extra = "Codebook Notification Rule",
    measure_note = paste0(
      SAS_LOCAL_NOTE, sample_share_note(attrition, "codebook"), SAS_CODEBOOK_NOTE
    ),
    label = "tbl:did-sas-alerts-local-extensive-robust-rule",
    path = out_path("_robust_rule.tex")
  )
  export_near_far_table(
    fits$coordinate, comparison,
    measure = "local SAS notifications",
    title_measure = "Local SAS Alert Notifications",
    title_extra = "SSRS Location Matched by Distance",
    measure_note = paste0(SAS_COORDINATE_NOTE, sample_share_note(attrition, "coordinate")),
    label = "tbl:did-sas-alerts-local-extensive-robust-coordinate",
    path = out_path("_robust_coordinate.tex")
  )
  export_time_fe_table(
    fits$estimates,
    caption = "Local SAS Alerts and Property Values: Alternative Time Fixed Effects (Extensive Margin)",
    label = "tbl:did-sas-alerts-local-extensive-time-fe",
    measure_note = "log local SAS notifications (see the main table)",
    path = out_path("_time_fe.tex")
  )
  export_variant_table(
    fits$estimates,
    variants = c(main = "2km", area3000 = "3km", area5000 = "5km"),
    caption = "Local SAS Alerts and Property Values: Overflow Area (Extensive Margin)",
    label = "tbl:did-sas-alerts-local-extensive-robust-area",
    notes = paste0(
      "$A$ is log cumulative SAS notifications at the SSRS locations linked to the overflows ",
      "within the stated distance of the property (main specification: 2km), and the local ",
      "sample restrictions use the same distance. Each cell is from a ",
      "separate regression with property controls, the stated fixed effects, a linear time ",
      "trend, and its interaction with the near indicator."
    ),
    path = out_path("_robust_area.tex")
  )
}


# ==============================================================================
# 7. Execution
# ==============================================================================

main <- function() {
  initialise_environment()

  comparison <- validate_comparison_config(CONFIG$comparison, allow_adjacent = TRUE)
  samples <- build_samples(comparison, load_inputs())
  fits <- run_estimation(samples$data)

  export_tables(fits, samples$attrition, comparison)
  utils::write.csv(fits$estimates, out_path("_estimates.csv"), row.names = FALSE)
  utils::write.csv(samples$attrition, out_path("_attrition.csv"), row.names = FALSE)

  fits$estimates |>
    filter(.data$term != "attention" | .data$table != "time_fe") |>
    transmute(table, variant, column, market, term = substr(term, 1, 12),
              estimate = round(estimate, 4), se = round(std_error, 4),
              p = round(p_value, 3), nobs) |>
    print(n = Inf)
  print(samples$attrition, width = Inf)

  cat("\nScript completed successfully.\n")
  invisible(list(output_dir = CONFIG$output_dir))
}

if (sys.nframe() == 0) {
  main()
}
