# ==============================================================================
# SAS Alerts DiD Analysis (National Notifications, Extensive Margin)
# ==============================================================================
#
# Purpose: Estimate whether national public attention, measured by Surfers
#          Against Sewage (SAS) notifications, changes the price gap between
#          properties near to and far from the nearest storm overflow.
#
# Author: Thoriq Akbar
# Date: 2026-11-02
#
# Inputs:
#   - data/processed/sas/sas_national_monthly.parquet
#   - data/processed/transactions/sales.parquet
#   - data/processed/proximity/sales_site_group_pairs_within_10km.parquet
#   - data/processed/transactions/rentals.parquet
#   - data/processed/proximity/rentals_site_group_pairs_within_10km.parquet
#
# Outputs:
#   - output/tables/did_sas_alerts_prior_extensive.tex
#   - output/tables/did_sas_alerts_prior_extensive_lsoa.tex
#   - output/tables/did_sas_alerts_prior_extensive_district_year.tex
#   - output/tables/did_sas_alerts_prior_extensive_time_fe.tex
#   - output/tables/did_sas_alerts_prior_extensive_robust_window.tex
#   - output/tables/did_sas_alerts_prior_extensive_robust_rule.tex
#   - output/tables/did_sas_alerts_prior_extensive_robust_band.tex
#   - output/tables/did_sas_alerts_prior_extensive_estimates.csv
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
  "tinytable"
)

check_required_packages(REQUIRED_PACKAGES)

source(
  here::here("scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"),
  local = TRUE
)
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
source(here::here("scripts", "R", "09_analysis", "05_news", "sas_spec_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  comparison = list(
    comparison_id = "1000_vs_1000_2000",
    comparison_label = "0-1000m vs 1000-2000m",
    near_min = 0L,
    near_max = 1000L,
    far_min = 1000L,
    far_max = 2000L
  ),
  # Near bands of 0 to each radius (m), against the fixed 1000-2000m control
  robustness_radii = c(250L, 500L),
  # Trailing window in quarters
  window = 4L,
  sas_path = here::here("data", "processed", "sas", "sas_national_monthly.parquet"),
  output_dir = here::here("output", "tables")
)

out_path <- function(suffix) {
  file.path(CONFIG$output_dir, paste0("did_sas_alerts_prior_extensive", suffix))
}

# Regressors of interest, and the coefficients kept from each fit.
CORE <- "near_bin + attention + near_bin:attention + near_bin:trend"
TERMS <- c("attention", "near_bin:attention", "near_bin:trend")


# ==============================================================================
# 2. Setup
# ==============================================================================

initialise_environment <- function() {
  invisible(lapply("dplyr", function(pkg) {
    suppressPackageStartupMessages(library(pkg, character.only = TRUE))
  }))
}


# ==============================================================================
# 3. Data Preparation
# ==============================================================================

load_inputs <- function() {
  list(
    attention = load_sas_national_quarterly(CONFIG$sas_path),
    attention_codebook = load_sas_national_quarterly(CONFIG$sas_path, "notif_count_codebook"),
    transactions = load_transactions(),
    # Every comparison shares the 2000m far edge, so one lookup serves all
    lookups = load_nearest_distances(CONFIG$comparison$far_max)
  )
}

# Near-far estimation samples for both markets.
build_samples <- function(comparison, inputs, attention = inputs$attention) {
  map_markets(function(m) {
    # The attention join drops 2021 Q1, which has no prior-quarter stock
    build_near_far_sample(m, comparison, inputs$transactions, inputs$lookups) |>
      inner_join(attention, by = "qtr_id") |>
      mutate(attention = .data$log_cum_notif) |>
      finalise_sample(m)
  })
}


# ==============================================================================
# 4. Estimation
# ==============================================================================

run_estimation <- function(comparison, inputs) {
  samples <- build_samples(comparison, inputs)
  for (m in names(samples)) print_extensive_margin_summary(samples[[m]], m, comparison)

  cat("\nEstimating main table...\n")
  main <- fit_layouts(samples, CORE, year_trend = TRUE)

  cat("Estimating time-FE grid...\n")
  grid <- estimate_both(samples, grid_formulas(CORE), TERMS,
                        table = "time_fe", variant = "main")

  cat("Estimating robustness variants...\n")
  main_formulas <- layout_formulas(CORE, year_trend = TRUE)
  # Drop quarters whose trailing window would reach before 2021, when the SAS
  # feed is incomplete
  window <- samples |>
    purrr::map(function(d) {
      d |>
        filter(.data$qtr_id > CONFIG$window) |>
        mutate(attention = .data[[paste0("log_notif_", CONFIG$window, "q")]])
    }) |>
    fit_both(main_formulas)
  codebook <- build_samples(comparison, inputs, inputs$attention_codebook) |>
    fit_both(main_formulas)

  bands <- purrr::map_dfr(CONFIG$robustness_radii, function(rad) {
    # Clearing the labels makes validate_comparison_config() rebuild them.
    band <- modifyList(
      CONFIG$comparison,
      list(near_max = rad, comparison_id = NULL, comparison_label = NULL)
    )
    validate_comparison_config(band, allow_adjacent = TRUE) |>
      build_samples(inputs) |>
      estimate_both(headline_formulas(CORE, year_trend = TRUE), TERMS,
                    table = "robustness", variant = paste0("band", rad))
  })

  list(
    main = main,
    window = window,
    codebook = codebook,
    estimates = bind_rows(
      purrr::map_dfr(main, tidy_both, TERMS, table = "main", variant = "main"),
      grid,
      tidy_both(window, TERMS, table = "robustness", variant = "window"),
      tidy_both(codebook, TERMS, table = "robustness", variant = "codebook"),
      bands
    )
  )
}


# ==============================================================================
# 5. Table Export
# ==============================================================================

export_tables <- function(fits, comparison) {
  purrr::iwalk(fits$main, function(models, layout) {
    export_near_far_table(
      models, comparison,
      measure = "SAS notifications",
      title_measure = "Log Cumulative SAS Alert Notifications",
      measure_note = SAS_MEASURE_NOTE,
      label = "tbl:did-sas-alerts-prior-extensive",
      path = out_path(".tex"), layout = layout
    )
  })
  export_near_far_table(
    fits$window, comparison,
    measure = "SAS notifications",
    title_measure = "Log SAS Alert Notifications",
    title_extra = "Trailing 4-Quarter Notifications",
    measure_note = paste0(
      SAS_MEASURE_NOTE,
      "In this table, the count covers only the 4 quarters before the transaction quarter. ",
      "The sample starts in 2022 Q1 because the pre-2021 spill feed is incomplete. "
    ),
    period = SAS_WINDOW_PERIOD,
    label = "tbl:did-sas-alerts-prior-extensive-robust-window",
    path = out_path("_robust_window.tex")
  )
  export_near_far_table(
    fits$codebook, comparison,
    measure = "SAS notifications",
    title_measure = "Log Cumulative SAS Alert Notifications",
    title_extra = "Codebook Notification Rule",
    measure_note = paste0(SAS_MEASURE_DEFINITION, SAS_CODEBOOK_NOTE),
    label = "tbl:did-sas-alerts-prior-extensive-robust-rule",
    path = out_path("_robust_rule.tex")
  )
  export_time_fe_table(
    fits$estimates,
    caption = "National SAS Alerts and Property Values: Alternative Time Fixed Effects (Extensive Margin)",
    label = "tbl:did-sas-alerts-prior-extensive-time-fe",
    measure_note = "log cumulative national SAS notifications",
    path = out_path("_time_fe.tex")
  )
  export_variant_table(
    fits$estimates,
    variants = c(band250 = "0--250m", band500 = "0--500m", main = "0--1000m"),
    caption = "National SAS Alerts and Property Values: Near Band (Extensive Margin)",
    label = "tbl:did-sas-alerts-prior-extensive-band",
    notes = paste0(
      "Each column changes the near band (main specification: 0--1000m), and the control band ",
      "stays 1000--2000m. Each cell is from a separate regression with property controls, the ",
      "stated fixed effects, a linear time trend, and its interaction with the near indicator. ",
      "$A$ is log cumulative national SAS notifications ", SAS_TIMING, "."
    ),
    path = out_path("_robust_band.tex")
  )
}


# ==============================================================================
# 6. Execution
# ==============================================================================

main <- function() {
  initialise_environment()

  comparison <- validate_comparison_config(CONFIG$comparison, allow_adjacent = TRUE)
  fits <- run_estimation(comparison, load_inputs())

  export_tables(fits, comparison)
  utils::write.csv(fits$estimates, out_path("_estimates.csv"), row.names = FALSE)

  fits$estimates |>
    transmute(table, variant, column, market, term = substr(term, 1, 12),
              estimate = round(estimate, 4), se = round(std_error, 4),
              p = round(p_value, 3), nobs) |>
    print(n = Inf)

  cat("\nScript completed successfully.\n")
  invisible(list(output_dir = CONFIG$output_dir))
}

if (sys.nframe() == 0) {
  main()
}
