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
# Date Modified: 2026-12-24
#
# Inputs:
#   - data/processed/sas/sas_national_monthly.parquet
#   - data/processed/house_price.parquet
#   - data/processed/spill_house_lookup.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/zoopla/spill_rental_lookup.parquet
#   - scripts/R/09_analysis/05_news/extensive_margin_news_utils.R
#   - scripts/R/09_analysis/05_news/sas_spec_utils.R
#
# Outputs:
#   - output/tables/did_sas_alerts_prior_extensive.tex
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
    comparison_id = "500_vs_1000_2000",
    comparison_label = "0-500m vs 1000-2000m",
    near_min = 0L,
    near_max = 500L,
    far_min = 1000L,
    far_max = 2000L
  ),
  # Near bands of 0 to each radius (m), against the fixed 1000-2000m control
  robustness_radii = c(250L, 1000L),
  # Trailing window in quarters
  window = 4L,
  sas_path = here::here("data", "processed", "sas", "sas_national_monthly.parquet"),
  output_dir = here::here("output", "tables")
)

out_path <- function(suffix) {
  file.path(CONFIG$output_dir, paste0("did_sas_alerts_prior_extensive", suffix))
}

# The trend has no main effect, as in the LexisNexis trend specification
CORE <- "near_bin + attention + near_bin:attention + near_bin:t_c"
TERMS <- c("attention", "near_bin:attention", "near_bin:t_c")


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
  main <- fit_both(samples, CORE, MAIN_COLUMNS)

  cat("Estimating time-FE grid...\n")
  grid <- estimate_both(samples, CORE, c(grid_columns("msoa"), grid_columns("lsoa")), TERMS,
                        table = "time_fe", variant = "main")

  cat("Estimating robustness variants...\n")
  # Drop quarters whose trailing window would reach before 2021
  window <- samples |>
    purrr::map(function(d) {
      d |>
        filter(.data$qtr_id > CONFIG$window) |>
        mutate(attention = .data[[paste0("log_notif_", CONFIG$window, "q")]])
    }) |>
    fit_both(CORE, MAIN_COLUMNS)
  codebook <- build_samples(comparison, inputs, inputs$attention_codebook) |>
    fit_both(CORE, MAIN_COLUMNS)

  bands <- purrr::map_dfr(CONFIG$robustness_radii, function(rad) {
    band <- modifyList(
      CONFIG$comparison,
      list(near_max = rad, comparison_id = NULL, comparison_label = NULL)
    )
    validate_comparison_config(band, allow_adjacent = TRUE) |>
      build_samples(inputs) |>
      estimate_both(CORE, FE_COLUMNS, TERMS, table = "robustness", variant = paste0("band", rad))
  })

  list(
    main = main,
    window = window,
    codebook = codebook,
    estimates = bind_rows(
      tidy_both(main, TERMS, table = "main", variant = "main"),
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
  export_near_far_table(
    fits$main, comparison,
    measure = "SAS notifications",
    title_measure = "Log Cumulative SAS Alert Notifications",
    measure_note = SAS_MEASURE_NOTE,
    label = "tbl:did-sas-alerts-prior-extensive",
    path = out_path(".tex")
  )
  export_near_far_table(
    fits$window, comparison,
    measure = "SAS notifications",
    title_measure = "Log SAS Alert Notifications",
    title_extra = "Trailing 4-Quarter Notifications",
    measure_note = paste0(
      SAS_MEASURE_NOTE,
      "Robustness: $A$ counts notifications in the 4 quarters before the transaction quarter ",
      "instead of since January 2021, and the sample starts in 2022 Q1 so that no window uses ",
      "the pre-2021 spill feed, which is incomplete. "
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
    variants = c(band250 = "0--250m", main = "0--500m", band1000 = "0--1000m"),
    caption = "National SAS Alerts and Property Values: Near Band (Extensive Margin)",
    label = "tbl:did-sas-alerts-prior-extensive-band",
    notes = paste0(
      "Each column changes the near band (main specification: 0--500m), and the control band ",
      "stays 1000--2000m. Each cell is from a separate regression with property controls, ",
      "Near $\\times$ trend, and the stated fixed effects."
    ),
    path = out_path("_robust_band.tex")
  )
}


# ==============================================================================
# 6. Execution
# ==============================================================================

main <- function() {
  initialise_environment()

  comparison <- validate_comparison_config(CONFIG$comparison)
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
