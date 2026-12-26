# ==============================================================================
# SAS Alerts DiD Analysis (Local Notifications, Intensive Margin)
# ==============================================================================
#
# Purpose: Estimate whether local public attention, measured by Surfers Against
#          Sewage (SAS) notifications linked to nearby overflows, amplifies the
#          effect of sewage spill exposure on house prices and rents.
#
# Author: Thoriq Akbar
# Date: 2026-11-16
#
# Inputs:
#   - data/processed/sas/site_group_ssrs_link.parquet
#   - data/processed/sas/site_group_bathing_water_status.parquet
#   - data/processed/sas/ssrs_location_coverage_yearly.parquet
#   - data/processed/sas/sas_notifications.parquet
#   - data/processed/sas/sas_spills.parquet
#   - data/processed/analysis_datasets/cross_section/sales/prior_to_sale/
#   - data/processed/analysis_datasets/cross_section/rentals/prior_to_rental/
#   - data/processed/transactions/sales.parquet
#   - data/processed/proximity/sales_site_group_pairs_within_10km.parquet
#   - data/processed/transactions/rentals.parquet
#   - data/processed/proximity/rentals_site_group_pairs_within_10km.parquet
#
# Outputs:
#   - output/tables/did_sas_alerts_local_prior_<RAD>m.tex
#   - output/tables/did_sas_alerts_local_prior_<RAD>m_lsoa.tex
#   - output/tables/did_sas_alerts_local_prior_<RAD>m_district_year.tex
#   - output/tables/did_sas_alerts_local_prior_radius.tex
#   - output/tables/did_sas_alerts_local_prior_estimates.csv
#   - output/tables/did_sas_alerts_local_prior_attrition.csv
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

CONFIG <- list(
  radii = c(250L, 500L, 1000L),
  sas_dir = here::here("data", "processed", "sas"),
  output_dir = here::here("output", "tables")
)

out_path <- function(suffix) {
  file.path(CONFIG$output_dir, paste0("did_sas_alerts_local_prior", suffix))
}

# Regressors of interest, and the coefficients kept from each fit.
CORE <- "spill_count_weekly_avg + attention + spill_count_weekly_avg:attention"
TERMS <- c("spill_count_weekly_avg:attention", "attention")

SAS_LOCAL_NOTE <- paste0(
  "$\\\\log (\\\\text{local SAS notifications})$ is the natural logarithm of the cumulative ",
  "number of reconstructed Surfers Against Sewage subscriber notifications, ", SAS_TIMING,
  ", summed over the distinct Safer Seas and Rivers Service (SSRS) ",
  "locations linked to the overflows within the stated radius. Overflows are linked to SSRS ",
  "locations through the bathing water named in the Environment Agency annual returns. The ",
  "sample keeps properties with at least one such linked overflow, no overflow of unknown ",
  "bathing-water status within the radius, all linked SSRS locations on the SSRS platform ",
  "throughout the period counted, and at least one notification. "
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
# 3. Estimation and Main Table by Radius
# ==============================================================================

# Transactions within rad metres of an overflow, with local attention attached.
build_samples <- function(rad, transactions, sas) {
  map_markets(function(m) {
    base <- build_intensive_sample(m, rad, transactions)
    out <- attach_overflow_attention(
      base, MARKETS[[m]]$lookup_path, MARKETS[[m]]$id_col, rad, sas
    )
    n <- out$attrition
    log_sample_step(m, rad, "prior", "prior notifications available", nrow(base), n$n_base)
    log_sample_step(m, rad, "prior", "linked overflow", n$n_base, n$n_linked_overflow)
    log_sample_step(m, rad, "prior", "known bathing-water status",
                    n$n_linked_overflow, n$n_complete_status)
    log_sample_step(m, rad, "prior", "full platform coverage", n$n_complete_status, n$n_covered)
    log_sample_step(m, rad, "prior", "positive notifications", n$n_covered, n$n_positive)
    out$data <- droplevels(out$data)
    out
  })
}

run_for_radius <- function(rad, transactions, sas) {
  cat("\n========================== Radius:", rad, "m ==========================\n")
  samples <- build_samples(rad, transactions, sas)

  cat("\nEstimating regression models...\n")
  estimates <- purrr::map_dfr(names(TITLE_SUFFIXES), function(layout) {
    models <- fit_both(purrr::map(samples, "data"), layout_formulas(CORE, layout))
    export_two_market_table(
      models, layout,
      coef_map = c(
        "spill_count_weekly_avg" = "Spills per week (avg.)",
        "attention" = "$\\log (\\text{local SAS notifications})$",
        "spill_count_weekly_avg:attention" = "{Spills per week (avg.) \\\\ $\\times$ $\\log (\\text{local SAS notifications})$}"
      ),
      title = paste0("Effect of Sewage Spills on Property Values: Local SAS Alert ",
                     "Notifications via Overflow Links (", rad, "m)"),
      label = paste0("tbl:did-sas-alerts-local-prior-", rad, "m"),
      notes = paste0(
        "The sample includes properties within ", rad, "m of a storm overflow in England, ",
        SAS_PERIOD, ". ", outcome_note(layout),
        "Spill exposure is the average number of spill events per week (12/24 count) recorded ",
        "across all overflows within ", rad, "m from January 2021 to the transaction date. ",
        "Observations with incomplete annual reporting within ", rad, "m are excluded. ",
        SAS_LOCAL_NOTE, CONTROLS_NOTE
      ),
      path = out_path(paste0("_", rad, "m.tex"))
    )
    tidy_both(models, TERMS, radius = rad)
  })

  list(
    estimates = estimates,
    attrition = purrr::map_dfr(samples, "attrition", .id = "market")
  )
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function() {
  initialise_environment()

  cat("Loading SAS overflow link and notifications...\n")
  sas <- load_sas_overflow_link(CONFIG$sas_dir)
  transactions <- load_transactions(intensive = TRUE)

  results <- purrr::map(CONFIG$radii, run_for_radius, transactions = transactions, sas = sas)
  estimates <- purrr::map_dfr(results, "estimates")
  attrition <- purrr::map_dfr(results, "attrition")
  utils::write.csv(estimates, out_path("_estimates.csv"), row.names = FALSE)
  utils::write.csv(attrition, out_path("_attrition.csv"), row.names = FALSE)

  export_radius_table(
    estimates,
    radii = CONFIG$radii,
    caption = "Local SAS Alerts via Overflow Links: House-to-Overflow Radius (Intensive Margin)",
    label = "tbl:did-sas-alerts-local-prior-radius",
    notes = paste0(
      "Each cell is from a separate regression with property controls and the stated fixed ",
      "effects, for properties within the stated radius of an overflow. Spills per week and ",
      "$A$ (log cumulative SAS notifications at the SSRS locations linked to the overflows) ",
      "use the overflows within the same radius."
    ),
    path = out_path("_radius.tex")
  )

  estimates |>
    transmute(column, market, radius, term = substr(term, 1, 12),
              estimate = round(estimate, 4), se = round(std_error, 4),
              p = round(p_value, 3), nobs) |>
    print(n = Inf)
  print(attrition, width = Inf)
  cat("\nScript completed successfully.\n")
  invisible(NULL)
}

if (sys.nframe() == 0) {
  main()
}
