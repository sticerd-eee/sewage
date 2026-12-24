# ==============================================================================
# SAS Alerts DiD Analysis (National Notifications, Intensive Margin)
# ==============================================================================
#
# Purpose: Estimate whether national public attention, measured by Surfers
#          Against Sewage (SAS) notifications, amplifies the effect of sewage
#          spill exposure on house prices and rents.
#
# Author: Thoriq Akbar
# Date: 2026-11-02
# Date Modified: 2026-12-24
#
# Inputs:
#   - data/processed/sas/sas_national_monthly.parquet
#   - data/processed/cross_section/sales/prior_to_sale/
#   - data/processed/cross_section/rentals/prior_to_rental/
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - scripts/R/09_analysis/05_news/extensive_margin_news_utils.R
#   - scripts/R/09_analysis/05_news/windowed_article_effect_size_utils.R
#   - scripts/R/09_analysis/05_news/sas_spec_utils.R
#
# Outputs:
#   - output/tables/did_sas_alerts_prior_<RAD>m.tex
#   - output/tables/did_sas_alerts_prior_radius_robustness.tex
#   - output/tables/did_sas_alerts_windowed_prior.tex
#   - output/tables/did_sas_alerts_windowed_prior_effect_sizes.csv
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

source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
source(here::here("scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news", "windowed_article_effect_size_utils.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news", "sas_spec_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  # Radii (m) to run, one table each
  radii = c(250L, 500L, 1000L),
  # Radius for the trailing-window table
  window_radius = 250L,
  sas_path = here::here("data", "processed", "sas", "sas_national_monthly.parquet"),
  output_dir = here::here("output", "tables")
)

out_path <- function(suffix) {
  file.path(CONFIG$output_dir, paste0("did_sas_alerts_", suffix))
}

CORE <- "spill_count_weekly_avg + attention + spill_count_weekly_avg:attention"
INTERACTION <- "spill_count_weekly_avg:attention"

# Columns of the SAS series with the cumulative and trailing-window measures
WINDOW_MEASURES <- c(
  Cumulative = "log_cum_notif",
  setNames(paste0("log_notif_", SAS_WINDOWS, "q"), paste0(SAS_WINDOWS, "q"))
)

# Effect sizes for the preferred column only. Replaces the MSOA and LSOA list in
# windowed_article_effect_size_utils.R.
windowed_article_preferred_model_specs <- list(
  sales = list(market = "sales", fixed_effects = PREFERRED_COLUMN),
  rentals = list(market = "rentals", fixed_effects = PREFERRED_COLUMN)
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

run_for_radius <- function(rad, transactions, attention) {
  cat("\n========================== Radius:", rad, "m ==========================\n")
  # The attention join drops 2021 Q1, which has no prior-quarter stock
  samples <- map_markets(function(m) {
    build_intensive_sample(m, rad, transactions) |>
      inner_join(attention, by = "qtr_id") |>
      mutate(attention = .data$log_cum_notif) |>
      finalise_sample(m)
  })
  cat(sprintf("  Final datasets: %d sales, %d rentals\n",
              nrow(samples$sales), nrow(samples$rentals)))

  cat("\nEstimating regression models...\n")
  models <- fit_both(samples, CORE, MAIN_COLUMNS)
  export_two_market_table(
    models,
    coef_map = c(
      "spill_count_weekly_avg" = "Spills per week (avg.)",
      "attention" = "$\\log (\\text{SAS notifications})$",
      "spill_count_weekly_avg:attention" = "{Spills per week (avg.) \\\\ $\\times$ $\\log (\\text{SAS notifications})$}"
    ),
    title = "Effect of Sewage Spills on Property Values: Log Cumulative SAS Alert Notifications (Prior to Transaction)",
    label = paste0("tbl:did-sas-alerts-prior-", rad, "m"),
    notes = paste0(
      "The sample includes all properties within ", rad, "m of a storm overflow in England, ",
      SAS_PERIOD, " (no 2024 rental data are available). ", OUTCOME_NOTE,
      "Spill exposure is measured as the average number of spill events per week (12/24 count) ",
      "recorded across all overflows within ", rad, "m from January 2021 to the transaction ",
      "date. Observations with incomplete annual reporting within ", rad, "m (including ",
      "overflows that stopped reporting and left the register) are excluded. ", SAS_MEASURE_NOTE,
      "Property controls include type (flat, semi-detached, terraced, other), new build status, ",
      "and tenure for sales, and type (bungalow, detached, semi-detached, terraced), bedrooms, ",
      "and bathrooms for rentals. "
    ),
    path = out_path(paste0("prior_", rad, "m.tex"))
  )

  out <- list(estimates = tidy_both(models, INTERACTION, radius = rad))
  if (rad == CONFIG$window_radius) {
    out$samples <- samples
    out$preferred <- purrr::map(models, PREFERRED_COLUMN)
  }
  out
}


# ==============================================================================
# 4. Trailing-Window Measures
# ==============================================================================

# Fit the preferred column with one attention measure.
fit_window_measure <- function(measure, samples) {
  preferred_column <- purrr::keep(MAIN_COLUMNS, ~ .x$id == PREFERRED_COLUMN)
  samples |>
    purrr::map(function(d) {
      d |>
        mutate(attention = .data[[measure]]) |>
        filter(is.finite(.data$attention))
    }) |>
    fit_both(CORE, preferred_column) |>
    purrr::map(PREFERRED_COLUMN)
}

# Print rounded zeros without a minus sign.
format_window_value <- function(x, digits) {
  x <- round(x, digits)
  x[x == 0] <- 0
  sprintf(paste0("%.", digits, "f"), x)
}

export_window_table <- function(effects, path) {
  effects <- arrange(
    effects, .data$market == "rentals", match(.data$measure, names(WINDOW_MEASURES))
  )
  stars <- significance_stars(effects$p_value)
  window_row <- function(label, cells) paste0(paste(c(label, cells), collapse = " & "), " \\\\")
  blank <- rep("", nrow(effects))
  notes <- paste0(
    "Each column is a separate regression for properties within ", CONFIG$window_radius,
    "m of an overflow. The SAS measure is the number of national SAS ",
    "notifications ", SAS_TIMING, " (Cumulative), or in the 1, 2, or 4 quarters before the ",
    "transaction quarter (1q, 2q, and 4q). Samples differ across columns, because quarters whose ",
    "window would reach before 2021 are dropped: transactions start in 2021 Q2 for Cumulative ",
    "and 1q, 2021 Q3 for 2q, and 2022 Q1 for 4q. ", spatial_se_note(),
    " *** p<0.01, ** p<0.05, * p<0.1."
  )

  writeLines(c(
    "\\begin{table}[H]",
    "\\centering",
    "\\begin{talltblr}[",
    "caption={SAS Notifications: Cumulative vs Trailing-Window Measures},",
    "label={tbl:did-sas-alerts-windowed-prior},",
    paste0("note{}={\\footnotesize{\\textbf{Notes:} ", notes, "}},"),
    "]",
    "{",
    "colsep=2pt,",
    "cells={font=\\fontsize{8pt}{9pt}\\selectfont},",
    "colspec={l X[c] X[c] X[c] X[c] X[c] X[c] X[c] X[c]},",
    "hline{2}={2-9}{solid, black, 0.03em},",
    "hline{3}={1-9}{solid, black, 0.05em},",
    "hline{1}={1-9}{solid, black, 0.08em},",
    "hline{9}={1-9}{solid, black, 0.08em},",
    "cell{1}{2}={c=4}{halign=c},",
    "cell{1}{6}={c=4}{halign=c},",
    "cell{3}{1}={c=9}{halign=l},",
    "cell{2-8}{2-9}={}{halign=c},",
    "}",
    "& House Sales &  &  &  & House Rentals &  &  &  \\\\",
    window_row("", effects$measure),
    window_row(paste0("\\textbf{Property controls + ", FE_BLOCKS[[PREFERRED_COLUMN]], "}"), blank),
    window_row("{Spills per week (avg.) \\\\ $\\times$ log (SAS measure)}",
               paste0(format_window_value(effects$estimate, 3L), stars)),
    window_row("", paste0("(", format_window_value(effects$std_error, 3L), ")")),
    window_row("Implied price effect of 1-SD spills (\\%):", blank),
    window_row("\\quad IQR increase in measure",
               paste0(format_window_value(effects$effect_iqr_pct, 2L), stars)),
    window_row("\\quad 1-SD increase in measure",
               paste0(format_window_value(effects$effect_sd_pct, 2L), stars)),
    "\\end{talltblr}",
    "\\end{table}"
  ), path)
  cat(sprintf("Table exported to: %s\n", path))
}


# ==============================================================================
# 5. Execution
# ==============================================================================

main <- function() {
  initialise_environment()

  cat("Loading SAS national notification series...\n")
  attention <- load_sas_national_quarterly(CONFIG$sas_path)
  transactions <- load_transactions()

  results <- purrr::map(
    CONFIG$radii, run_for_radius, transactions = transactions, attention = attention
  )
  export_radius_table(
    purrr::map_dfr(results, "estimates"),
    radii = CONFIG$radii,
    caption = "SAS Alert Notifications and Property Values: Robustness to House-to-Site Radius",
    label = "tbl:did-sas-alerts-prior-radius-robustness",
    notes = paste0(
      "Each cell is from a separate regression with property controls and the stated fixed ",
      "effects, for properties within the stated radius of an overflow. Spills per week use the ",
      "overflows within the same radius. $A$ is log cumulative national SAS notifications ",
      SAS_TIMING, "."
    ),
    path = out_path("prior_radius_robustness.tex")
  )

  cat("\nEstimating trailing-window notification measures at ", CONFIG$window_radius, "m...\n", sep = "")
  window_results <- results[[match(CONFIG$window_radius, CONFIG$radii)]]
  models_by_measure <- c(
    list(Cumulative = window_results$preferred),
    purrr::map(WINDOW_MEASURES[-1], fit_window_measure, samples = window_results$samples)
  )

  # Price change (%) for a 1-SD higher spill exposure when the measure rises by
  # its IQR or by one SD
  effects <- write_windowed_article_effect_sizes(
    models_by_measure = models_by_measure,
    salience_cols = setNames(rep("attention", length(WINDOW_MEASURES)), names(WINDOW_MEASURES)),
    interaction_term_fn = function(salience_col) INTERACTION,
    margin = "intensive",
    output_path = out_path("windowed_prior_effect_sizes.csv"),
    spill_col = "spill_count_weekly_avg",
    metadata = list(radius = CONFIG$window_radius)
  )
  export_window_table(effects, out_path("windowed_prior.tex"))

  effects |>
    transmute(market, measure, estimate = round(estimate, 4),
              std_error = round(std_error, 4), p_value = round(p_value, 3),
              n = effect_sample_n) |>
    print()

  cat("\nScript completed successfully.\n")
  invisible(NULL)
}

if (sys.nframe() == 0) {
  main()
}
