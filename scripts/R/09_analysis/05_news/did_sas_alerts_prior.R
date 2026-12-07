# ==============================================================================
# SAS Alerts DiD Analysis (Cumulative National Notifications) - Prior to Sale/Rental
# ==============================================================================
#
# Purpose: Does cumulative SAS attention amplify the capitalization of sewage
#          spill exposure into house prices? Mirrors did_articles_prior.R, with
#          LexisNexis articles replaced by national SAS notifications (England,
#          January 2021 to the end of the quarter before the transaction
#          quarter, clean_sas_alerts.R).
#
#          Runs for every radius in RADII. At WINDOW_RADIUS, a compact table adds
#          trailing 1/2/4-quarter windows.
#
# Author: Thoriq Akbar
# Date: 2026-11-02
# Date Modified: 2026-12-07
#
# Inputs:
#   - data/processed/sas/sas_national_monthly.parquet
#   - data/processed/cross_section/sales/prior_to_sale/
#   - data/processed/cross_section/rentals/prior_to_rental/
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#
# Outputs (output/tables/):
#   - did_sas_alerts_prior_<RAD>m.tex (one per radius in RADII)
#   - did_sas_alerts_prior_radius_robustness.tex
#   - did_sas_alerts_windowed_prior.tex
#   - did_sas_alerts_windowed_prior_effect_sizes.csv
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
  "tibble",
  "tinytable"
)


# ==============================================================================
# 1. Configuration
# ==============================================================================
# Radii (m) to run, one table each
RADII <- c(250L, 500L, 1000L)
# Radius for the windowed-measure table
WINDOW_RADIUS <- 250L
stopifnot(WINDOW_RADIUS %in% RADII)

PATH_SAS_NATIONAL <- here::here("data", "processed", "sas", "sas_national_monthly.parquet")


# ==============================================================================
# 2. Package Management
# ==============================================================================
check_required_packages(REQUIRED_PACKAGES)
suppressPackageStartupMessages(library(dplyr))

# Shared table formatting helpers
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
# Quarterly series builder and effect sizes from the LexisNexis analysis
source(here::here("scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news", "windowed_article_effect_size_utils.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news", "sas_spec_utils.R"), local = TRUE)

output_dir <- here::here("output", "tables")
dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)

# Cumulative measure plus trailing windows (column names in `attention`)
WINDOW_MEASURES <- c(
  Cumulative = "log_cum_notif",
  setNames(paste0("log_notif_", SAS_WINDOWS, "q"), paste0(SAS_WINDOWS, "q"))
)

# Effect sizes for the preferred column only (overrides the MSOA/LSOA pair)
windowed_article_preferred_model_specs <- list(
  sale = list(market = "sales", fixed_effects = PREFERRED_COLUMN),
  rent = list(market = "rentals", fixed_effects = PREFERRED_COLUMN)
)


# ==============================================================================
# 3. Helper Functions
# ==============================================================================

#' Fit the MAIN_COLUMNS layout for one market
fit_ladder <- function(data, controls) {
  fit_columns(data, "spill_count_weekly_avg + attention + spill_count_weekly_avg:attention",
              paste(controls, collapse = " + "), MAIN_COLUMNS)
}

#' Attach one attention measure as the `attention` column
with_attention <- function(data, measure) {
  data |>
    mutate(attention = .data[[measure]]) |>
    filter(is.finite(attention))
}


# ==============================================================================
# 4. Radius-independent data preparation (loaded once)
# ==============================================================================

# 4.1 Load SAS notification series and build attention measures ----------------
cat("Loading SAS national notification series...\n")

attention <- load_sas_national_quarterly(PATH_SAS_NATIONAL)
stopifnot(all(unname(WINDOW_MEASURES) %in% names(attention)))

cat(sprintf("  Log cumulative notifications range: %.2f to %.2f\n",
            min(attention$log_cum_notif), max(attention$log_cum_notif)))

# 4.2 Load house price data for property characteristics ----------------------
cat("Loading house price data...\n")

sales <- arrow::read_parquet(here::here("data", "processed", "house_price.parquet")) |>
  mutate(
    property_type = forcats::as_factor(property_type),
    old_new = forcats::as_factor(old_new),
    duration = forcats::as_factor(duration)
  )

cat(sprintf("  Loaded %d transactions\n", nrow(sales)))

# 4.3 Load rental data for property characteristics ---------------------------
cat("Loading rental transactions...\n")

rentals <- arrow::read_parquet(here::here("data", "processed", "zoopla", "zoopla_rentals.parquet")) |>
  mutate(property_type = forcats::as_factor(property_type))

cat(sprintf("  Loaded %d rental transactions\n", nrow(rentals)))

# Goodness of fit map (radius-independent)
gof_map <- tibble::tribble(
  ~raw, ~clean, ~fmt,
  "nobs", "Observations", 0,
  "adj.r.squared", "Adj. R-squared", 3
)

sale_controls <- c("property_type", "old_new", "duration")
rent_controls <- c("property_type", "bedrooms", "bathrooms")

# Measure description shared by the table notes
SAS_MEASURE_NOTE <- paste0("$\\\\log (\\\\text{SAS notifications})$ is the natural logarithm of the cumulative number of Surfers Against Sewage subscriber notifications at Safer Seas and Rivers Service locations in England ", SAS_TIMING, ". Notifications are reconstructed from SAS spill records: an alert stays live until 48 hours after a spill ends and a notification is sent only when a spill starts while no alert is live (spills without a recorded end are live for 48 hours from their start, and Yorkshire Water spills with a recorded duration under 5 minutes are excluded). Southern Water, whose alerts are model-based, uses a 24-hour window from the last notification.")


# ==============================================================================
# 5. Analysis data by radius
# ==============================================================================
build_analysis_data <- function(RAD) {
  cat("\n========================== Radius:", RAD, "m ==========================\n")

  # 5.1 Sales (prior to sale) -------------------------------------------------
  dat_cs_sales <- arrow::open_dataset(
    here::here("data", "processed", "cross_section", "sales", "prior_to_sale")
  ) |>
    filter(radius == RAD) |>
    select(house_id, spill_count_weekly_avg, n_spill_sites) |>
    collect() |>
    filter(n_spill_sites > 0L)

  # The attention join drops 2021 Q1, which has no prior-quarter stock
  dat_sale <- dat_cs_sales |>
    inner_join(sales, by = "house_id") |>
    inner_join(attention, by = "qtr_id") |>
    mutate(log_price = log(price)) |>
    filter(
      month_id >= 1L,
      month_id <= 48L,
      !is.na(spill_count_weekly_avg),
      !is.na(lsoa),
      !is.na(latitude),
      !is.na(longitude),
      !is.na(property_type),
      !is.na(old_new),
      !is.na(duration),
      is.finite(log_price)
    ) |>
    mutate(
      lsoa = forcats::fct_drop(forcats::as_factor(lsoa)),
      msoa = forcats::fct_drop(forcats::as_factor(msoa)),
      property_type = forcats::fct_drop(property_type),
      old_new = forcats::fct_drop(old_new),
      duration = forcats::fct_drop(duration)
    ) |>
    add_time_vars(48L)

  cat(sprintf("  Final sales dataset: %d transactions\n", nrow(dat_sale)))

  # 5.2 Rentals (prior to rental) ---------------------------------------------
  dat_cs_rentals <- arrow::open_dataset(
    here::here("data", "processed", "cross_section", "rentals", "prior_to_rental")
  ) |>
    filter(radius == RAD) |>
    select(rental_id, spill_count_weekly_avg, n_spill_sites) |>
    collect() |>
    filter(n_spill_sites > 0L)

  dat_rent <- dat_cs_rentals |>
    inner_join(rentals, by = "rental_id") |>
    inner_join(attention, by = "qtr_id") |>
    mutate(log_price = log(listing_price)) |>
    filter(
      month_id >= 1L,
      month_id <= 36L,  # no 2024 rental data
      !is.na(spill_count_weekly_avg),
      !is.na(lsoa),
      !is.na(latitude),
      !is.na(longitude),
      !is.na(property_type),
      !is.na(bedrooms),
      !is.na(bathrooms),
      is.finite(log_price)
    ) |>
    mutate(
      lsoa = forcats::fct_drop(forcats::as_factor(lsoa)),
      msoa = forcats::fct_drop(forcats::as_factor(msoa)),
      property_type = forcats::fct_drop(property_type)
    ) |>
    add_time_vars(36L)

  cat(sprintf("  Final rental dataset: %d transactions\n", nrow(dat_rent)))

  list(sale = dat_sale, rent = dat_rent)
}


# ==============================================================================
# 6. Per-radius analysis (cumulative measure)
# ==============================================================================
run_for_radius <- function(RAD) {
  dat <- build_analysis_data(RAD)

  cat("\nEstimating regression models...\n")
  models_sale <- fit_ladder(with_attention(dat$sale, "log_cum_notif"), sale_controls)
  models_rent <- fit_ladder(with_attention(dat$rent, "log_cum_notif"), rent_controls)
  k <- length(MAIN_COLUMNS)

  # Coefficient labels
  coef_labels <- c(
    "spill_count_weekly_avg" = "Spills per week (avg.)",
    "attention" = "$\\log (\\text{SAS notifications})$",
    "spill_count_weekly_avg:attention" = "{Spills per week (avg.) \\\\ $\\times$ $\\log (\\text{SAS notifications})$}"
  )

  add_rows <- columns_add_rows(MAIN_COLUMNS)

  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} The sample includes all properties within ", RAD, "m of a storm overflow in England, ", SAS_PERIOD, " (no 2024 rental data are available). The dependent variable is the log transaction price for sales (columns 1--", k, ") or the log weekly asking rent for rentals (columns ", k + 1L, "--", 2L * k, "). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded across all overflows within ", RAD, "m from January 2021 to the transaction date. Observations with incomplete annual reporting within ", RAD, "m (including overflows that stopped reporting and left the register) are excluded. ", SAS_MEASURE_NOTE, " Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales, and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  panels <- market_panels(models_sale, models_rent)

  table_latex <- modelsummary::modelsummary(
    panels,
    shape = "cbind",
    output = "latex",
    escape = FALSE,
    estimate = "{estimate}{stars}",
    statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table,
    coef_map = coef_labels,
    gof_map = gof_map,
    add_rows = add_rows,
    notes = " ",
    title = "Effect of Sewage Spills on Property Values: Log Cumulative SAS Alert Notifications (Prior to Transaction)"
  )

  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0("tbl:did-sas-alerts-prior-", RAD, "m"),
    notes = custom_notes
  )

  output_path <- file.path(output_dir, paste0("did_sas_alerts_prior_", RAD, "m.tex"))
  writeLines(table_latex, output_path)
  cat(sprintf("LaTeX table exported to: %s\n", output_path))

  # Location-FE columns for the cross-radius table, data kept for the windowed table
  list(
    estimates = bind_rows(
      tidy_columns(models_sale[names(FE_BLOCKS)], "spill_count_weekly_avg:attention",
                   market = "sales", radius = RAD),
      tidy_columns(models_rent[names(FE_BLOCKS)], "spill_count_weekly_avg:attention",
                   market = "rentals", radius = RAD)
    ),
    preferred = list(sale = models_sale[[PREFERRED_COLUMN]], rent = models_rent[[PREFERRED_COLUMN]]),
    data = if (RAD == WINDOW_RADIUS) dat else NULL
  )
}


# ==============================================================================
# 7. Run for all radii and cross-radius robustness summary
# ==============================================================================
results_by_radius <- purrr::map(RADII, run_for_radius)
names(results_by_radius) <- paste0(RADII, "m")

cat("\nBuilding cross-radius robustness summary...\n")

# S x A across radii, one block per location-FE column
radius_cells <- purrr::map_dfr(results_by_radius, "estimates") |>
  mutate(
    block = FE_BLOCKS[.data$column],
    row = "Spills per week $\\times$ $A$",
    col = (.data$market == "rentals") * length(RADII) + match(.data$radius, RADII)
  ) |>
  arrange(match(.data$column, names(FE_BLOCKS)))
write_compact_table(
  radius_cells,
  header = c(paste0("& House Sales", strrep(" &", length(RADII) - 1L),
                    " & House Rentals", strrep(" &", length(RADII) - 1L), " \\\\"),
             paste0("& ", paste(rep(paste0(RADII, "m"), 2L), collapse = " & "), " \\\\")),
  n_header = 2L,
  caption = "SAS Alert Notifications and Property Values: Robustness to House-to-Site Radius",
  label = "tbl:did-sas-alerts-prior-radius-robustness",
  notes = paste0(
    "Each cell is from a separate regression with property controls and the stated fixed ",
    "effects, for properties within the stated radius of an overflow. Spills per week use the ",
    "overflows within the same radius. $A$ is log cumulative national SAS notifications ",
    SAS_TIMING, ". Conley standard errors with a 1 km cutoff in parentheses."
  ),
  path = file.path(output_dir, "did_sas_alerts_prior_radius_robustness.tex"),
  spec_extra = c(sprintf("cell{1}{2}={c=%d}{halign=c},", length(RADII)),
                 sprintf("cell{1}{%d}={c=%d}{halign=c},", length(RADII) + 2L, length(RADII))),
  show_n = TRUE
)


# ==============================================================================
# 8. Windowed notification measures
# ==============================================================================
cat("\nEstimating windowed notification measures at ", WINDOW_RADIUS, "m...\n", sep = "")

dat_window <- results_by_radius[[paste0(WINDOW_RADIUS, "m")]]$data

preferred_column <- purrr::keep(MAIN_COLUMNS, ~ .x$id == PREFERRED_COLUMN)

fit_preferred <- function(data, controls, measure) {
  fit_columns(with_attention(data, measure),
              "spill_count_weekly_avg + attention + spill_count_weekly_avg:attention",
              paste(controls, collapse = " + "), preferred_column)[[1]]
}

models_by_measure <- purrr::map(WINDOW_MEASURES, function(measure) {
  list(
    sale = fit_preferred(dat_window$sale, sale_controls, measure),
    rent = fit_preferred(dat_window$rent, rent_controls, measure)
  )
})

# The cumulative column must reproduce the main table's preferred models
stopifnot(isTRUE(all.equal(
  coef(models_by_measure$Cumulative$sale),
  coef(results_by_radius[[paste0(WINDOW_RADIUS, "m")]]$preferred$sale)
)))

# Price change (%) for a 1-SD higher spill exposure when the measure rises by its
# IQR or by one SD, as in the LexisNexis windowed effect sizes
effects <- write_windowed_article_effect_sizes(
  models_by_measure = models_by_measure,
  salience_cols = setNames(rep("attention", length(WINDOW_MEASURES)), names(WINDOW_MEASURES)),
  interaction_term_fn = function(salience_col) "spill_count_weekly_avg:attention",
  margin = "intensive",
  output_path = file.path(output_dir, "did_sas_alerts_windowed_prior_effect_sizes.csv"),
  spill_col = "spill_count_weekly_avg",
  metadata = list(radius = WINDOW_RADIUS)
)

# Rounded zeros print as 0, not -0.000
format_window_value <- function(x, digits) {
  x <- round(x, digits)
  x[x == 0] <- 0
  sprintf(paste0("%.", digits, "f"), x)
}

#' One table row of cells: sales then rentals, measures in WINDOW_MEASURES order
window_cells <- function(fe, value_col, digits, se_col = NULL) {
  cells <- character()
  for (market in c("sales", "rentals")) {
    for (measure in names(WINDOW_MEASURES)) {
      row <- filter(effects, .data$market == .env$market,
                    .data$fixed_effects == fe, .data$measure == .env$measure)
      stopifnot(nrow(row) == 1L)
      cells <- c(cells, if (is.null(se_col)) {
        paste0(format_window_value(row[[value_col]], digits), significance_stars(row$p_value))
      } else {
        paste0("(", format_window_value(row[[se_col]], digits), ")")
      })
    }
  }
  cells
}

window_row <- function(label, cells) paste0(paste(c(label, cells), collapse = " & "), " \\\\")

fe_block <- function(fe, label) {
  c(
    window_row(paste0("\\textbf{", label, "}"), rep("", 8L)),
    window_row("{Spills per week (avg.) \\\\ $\\times$ log (SAS measure)}", window_cells(fe, "estimate", 3L)),
    window_row("", window_cells(fe, "std_error", 3L, se_col = "std_error")),
    window_row("Implied price effect of 1-SD spills (\\%):", rep("", 8L)),
    window_row("\\quad IQR increase in measure", window_cells(fe, "effect_iqr_pct", 2L)),
    window_row("\\quad 1-SD increase in measure", window_cells(fe, "effect_sd_pct", 2L))
  )
}

window_latex <- c(
  "\\begin{table}[H]",
  "\\centering",
  "\\begin{talltblr}[",
  "caption={SAS Notifications: Cumulative vs Trailing-Window Measures},",
  "label={tbl:did-sas-alerts-windowed-prior},",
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
  window_row("", rep(names(WINDOW_MEASURES), 2L)),
  fe_block(PREFERRED_COLUMN, paste("Property controls +", FE_BLOCKS[[PREFERRED_COLUMN]])),
  "\\end{talltblr}",
  "\\end{table}"
)

window_path <- file.path(output_dir, "did_sas_alerts_windowed_prior.tex")
writeLines(window_latex, window_path)
cat(sprintf("Table exported to: %s\n", window_path))

# Console summary of the interaction across measures
effects |>
  transmute(market, measure, estimate = round(estimate, 4),
            std_error = round(std_error, 4), p_value = round(p_value, 3),
            n = effect_sample_n) |>
  print()

cat("\nScript completed successfully.\n")
