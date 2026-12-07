# ==============================================================================
# SAS Alerts DiD Analysis (National Notifications, Extensive Margin)
# ==============================================================================
#
# Purpose: Does the price gap between properties near to (0-500m) versus far
#          from (1-2km) the nearest storm overflow widen with the national
#          count of Surfers Against Sewage (SAS) notifications?
#
#            log p = b1 Near + k Near x A_t + rho Near x t + X'g + FE + e
#
#          A_t: log cumulative SAS notifications at SSRS locations in England
#          to the end of the quarter before the transaction quarter
#          (clean_sas_alerts.R). Sample as did_articles_prior_extensive.R.
#
# Author: Thoriq Akbar
# Date: 2026-11-02
# Date Modified: 2026-12-07
#
# Inputs:
#   - data/processed/sas/sas_national_monthly.parquet
#   - data/processed/{house_price,spill_house_lookup}.parquet
#   - data/processed/zoopla/{zoopla_rentals,spill_rental_lookup}.parquet
#
# Outputs (output/tables/):
#   - did_sas_alerts_prior_extensive.tex
#   - did_sas_alerts_prior_extensive_time_fe.tex
#   - did_sas_alerts_prior_extensive_robust_{window,band}.tex
#   - did_sas_alerts_prior_extensive_estimates.csv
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
  analysis_start_month_id = 1L,
  sales_end_month_id = 48L,
  rental_end_month_id = 36L,
  comparison = list(
    comparison_id = "500_vs_1000_2000",
    comparison_label = "0-500m vs 1000-2000m",
    near_min = 0L,
    near_max = 500L,
    far_min = 1000L,
    far_max = 2000L
  ),
  # Treated band 0-RAD m against the fixed 1000-2000m control
  robustness_radii = c(250L, 1000L),
  window = 4L,
  sas_path = here::here("data", "processed", "sas", "sas_national_monthly.parquet"),
  sales_path = here::here("data", "processed", "house_price.parquet"),
  sales_lookup_path = here::here("data", "processed", "spill_house_lookup.parquet"),
  rental_path = here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
  rental_lookup_path = here::here(
    "data", "processed", "zoopla", "spill_rental_lookup.parquet"
  ),
  output_dir = here::here("output", "tables")
)

out_path <- function(suffix) {
  file.path(CONFIG$output_dir, paste0("did_sas_alerts_prior_extensive", suffix))
}

CONTROLS <- c(
  sales = "property_type + old_new + duration",
  rentals = "property_type + bedrooms + bathrooms"
)
# A_t main effect absorbed only by year-quarter FE. No main effect of t.
CORE <- "near_bin + attention + near_bin:attention + near_bin:t_c"
TERMS <- c("attention", "near_bin:attention", "near_bin:t_c")

SAS_MEASURE_NOTE <- paste0("$\\\\log (\\\\text{SAS notifications})$ is the natural logarithm of the cumulative number of Surfers Against Sewage subscriber notifications at Safer Seas and Rivers Service locations in England ", SAS_TIMING, ". Notifications are reconstructed from SAS spill records: an alert stays live until 48 hours after a spill ends and a notification is sent only when a spill starts while no alert is live (spills without a recorded end are live for 48 hours from their start, and Yorkshire Water spills with a recorded duration under 5 minutes are excluded). Southern Water, whose alerts are model-based, uses a 24-hour window from the last notification. ")


# ==============================================================================
# 2. Package Management
# ==============================================================================
initialise_environment <- function() {
  invisible(lapply("dplyr", function(pkg) {
    suppressPackageStartupMessages(library(pkg, character.only = TRUE))
  }))
}


# ==============================================================================
# 3. Attention Measures
# ==============================================================================

#' National SAS series by transaction quarter (cumulative and trailing window)
load_sas_attention <- function(path) {
  load_sas_national_quarterly(path) |>
    dplyr::select("qtr_id", "log_cum_notif",
                  log_window_notif = paste0("log_notif_", CONFIG$window, "q"))
}


# ==============================================================================
# 4. Data Preparation
# ==============================================================================

load_market_inputs <- function() {
  cat("Loading sales and rental transactions...\n")
  sales <- load_sales_transactions(CONFIG$sales_path) |>
    filter(
      !is.na(.data$month_id),
      .data$month_id >= CONFIG$analysis_start_month_id,
      .data$month_id <= CONFIG$sales_end_month_id
    )
  rentals <- load_rental_transactions(CONFIG$rental_path) |>
    filter(
      !is.na(.data$month_id),
      .data$month_id >= CONFIG$analysis_start_month_id,
      .data$month_id <= CONFIG$rental_end_month_id
    )

  # Every comparison shares the 2000m far edge, so one lookup serves all
  stopifnot(CONFIG$comparison$far_max == 2000L)
  list(
    sales = sales,
    rentals = rentals,
    sales_lookup = load_nearest_distance_lookup(
      CONFIG$sales_lookup_path, "house_id", CONFIG$comparison$far_max
    ),
    rental_lookup = load_nearest_distance_lookup(
      CONFIG$rental_lookup_path, "rental_id", CONFIG$comparison$far_max
    )
  )
}

#' Near-far estimation sample for one market, with A_t as `attention`
prepare_sample <- function(market, comparison, attention, inputs) {
  if (market == "sales") {
    dat <- build_extensive_margin_sample(inputs$sales, inputs$sales_lookup, "house_id",
                                         comparison) |>
      mutate(log_price = log(.data$price)) |>
      filter(!is.na(.data$property_type), !is.na(.data$old_new), !is.na(.data$duration))
    end <- CONFIG$sales_end_month_id
  } else {
    dat <- build_extensive_margin_sample(inputs$rentals, inputs$rental_lookup, "rental_id",
                                         comparison) |>
      mutate(log_price = log(.data$listing_price)) |>
      filter(!is.na(.data$property_type), !is.na(.data$bedrooms), !is.na(.data$bathrooms))
    end <- CONFIG$rental_end_month_id
  }
  # Drops 2021 Q1, which has no prior-quarter stock
  dat <- dat |>
    inner_join(attention, by = "qtr_id") |>
    mutate(attention = .data$log_cum_notif) |>
    filter(
      !is.na(.data$lsoa), !is.na(.data$month_id),
      !is.na(.data$latitude), !is.na(.data$longitude),
      is.finite(.data$log_price)
    )
  dat <- if (market == "sales") standardise_sales_estimation_data(dat)
         else standardise_rental_estimation_data(dat)
  add_time_vars(dat, end)
}

# Built directly (validate_comparison_config forbids near_max == far_min)
build_comparison_for_radius <- function(rad) {
  list(
    comparison_id = paste0("0_", rad, "_vs_1000_2000"),
    comparison_label = paste0("0-", rad, "m vs 1000-2000m"),
    near_min = 0L, near_max = as.integer(rad), far_min = 1000L, far_max = 2000L,
    near_band_label = paste0("0-", rad, "m"), far_band_label = "1000-2000m"
  )
}


# ==============================================================================
# 5. Estimation
# ==============================================================================

fit_both <- function(samples, columns) {
  purrr::imap(samples, function(d, m) fit_columns(d, CORE, CONTROLS[[m]], columns))
}

tidy_both <- function(models, ...) {
  purrr::imap_dfr(models, function(ms, m) tidy_columns(ms, TERMS, market = m, ...))
}

run_estimation <- function(attention, inputs) {
  comparison <- validate_comparison_config(CONFIG$comparison)
  samples <- purrr::set_names(c("sales", "rentals")) |>
    purrr::map(prepare_sample, comparison = comparison, attention = attention, inputs = inputs)
  for (m in names(samples)) print_extensive_margin_summary(samples[[m]], m, comparison)

  cat("\nEstimating main table...\n")
  main <- fit_both(samples, MAIN_COLUMNS)

  cat("Estimating time-FE grid...\n")
  grid <- fit_both(samples, c(grid_columns("msoa"), grid_columns("lsoa")))

  cat("Estimating robustness variants...\n")
  # From the first window without pre-2021 quarters
  window_samples <- purrr::map(samples, function(d) {
    d |>
      filter(.data$qtr_id > CONFIG$window) |>
      mutate(attention = .data$log_window_notif)
  })
  stopifnot(all(vapply(window_samples, function(d) all(is.finite(d$attention)), TRUE)))
  band <- purrr::map(CONFIG$robustness_radii, function(rad) {
    comp <- build_comparison_for_radius(rad)
    s <- purrr::set_names(c("sales", "rentals")) |>
      purrr::map(prepare_sample, comparison = comp, attention = attention, inputs = inputs)
    fit_both(s, FE_COLUMNS)
  }) |>
    purrr::set_names(paste0("band", CONFIG$robustness_radii))
  robust <- c(list(window = fit_both(window_samples, MAIN_COLUMNS)), band)

  estimates <- bind_rows(
    tidy_both(main, table = "main", variant = "main"),
    tidy_both(grid, table = "time_fe", variant = "main"),
    purrr::imap_dfr(robust, function(ms, v) tidy_both(ms, table = "robustness", variant = v))
  )
  list(main = main, window = robust$window, estimates = estimates, comparison = comparison)
}


# ==============================================================================
# 6. Tables
# ==============================================================================

#' Full two-market table (main, or the trailing-window variant)
export_main_table <- function(models, comparison, path, variant_note = "", title_extra = "",
                              label = "tbl:did-sas-alerts-prior-extensive",
                              period = SAS_PERIOD) {
  k <- length(MAIN_COLUMNS)
  coef_labels <- c(
    "near_bin" = "Near bin",
    "attention" = "$\\log (\\text{SAS notifications})$",
    "near_bin:attention" = "{Near bin \\\\ $\\times$ $\\log (\\text{SAS notifications})$}",
    "near_bin:t_c" = "{Near bin \\\\ $\\times$ trend}"
  )
  gof_map <- tibble::tribble(
    ~raw, ~clean, ~fmt,
    "nobs", "Observations", 0,
    "adj.r.squared", "Adj. R-squared", 3
  )
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} ",
    comparison_note_text(comparison),
    "The sample covers ", period, ". ",
    sprintf("The dependent variable is the log transaction price for sales (columns 1--%d) ", k),
    sprintf("or the log weekly asking rent for rentals (columns %d--%d). ", k + 1L, 2L * k),
    "Near bin is an indicator equal to one for properties in the ",
    comparison$near_band_label, " band and zero for properties in the ",
    comparison$far_band_label, " band. ",
    SAS_MEASURE_NOTE, variant_note, TREND_NOTE,
    "Property controls include type, new build status, and tenure for sales, and type, ",
    "bedrooms, and bathrooms for rentals. ",
    spatial_se_note(),
    " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )
  table_latex <- modelsummary::modelsummary(
    market_panels(models$sales, models$rentals),
    shape = "cbind", output = "latex", escape = FALSE,
    estimate = "{estimate}{stars}", statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table, coef_map = coef_labels, gof_map = gof_map,
    add_rows = columns_add_rows(MAIN_COLUMNS), notes = " ",
    title = paste0(
      "Effect of Overflow Proximity on Property Values: Log Cumulative SAS Alert ",
      "Notifications (", comparison$comparison_label,
      if (nzchar(title_extra)) paste0(", ", title_extra) else "", ")"
    )
  )
  table_latex <- patch_modelsummary_latex(
    table_latex = table_latex, label = label, notes = custom_notes
  )
  ensure_output_dir(path)
  writeLines(table_latex, path)
  cat(sprintf("LaTeX table exported to: %s\n", path))
}

COMPACT_HEADER <- c(
  "& House Sales & & House Rentals & \\\\",
  "& Near $\\times$ $A$ & Near $\\times$ trend & Near $\\times$ $A$ & Near $\\times$ trend \\\\"
)
COMPACT_SPANS <- c("cell{1}{2}={c=2}{halign=c},", "cell{1}{4}={c=2}{halign=c},")
compact_col <- function(market, term) {
  (market == "rentals") * 2L + (term == "near_bin:t_c") + 1L
}

export_time_fe_table <- function(estimates, path) {
  cells <- estimates |>
    filter(.data$table == "time_fe", .data$term != "attention") |>
    mutate(
      loc = sub("_.*", "", .data$column),
      fe = sub("^[a-z]+_", "", .data$column),
      block = paste(toupper(.data$loc), "FE"),
      row = names(TIME_FE_GRID)[match(.data$fe, TIME_FE_GRID)],
      col = compact_col(.data$market, .data$term)
    )
  write_compact_table(
    cells, COMPACT_HEADER, 2L,
    caption = "National SAS Alerts and Property Values: Alternative Time Fixed Effects (Extensive Margin)",
    label = "tbl:did-sas-alerts-prior-extensive-time-fe",
    notes = paste0(
      "Each row is a separate regression of the main specification (Near, Near $\\times$ $A$, ",
      "Near $\\times$ trend, property controls) with the stated location and time fixed ",
      "effects. District is the local authority district, taken from the LSOA name. Calendar ",
      "quarter is the quarter of the year (1 to 4). $A$ is log cumulative national SAS ",
      "notifications. Conley standard errors with a 1 km cutoff in parentheses."
    ),
    path = path, spec_extra = COMPACT_SPANS
  )
}

#' Near x A across near bands (control band fixed at 1000-2000m)
export_band_table <- function(estimates, path) {
  bands <- c(band250 = 250L, main = 500L, band1000 = 1000L)
  cells <- estimates |>
    filter(
      .data$term == "near_bin:attention", .data$column %in% names(FE_BLOCKS),
      (.data$table == "main" & .data$variant == "main") |
        (.data$table == "robustness" & .data$variant %in% names(bands))
    ) |>
    mutate(
      block = FE_BLOCKS[.data$column],
      row = "Near $\\times$ $A$",
      col = (.data$market == "rentals") * 3L + match(.data$variant, names(bands))
    ) |>
    arrange(match(.data$column, names(FE_BLOCKS)))
  write_compact_table(
    cells,
    c("& House Sales & & & House Rentals & & \\\\",
      paste0("& ", paste(rep(paste0("0--", bands, "m"), 2L), collapse = " & "), " \\\\")),
    2L,
    caption = "National SAS Alerts and Property Values: Near Band (Extensive Margin)",
    label = "tbl:did-sas-alerts-prior-extensive-band",
    notes = paste0(
      "Each column changes the near band (main specification: 0--500m), and the control band ",
      "stays 1000--2000m. Each cell is from a separate regression with property controls, ",
      "Near $\\times$ trend and the stated fixed effects. Conley standard errors with a 1 km ",
      "cutoff in parentheses."
    ),
    path = path,
    spec_extra = c("cell{1}{2}={c=3}{halign=c},", "cell{1}{5}={c=3}{halign=c},"),
    show_n = TRUE
  )
}


# ==============================================================================
# 7. Main Workflow
# ==============================================================================
main <- function() {
  initialise_environment()

  attention <- load_sas_attention(CONFIG$sas_path)
  inputs <- load_market_inputs()
  fits <- run_estimation(attention, inputs)

  export_main_table(fits$main, fits$comparison, out_path(".tex"))
  export_time_fe_table(fits$estimates, out_path("_time_fe.tex"))
  export_main_table(
    fits$window, fits$comparison, out_path("_robust_window.tex"),
    variant_note = paste0(
      "Robustness: $A$ counts notifications in the 4 quarters before the transaction quarter ",
      "instead of since January 2021, and the sample starts in 2022 Q1 so that no window uses ",
      "the pre-2021 spill feed, which is incomplete. "
    ),
    title_extra = "Trailing 4-Quarter Notifications",
    period = SAS_WINDOW_PERIOD,
    label = "tbl:did-sas-alerts-prior-extensive-robust-window"
  )
  export_band_table(fits$estimates, out_path("_robust_band.tex"))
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
