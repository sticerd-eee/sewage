# ==============================================================================
# News/Information DiD Analysis (Cumulative Article Count, Extensive Margin)
# ==============================================================================
#
# Purpose: Estimate whether cumulative media coverage changes the price gap
#          between properties nearer to versus farther from the nearest sewage
#          overflow. Treatment is configurable proximity to the nearest mapped
#          overflow rather than realised spill intensity.
#
# Author: Jacopo Olivieri
# Date: 2026-04-07
# Date Modified: 2026-12-21
#
# Inputs:
#   - data/processed/lexis_nexis/monthly_search_hits.parquet
#   - data/processed/house_price.parquet
#   - data/processed/spill_house_lookup.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/zoopla/spill_rental_lookup.parquet
#   - scripts/R/09_analysis/05_news/extensive_margin_news_utils.R
#
# Outputs:
#   - output/tables/did_articles_prior_extensive.tex
#   - output/tables/did_articles_prior_extensive_radius_robustness.tex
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
  "glue",
  "here",
  "modelsummary",
  "rio",
  "tibble"
)

check_required_packages(REQUIRED_PACKAGES)

# Shared table formatting and inference helpers
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)

source(
  here::here("scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"),
  local = TRUE
)

source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)

# Shared cross-radius robustness-table builder
source(here::here("scripts", "R", "09_analysis", "utils_radius_robustness_table.R"))


# ==============================================================================
# 1. Configuration
# ==============================================================================
CONFIG <- list(
  analysis_start_month_id = 1L,
  sales_end_month_id = 48L,
  rental_end_month_id = 36L,
  comparison = list(
    comparison_id = "1000_vs_1000_2000",
    comparison_label = "0-1000m vs 1000-2000m",
    near_min = 0L,
    near_max = 1000L,
    far_min = 1000L,
    far_max = 2000L
  ),
  article_path = here::here(
    "data", "processed", "lexis_nexis", "monthly_search_hits.parquet"
  ),
  sales_path = here::here("data", "processed", "house_price.parquet"),
  sales_lookup_path = here::here("data", "processed", "spill_house_lookup.parquet"),
  rental_path = here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
  rental_lookup_path = here::here(
    "data", "processed", "zoopla", "spill_rental_lookup.parquet"
  ),
  output_path = here::here("output", "tables", "did_articles_prior_extensive.tex"),
  table_label = "tbl:did-articles-prior-extensive"
)


# ==============================================================================
# 2. Package Management
# ==============================================================================
initialise_environment <- function() {
  invisible(lapply("dplyr", function(pkg) {
    suppressPackageStartupMessages(library(pkg, character.only = TRUE))
  }))
}


# ==============================================================================
# 3. Data Preparation
# ==============================================================================

#' Prepare the sales estimation sample
#'
#' @param comparison Validated comparison config.
#' @param articles Article-count panel from `load_quarterly_articles_data()`.
#' @return Tibble ready for estimation.
prepare_sales_analysis_data <- function(comparison, articles) {
  cat("Loading sales transactions...\n")

  sales <- load_sales_transactions(CONFIG$sales_path) |>
    filter(
      !is.na(.data$month_id),
      .data$month_id >= CONFIG$analysis_start_month_id,
      .data$month_id <= CONFIG$sales_end_month_id
    )

  sales_lookup <- load_nearest_distance_lookup(
    path = CONFIG$sales_lookup_path,
    id_col = "house_id",
    max_distance = comparison$far_max
  )

  cat("Creating sales analysis dataset...\n")

  dat <- build_extensive_margin_sample(
    transactions = sales,
    lookup = sales_lookup,
    id_col = "house_id",
    comparison = comparison
  ) |>
    inner_join(
      articles |>
        select("qtr_id", "cumulative_articles", "log_cumulative_articles"),
      by = "qtr_id"
    ) |>
    mutate(
      log_price = log(.data$price),
      trend = (.data$qtr_id - 1) / 4
    ) |>
    filter(
      is.finite(.data$log_cumulative_articles),
      !is.na(.data$lsoa),
      !is.na(.data$month_id),
      !is.na(.data$latitude),
      !is.na(.data$longitude),
      !is.na(.data$property_type),
      !is.na(.data$old_new),
      !is.na(.data$duration),
      is.finite(.data$log_price)
    ) |>
    add_district_year() |>
    standardise_sales_estimation_data()

  cat(sprintf("  Article counts: %d quarters\n", nrow(articles)))
  print_extensive_margin_summary(dat, "Sales", comparison)
  cat(sprintf(
    "    Log cumulative articles: mean = %.2f, sd = %.2f\n",
    mean(dat$log_cumulative_articles, na.rm = TRUE),
    stats::sd(dat$log_cumulative_articles, na.rm = TRUE)
  ))

  dat
}

#' Prepare the rental estimation sample
#'
#' @param comparison Validated comparison config.
#' @param articles Article-count panel from `load_quarterly_articles_data()`.
#' @return Tibble ready for estimation.
prepare_rental_analysis_data <- function(comparison, articles) {
  cat("Loading rental transactions...\n")

  rentals <- load_rental_transactions(CONFIG$rental_path) |>
    filter(
      !is.na(.data$month_id),
      .data$month_id >= CONFIG$analysis_start_month_id,
      .data$month_id <= CONFIG$rental_end_month_id
    )

  rental_lookup <- load_nearest_distance_lookup(
    path = CONFIG$rental_lookup_path,
    id_col = "rental_id",
    max_distance = comparison$far_max
  )

  cat("Creating rental analysis dataset...\n")

  dat_rental <- build_extensive_margin_sample(
    transactions = rentals,
    lookup = rental_lookup,
    id_col = "rental_id",
    comparison = comparison
  ) |>
    inner_join(
      articles |>
        select("qtr_id", "cumulative_articles", "log_cumulative_articles"),
      by = "qtr_id"
    ) |>
    mutate(
      log_price = log(.data$listing_price),
      trend = (.data$qtr_id - 1) / 4
    ) |>
    filter(
      is.finite(.data$log_cumulative_articles),
      !is.na(.data$lsoa),
      !is.na(.data$month_id),
      !is.na(.data$latitude),
      !is.na(.data$longitude),
      !is.na(.data$property_type),
      !is.na(.data$bedrooms),
      !is.na(.data$bathrooms),
      is.finite(.data$log_price)
    ) |>
    add_district_year() |>
    standardise_rental_estimation_data()

  print_extensive_margin_summary(dat_rental, "Rentals", comparison)
  cat(sprintf(
    "    Log cumulative articles: mean = %.2f, sd = %.2f\n",
    mean(dat_rental$log_cumulative_articles, na.rm = TRUE),
    stats::sd(dat_rental$log_cumulative_articles, na.rm = TRUE)
  ))

  dat_rental
}


# ==============================================================================
# 4. Estimation
# ==============================================================================

#' Estimate the extensive-margin articles models
#'
#' @param dat Sales estimation sample.
#' @param dat_rental Rental estimation sample.
#' @param layout Column layout of `spec_columns()`.
#' @param columns Columns of the layout to estimate.
#' @return List with `sales` and `rentals`, each a list of fitted `fixest`
#'   models in column order.
estimate_models <- function(dat, dat_rental, layout = "main", columns = 1:5) {
  cat("\nEstimating regression models...\n")

  rhs <- paste(
    "near_bin + log_cumulative_articles + near_bin:log_cumulative_articles +",
    "near_bin:trend"
  )
  fit <- function(data, controls) {
    formulas <- spec_formulas("log_price", rhs, controls, layout)[columns]
    lapply(formulas, function(formula) {
      fixest::feols(formula, data = data, vcov = spatial_vcov())
    })
  }

  models <- list(
    sales = fit(dat, "property_type + old_new + duration"),
    rentals = fit(dat_rental, "property_type + bedrooms + bathrooms")
  )

  cat("  Using Conley 1 km SEs\n")

  models
}


# ==============================================================================
# 5. Export Table
# ==============================================================================

#' Export the regression table
#'
#' @param models Named list of fitted models.
#' @param comparison Validated comparison config.
#' @return Output path, invisibly.
export_table <- function(models, comparison) {
  cat("\nExporting regression table...\n")

  coef_labels <- c(
    "near_bin" = "Near bin",
    "log_cumulative_articles" = "$\\log (\\text{Articles})$",
    "near_bin:log_cumulative_articles" = "{Near bin \\\\ $\\times$ $\\log (\\text{Articles})$}",
    "near_bin:trend" = "{Near bin \\\\ $\\times$ trend}"
  )

  gof_map <- tibble::tribble(
    ~raw, ~clean, ~fmt,
    "nobs", "Observations", 0,
    "adj.r.squared", "Adj. R-squared", 3
  )

  add_rows <- spec_add_rows()

  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} ",
    "This table presents hedonic estimates of the relationship between proximity ",
    "to sewage overflows, public attention, and property values. ",
    comparison_note_text(comparison),
    "The sample covers 2021--2024 for sales and 2021--2023 for rentals ",
    "(no 2024 rental data are available). Treatment is proximity to a mapped ",
    "overflow rather than measured spill activity, so annual reporting gaps do ",
    "not affect treatment classification. ",
    "The dependent variable is the log transaction price for sales ",
    "(columns 1--5) or the log weekly asking rent for rentals ",
    "(columns 6--10). Near bin is an indicator equal to one for properties in the ",
    comparison$near_band_label,
    " band and zero for properties in the ",
    comparison$far_band_label,
    " band. $\\\\log (\\\\text{Articles})$ is the natural logarithm of cumulative ",
    "UK news coverage of sewage spills from LexisNexis from March 1989 to the ",
    "end of the quarter before the transaction quarter. Property controls ",
    "include type (flat, semi-detached, terraced, other), new build status, and ",
    "tenure for sales; and type ",
    "(bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for ",
    "rentals. ",
    spec_trend_note(), " ", near_trend_note(), " ",
    spatial_se_note(),
    " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  panels <- list(
    "House Sales" = stats::setNames(models$sales, paste0("(", 1:5, ")")),
    "House Rentals" = stats::setNames(models$rentals, paste0("(", 6:10, ")"))
  )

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
    title = paste0(
      "Effect of Overflow Proximity on Property Values: Log Cumulative Media Coverage ",
      "(Prior to Transaction, ",
      comparison$comparison_label,
      ")"
    )
  )

  table_latex <- patch_modelsummary_latex(
    table_latex = table_latex,
    label = CONFIG$table_label,
    notes = custom_notes
  )

  ensure_output_dir(CONFIG$output_path)
  writeLines(table_latex, CONFIG$output_path)

  cat(sprintf("LaTeX table exported to: %s\n", CONFIG$output_path))

  invisible(CONFIG$output_path)
}


# ==============================================================================
# 5b. Cross-radius robustness (vary exposure radius; control fixed at 1000-2000m)
# ==============================================================================
ROBUSTNESS_RADII <- c(250L, 500L, 1000L)

# Treated = within `rad` m of an overflow; control = fixed 1000-2000m band.
# Built directly (not via validate_comparison_config, which forbids
# near_max == far_min) so the 1000m treated band can abut the control with no gap.
build_comparison_for_radius <- function(rad) {
  list(
    comparison_id = paste0("0_", rad, "_vs_1000_2000"),
    comparison_label = paste0("0-", rad, "m vs 1000-2000m"),
    near_min = 0L,
    near_max = as.integer(rad),
    far_min = 1000L,
    far_max = 2000L,
    near_band_label = paste0("0-", rad, "m"),
    far_band_label = "1000-2000m"
  )
}

run_radius_robustness <- function(articles) {
  cat("\nBuilding cross-radius robustness summary (extensive margin)...\n")

  models_by_radius <- lapply(ROBUSTNESS_RADII, function(rad) {
    comparison_rad <- build_comparison_for_radius(rad)
    dat <- prepare_sales_analysis_data(comparison_rad, articles)
    dat_rental <- prepare_rental_analysis_data(comparison_rad, articles)
    msoa <- estimate_models(dat, dat_rental, columns = HEADLINE_COLUMN)
    lsoa <- estimate_models(dat, dat_rental, layout = "lsoa", columns = HEADLINE_COLUMN)
    list(
      sale_msoa = msoa$sales[[1]], sale_lsoa = lsoa$sales[[1]],
      rent_msoa = msoa$rentals[[1]], rent_lsoa = lsoa$rentals[[1]]
    )
  })
  names(models_by_radius) <- paste0(ROBUSTNESS_RADII, "m")

  custom_notes_summary <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table summarises the robustness of the extensive-margin cumulative media coverage estimates to how overflow proximity is defined. In each column the treated group is properties within the stated distance (250m, 500m, or 1000m) of a storm overflow and the control group is properties 1000--2000m away (England, 2021--2024 for sales and 2021--2023 for rentals; no 2024 rental data are available). Treatment is proximity to a mapped overflow rather than measured spill activity, so annual reporting gaps do not affect treatment classification. Each cell is the coefficient on the interaction between the near indicator and $\\\\log (\\\\text{Articles})$, the natural logarithm of cumulative UK news coverage of sewage spills from March 1989 to the end of the quarter before the transaction quarter, from the specification including property controls, the stated location fixed effects, year fixed effects, and a linear trend interacted with the near indicator, estimated separately for house sale prices (log transaction price) and house rentals (log weekly asking rent). Property controls include type, new build status, and tenure for sales; and type, bedrooms, and bathrooms for rentals. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  write_radius_robustness_table(
    models_by_radius = models_by_radius,
    radii            = ROBUSTNESS_RADII,
    coef_map         = c(
      "near_bin:log_cumulative_articles" =
        "{Near bin \\\\ $\\times$ $\\log (\\text{Articles})$}"
    ),
    custom_notes     = custom_notes_summary,
    label            = "tbl:did-articles-prior-extensive-radius-robustness",
    title            = "Media Coverage and Property Values: Robustness to Exposure Radius (Log Cumulative Coverage, Extensive Margin)",
    output_path      = here::here("output", "tables", "did_articles_prior_extensive_radius_robustness.tex"),
    fmt              = fmt_table,
    escape           = FALSE
  )
  cat("  Wrote: did_articles_prior_extensive_radius_robustness.tex\n")
}


# ==============================================================================
# 6. Main Workflow
# ==============================================================================
main <- function() {
  initialise_environment()

  comparison <- validate_comparison_config(CONFIG$comparison, allow_adjacent = TRUE)
  articles <- load_quarterly_articles_data(
    path = CONFIG$article_path, origin = as.Date("1989-03-01")
  )

  dat <- prepare_sales_analysis_data(comparison, articles)
  dat_rental <- prepare_rental_analysis_data(comparison, articles)
  models <- estimate_models(dat, dat_rental)
  export_table(models, comparison)

  run_radius_robustness(articles)

  cat("\nScript completed successfully.\n")

  invisible(
    list(
      output_path = CONFIG$output_path,
      comparison = comparison$comparison_label
    )
  )
}

if (sys.nframe() == 0) {
  main()
}
