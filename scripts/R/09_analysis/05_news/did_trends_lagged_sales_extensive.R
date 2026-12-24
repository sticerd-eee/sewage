# ==============================================================================
# Lagged Google Trends Peak DiD (Extensive Margin)
# ==============================================================================
#
# Purpose: Test whether the near-far price gap around sewage overflows changes
#          after the August 2022 peak in public attention at lags of up to four
#          quarters.
#
# Author: Jacopo Olivieri
# Date: 2026-08-06
#
# Inputs:
#   - data/raw/google_trends/google_trends_uk.xlsx
#   - data/processed/house_price.parquet
#   - data/processed/spill_house_lookup.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/zoopla/spill_rental_lookup.parquet
#
# Outputs:
#   - output/tables/did_trends_lagged_sales_extensive.tex
#   - output/tables/did_trends_lagged_sales_extensive_effect_sizes.csv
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
  "readxl",
  "rio",
  "tibble"
)

check_required_packages(REQUIRED_PACKAGES)

source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)

# Shared table formatting and inference helpers
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)

source(
  here::here(
    "scripts", "R", "09_analysis", "05_news",
    "extensive_margin_news_utils.R"
  ),
  local = TRUE
)
source(
  here::here(
    "scripts", "R", "09_analysis", "05_news", "news_lag_utils.R"
  ),
  local = TRUE
)
source(
  here::here(
    "scripts", "R", "09_analysis", "05_news",
    "windowed_article_effect_size_utils.R"
  ),
  local = TRUE
)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  analysis_start_month_id = 1L,
  sales_end_month_id = 48L,
  rental_end_month_id = 36L,
  base_year = 2021L,
  lags = c(0L, 1L, 2L, 4L),
  google_trends_sheet = "united_kingdom",
  comparison = list(
    comparison_id = "1000_vs_1000_2000",
    comparison_label = "0-1000m vs 1000-2000m",
    near_min = 0L,
    near_max = 1000L,
    far_min = 1000L,
    far_max = 2000L
  ),
  google_trends_path = here::here(
    "data", "raw", "google_trends", "google_trends_uk.xlsx"
  ),
  sales_path = here::here("data", "processed", "house_price.parquet"),
  sales_lookup_path = here::here(
    "data", "processed", "spill_house_lookup.parquet"
  ),
  rental_path = here::here(
    "data", "processed", "zoopla", "zoopla_rentals.parquet"
  ),
  rental_lookup_path = here::here(
    "data", "processed", "zoopla", "spill_rental_lookup.parquet"
  ),
  output_path = here::here(
    "output", "tables", "did_trends_lagged_sales_extensive.tex"
  ),
  effect_size_output_path = here::here(
    "output", "tables",
    "did_trends_lagged_sales_extensive_effect_sizes.csv"
  ),
  table_label = "tbl:did-trends-lagged-sales-extensive"
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

#' Build the sales sample once, before assigning lag-specific post indicators
prepare_sales_base_sample <- function(comparison) {
  cat("Loading sales transactions...\n")

  sales <- load_sales_transactions(CONFIG$sales_path) |>
    dplyr::filter(
      !is.na(.data$month_id),
      .data$month_id >= CONFIG$analysis_start_month_id,
      .data$month_id <= CONFIG$sales_end_month_id
    )

  sales_lookup <- load_nearest_distance_lookup(
    path = CONFIG$sales_lookup_path,
    id_col = "house_id",
    max_distance = comparison$far_max
  )

  cat("Creating sales base sample...\n")

  dat <- build_extensive_margin_sample(
    transactions = sales,
    lookup = sales_lookup,
    id_col = "house_id",
    comparison = comparison
  ) |>
    add_calendar_quarter(CONFIG$base_year) |>
    dplyr::mutate(log_price = log(.data$price), trend = (.data$qtr_id - 1) / 4) |>
    dplyr::filter(
      !is.na(.data$lsoa),
      !is.na(.data$month_id),
      !is.na(.data$latitude),
      !is.na(.data$longitude),
      !is.na(.data$property_type),
      !is.na(.data$old_new),
      !is.na(.data$duration),
      is.finite(.data$log_price)
    ) |>
    standardise_sales_estimation_data()

  print_extensive_margin_summary(dat, "Sales", comparison)
  dat
}

#' Build the rental sample once, before assigning lag-specific post indicators
prepare_rental_base_sample <- function(comparison) {
  cat("Loading rental transactions...\n")

  rentals <- load_rental_transactions(CONFIG$rental_path) |>
    dplyr::filter(
      !is.na(.data$month_id),
      .data$month_id >= CONFIG$analysis_start_month_id,
      .data$month_id <= CONFIG$rental_end_month_id
    )

  rental_lookup <- load_nearest_distance_lookup(
    path = CONFIG$rental_lookup_path,
    id_col = "rental_id",
    max_distance = comparison$far_max
  )

  cat("Creating rental base sample...\n")

  dat <- build_extensive_margin_sample(
    transactions = rentals,
    lookup = rental_lookup,
    id_col = "rental_id",
    comparison = comparison
  ) |>
    add_calendar_quarter(CONFIG$base_year) |>
    dplyr::mutate(log_price = log(.data$listing_price), trend = (.data$qtr_id - 1) / 4) |>
    dplyr::filter(
      !is.na(.data$lsoa),
      !is.na(.data$month_id),
      !is.na(.data$latitude),
      !is.na(.data$longitude),
      !is.na(.data$property_type),
      !is.na(.data$bedrooms),
      !is.na(.data$bathrooms),
      is.finite(.data$log_price)
    ) |>
    standardise_rental_estimation_data()

  print_extensive_margin_summary(dat, "Rentals", comparison)
  dat
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

estimate_lag_path <- function(base_sample, peak_qtr_id, market) {
  controls <- switch(
    market,
    sales = "property_type + old_new + duration",
    rentals = "property_type + bedrooms + bathrooms",
    stop("Unknown market: ", market, call. = FALSE)
  )

  models <- vector("list", length(CONFIG$lags))
  names(models) <- paste0("lag_", CONFIG$lags)

  for (lag in CONFIG$lags) {
    dat <- base_sample |>
      dplyr::mutate(
        post = shifted_post_indicator(.data$qtr_id, peak_qtr_id, lag)
      )

    post_start <- peak_qtr_id + lag
    # A cut in a first quarter makes Post constant within a year, so its main
    # effect is absorbed by the time effects and not written.
    post_term <- if ((post_start - 1L) %% 4L == 0L) "" else "post + "
    model_formula <- stats::as.formula(paste0(
      "log_price ~ near_bin + ", post_term, "near_bin:post + near_bin:trend + trend + ", controls,
      " | msoa + year"
    ))

    cat(sprintf(
      "  %s lag %2d: post starts at qtr_id %d; N = %s\n",
      tools::toTitleCase(market),
      lag,
      post_start,
      format(nrow(dat), big.mark = ",")
    ))

    models[[paste0("lag_", lag)]] <- fixest::feols(
      model_formula,
      data = dat,
      vcov = spatial_vcov(),
      lean = TRUE
    )
  }

  models
}


# ==============================================================================
# 4. Table and Results Export
# ==============================================================================

export_table <- function(sales_models, rental_models, comparison, peak_info) {
  cat("\nExporting primary regression table...\n")

  table_models <- list(
    "Sales: lag 0" = sales_models$lag_0,
    "Sales: lag 1" = sales_models$lag_1,
    "Sales: lag 2" = sales_models$lag_2,
    "Sales: lag 4" = sales_models$lag_4,
    "Rentals: lag 0" = rental_models$lag_0
  )

  gof_map <- tibble::tribble(
    ~raw, ~clean, ~fmt,
    "nobs", "Observations", 0,
    "adj.r.squared", "Adj. R-squared", 3
  )
  add_rows <- tibble::tribble(
    ~term, ~`Sales: lag 0`, ~`Sales: lag 1`, ~`Sales: lag 2`,
    ~`Sales: lag 4`, ~`Rentals: lag 0`,
    "Property controls", "Yes", "Yes", "Yes", "Yes", "Yes",
    "Location FE", "MSOA", "MSOA", "MSOA", "MSOA", "MSOA",
    "Linear time trend", "Yes", "Yes", "Yes", "Yes", "Yes",
    "Time FE", "Year", "Year", "Year", "Year", "Year"
  )
  attr(add_rows, "position") <- "coef_end"

  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table reports the ",
    "coefficient on Near bin $\\\\times$ Post from the preferred extensive-margin ",
    "specification. ",
    comparison_note_text(comparison),
    "Post is based on the Google Trends peak in ", peak_info$peak_date,
    " (2022 Q3); lag $L$ shifts the post threshold forward by $L$ quarters. Sales use ",
    "2021 Q1--2024 Q4 and rentals use 2021 Q1--2023 Q4. ",
    "The lag-4 threshold leaves six sales post quarters but only two rental post ",
    "quarters. Treatment is proximity to a mapped overflow, so annual reporting ",
    "gaps do not affect classification. The ",
    "rental column is the contemporaneous benchmark; rental lag paths are ",
    "reported in the component results file. All models include property ",
    "controls, MSOA fixed effects, year fixed effects, and a linear time trend. At lag 2 the Post period ",
    "starts in 2023 Q1, so the year fixed effects absorb the Post coefficient and its ",
    "cell is blank. ",
    spec_trend_note(), " ", near_trend_note(), " ",
    spatial_se_note(),
    " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  table_latex <- modelsummary::modelsummary(
    table_models,
    output = "latex",
    escape = FALSE,
    estimate = "{estimate}{stars}",
    statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table,
    coef_map = c(
      "near_bin:post" = "{Near bin \\\\ $\\times$ Post}",
      "near_bin:trend" = "{Near bin \\\\ $\\times$ trend}",
      "post" = "Post"
    ),
    gof_map = gof_map,
    add_rows = add_rows,
    notes = " ",
    title = paste0(
      "Lagged Public Attention and Property Values: Extensive Margin (",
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

model_result_row <- function(model, market, lag) {
  coef_stats <- extract_fixest_term(model, "near_bin:post")
  critical_value <- stats::qnorm(0.975)

  tibble::tibble(
    margin = "extensive",
    market = market,
    measure = "post",
    radius = 1000L,
    lag = as.integer(lag),
    sample = "full",
    estimate = coef_stats[["estimate"]],
    std_error = coef_stats[["std_error"]],
    conf_low = coef_stats[["estimate"]] -
      critical_value * coef_stats[["std_error"]],
    conf_high = coef_stats[["estimate"]] +
      critical_value * coef_stats[["std_error"]],
    p_value = coef_stats[["p_value"]],
    n = as.integer(stats::nobs(model))
  )
}

export_effect_sizes <- function(sales_models, rental_models) {
  rows <- list()
  row_id <- 0L

  for (market in c("sales", "rentals")) {
    market_models <- if (market == "sales") sales_models else rental_models
    for (lag in CONFIG$lags) {
      row_id <- row_id + 1L
      rows[[row_id]] <- model_result_row(
        model = market_models[[paste0("lag_", lag)]],
        market = market,
        lag = lag
      )
    }
  }

  out <- dplyr::bind_rows(rows)

  ensure_output_dir(CONFIG$effect_size_output_path)
  utils::write.csv(
    out,
    CONFIG$effect_size_output_path,
    row.names = FALSE,
    na = ""
  )
  cat(sprintf(
    "Component results exported to: %s\n",
    CONFIG$effect_size_output_path
  ))

  invisible(out)
}


# ==============================================================================
# 5. Execution
# ==============================================================================

main <- function() {
  comparison <- validate_comparison_config(CONFIG$comparison, allow_adjacent = TRUE)
  peak_info <- load_google_trends_peak(
    path = CONFIG$google_trends_path,
    sheet = CONFIG$google_trends_sheet,
    base_year = CONFIG$base_year
  )
  # The table note names 2022 Q3 and counts the post quarters at lag 4.
  stopifnot(peak_info$peak_qtr_id == 7L)

  cat(sprintf(
    "Google Trends peak: %s (month_id = %d)\n",
    peak_info$peak_date,
    peak_info$peak_month_id
  ))

  sales_base <- prepare_sales_base_sample(comparison)
  rental_base <- prepare_rental_base_sample(comparison)

  cat("\nEstimating full-sample sales lag path...\n")
  sales_models <- estimate_lag_path(sales_base, peak_info$peak_qtr_id, "sales")
  cat("\nEstimating full-sample rental placebo lag path...\n")
  rental_models <- estimate_lag_path(
    rental_base,
    peak_info$peak_qtr_id,
    "rentals"
  )

  export_table(sales_models, rental_models, comparison, peak_info)
  export_effect_sizes(sales_models, rental_models)

  cat("\nScript completed successfully.\n")

  invisible(list(
    table_path = CONFIG$output_path,
    effect_size_path = CONFIG$effect_size_output_path,
    sales_models = sales_models,
    rental_models = rental_models
  ))
}

if (sys.nframe() == 0) {
  main()
}
