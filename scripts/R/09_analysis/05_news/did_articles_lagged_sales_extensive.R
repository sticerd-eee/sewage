# ==============================================================================
# Lagged Cumulative Articles DiD (Extensive Margin)
# ==============================================================================
#
# Purpose: Test whether the near-far price gap around sewage overflows responds
#          to cumulative news coverage at lags of up to four quarters.
#
# Author: Jacopo Olivieri
# Date: 2026-08-06
#
# Inputs:
#   - data/processed/lexis_nexis/monthly_search_hits.parquet
#   - data/processed/house_price.parquet
#   - data/processed/spill_house_lookup.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/zoopla/spill_rental_lookup.parquet
#
# Outputs:
#   - output/tables/did_articles_lagged_sales_extensive.tex
#   - output/tables/did_articles_lagged_sales_extensive_effect_sizes.csv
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
  # 2020 Q1, the quarter that lag 4 reaches from 2021 Q1 (qtr_id 1).
  article_start_qtr_id = -3L,
  lags = c(0L, 1L, 2L, 4L),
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
    "output", "tables", "did_articles_lagged_sales_extensive.tex"
  ),
  effect_size_output_path = here::here(
    "output", "tables",
    "did_articles_lagged_sales_extensive_effect_sizes.csv"
  ),
  table_label = "tbl:did-articles-lagged-sales-extensive"
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

#' Build the sales sample once, before joining lag-specific article measures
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
    add_calendar_quarter() |>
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

#' Build the rental sample once, before joining lag-specific article measures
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
    add_calendar_quarter() |>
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

estimate_preferred_model <- function(data, market) {
  controls <- switch(
    market,
    sales = "property_type + old_new + duration",
    rentals = "property_type + bedrooms + bathrooms",
    stop("Unknown market: ", market, call. = FALSE)
  )

  model_formula <- stats::as.formula(paste0(
    "log_price ~ near_bin + log_cumulative_articles + near_bin:log_cumulative_articles + ",
    "near_bin:trend + trend + ",
    controls, " | msoa + year"
  ))

  fixest::feols(
    model_formula,
    data = data,
    vcov = spatial_vcov(),
    lean = TRUE
  )
}

estimate_lag_path <- function(base_sample, articles, market) {
  models <- vector("list", length(CONFIG$lags))
  names(models) <- paste0("lag_", CONFIG$lags)

  for (lag in CONFIG$lags) {
    dat <- join_lagged_cumulative_articles(
      sample = base_sample,
      articles = articles,
      lag = lag,
      start_qtr_id = CONFIG$article_start_qtr_id
    )

    cat(sprintf(
      "  %s lag %2d: article quarters %d--%d, N = %s\n",
      tools::toTitleCase(market),
      lag,
      min(dat$lagged_qtr_id),
      max(dat$lagged_qtr_id),
      format(nrow(dat), big.mark = ",")
    ))

    models[[paste0("lag_", lag)]] <- estimate_preferred_model(dat, market)
  }

  models
}


# ==============================================================================
# 4. Table and Results Export
# ==============================================================================

export_table <- function(sales_models, rental_models, comparison) {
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
    "coefficient on Near bin $\\\\times$ $\\\\log(\\\\text{Articles})$ from the ",
    "preferred extensive-margin specification. ",
    comparison_note_text(comparison),
    "$\\\\log(\\\\text{Articles})$ is the natural logarithm of cumulative UK ",
    "LexisNexis sewage coverage from March 1989 to the end of the quarter ",
    "before the transaction quarter, shifted back by $L$ quarters. The sample ",
    "covers 2021--2024 for sales and 2021--2023 for rentals at every lag. Treatment is proximity to a mapped ",
    "overflow, so annual reporting gaps do not affect classification. The ",
    "rental ",
    "placebo path is reported in the component results file. All models include ",
    "property controls, MSOA fixed effects, year fixed effects, and a linear time trend. ",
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
      "near_bin:log_cumulative_articles" =
        "{Near bin \\\\ $\\times$ $\\log(\\text{Articles})$}",
      "near_bin:trend" = "{Near bin \\\\ $\\times$ trend}",
      "log_cumulative_articles" = "$\\log(\\text{Articles})$"
    ),
    gof_map = gof_map,
    add_rows = add_rows,
    notes = " ",
    title = paste0(
      "Lagged Cumulative Media Coverage and Property Values: Extensive Margin (",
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
  coef_stats <- extract_fixest_term(
    model,
    "near_bin:log_cumulative_articles"
  )
  critical_value <- stats::qnorm(0.975)

  tibble::tibble(
    margin = "extensive",
    market = market,
    measure = "articles",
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
  articles <- load_quarterly_articles_data(
    path = CONFIG$article_path, origin = as.Date("1989-03-01")
  ) |>
    dplyr::filter(.data$qtr_id >= CONFIG$article_start_qtr_id)

  sales_base <- prepare_sales_base_sample(comparison)
  rental_base <- prepare_rental_base_sample(comparison)

  cat("\nEstimating sales lag path...\n")
  sales_models <- estimate_lag_path(sales_base, articles, "sales")
  cat("\nEstimating rental placebo lag path...\n")
  rental_models <- estimate_lag_path(rental_base, articles, "rentals")

  export_table(sales_models, rental_models, comparison)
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
