# ==============================================================================
# Shared News-Lag Utilities
# ==============================================================================
#
# Purpose: Provide shared helpers for the lagged public-attention analyses of
#          sewage spills and property prices: lag shifting, sample preparation,
#          and effect-size files.
#
# Calling scripts also source district_utils.R, extensive_margin_news_utils.R,
# and windowed_article_effect_size_utils.R.
#
# Author: Jacopo Olivieri
# Date: 2026-08-06
#
# ==============================================================================

#' Construct a lag-shifted post-peak indicator
#'
#' @param qtr_id Numeric vector of transaction quarter identifiers.
#' @param peak_qtr_id Integer quarter identifier of the attention peak.
#' @param lag Non-negative integer lag in quarters.
#' @return Integer vector equal to one from `peak_qtr_id + lag` onward.
shifted_post_indicator <- function(qtr_id, peak_qtr_id, lag) {
  if (!is.numeric(qtr_id)) {
    stop("`qtr_id` must be numeric.", call. = FALSE)
  }
  if (
    length(peak_qtr_id) != 1L ||
      !is.numeric(peak_qtr_id) ||
      is.na(peak_qtr_id) ||
      !is.finite(peak_qtr_id) ||
      peak_qtr_id != as.integer(peak_qtr_id)
  ) {
    stop("`peak_qtr_id` must be a finite integer scalar.", call. = FALSE)
  }
  if (
    length(lag) != 1L ||
      !is.numeric(lag) ||
      is.na(lag) ||
      !is.finite(lag) ||
      lag < 0 ||
      lag != as.integer(lag)
  ) {
    stop("`lag` must be a non-negative integer scalar.", call. = FALSE)
  }

  as.integer(qtr_id >= as.integer(peak_qtr_id) + as.integer(lag))
}

#' Join cumulative article measures at a lagged quarter
#'
#' The article series already stops at the end of the quarter before `qtr_id`,
#' so lag `L` uses coverage through the end of quarter `qtr_id - L - 1`.
#'
#' @param sample Data frame containing transaction `qtr_id`.
#' @param articles Data frame containing unique quarterly `qtr_id`,
#'   `cumulative_articles`, and `log_cumulative_articles` values.
#' @param lag Non-negative integer lag in quarters.
#' @param start_qtr_id Integer first article quarter to retain.
#' @return Input sample restricted to supported lagged quarters and joined to
#'   the lagged cumulative article measures, with `lagged_qtr_id` retained.
join_lagged_cumulative_articles <- function(
  sample,
  articles,
  lag,
  start_qtr_id
) {
  if (!is.data.frame(sample) || !"qtr_id" %in% names(sample)) {
    stop("`sample` must be a data frame containing `qtr_id`.", call. = FALSE)
  }

  required_article_columns <- c(
    "qtr_id",
    "cumulative_articles",
    "log_cumulative_articles"
  )
  if (
    !is.data.frame(articles) ||
      !all(required_article_columns %in% names(articles))
  ) {
    stop(
      "`articles` must be a data frame containing `qtr_id`, ",
      "`cumulative_articles`, and `log_cumulative_articles`.",
      call. = FALSE
    )
  }
  if (anyDuplicated(articles$qtr_id)) {
    stop("`articles$qtr_id` must uniquely identify article rows.", call. = FALSE)
  }
  if (
    length(lag) != 1L ||
      !is.numeric(lag) ||
      is.na(lag) ||
      !is.finite(lag) ||
      lag < 0 ||
      lag != as.integer(lag)
  ) {
    stop("`lag` must be a non-negative integer scalar.", call. = FALSE)
  }
  if (
    length(start_qtr_id) != 1L ||
      !is.numeric(start_qtr_id) ||
      is.na(start_qtr_id) ||
      !is.finite(start_qtr_id) ||
      start_qtr_id != as.integer(start_qtr_id)
  ) {
    stop("`start_qtr_id` must be a finite integer scalar.", call. = FALSE)
  }

  sample |>
    dplyr::mutate(lagged_qtr_id = .data$qtr_id - as.integer(lag)) |>
    dplyr::filter(.data$lagged_qtr_id >= as.integer(start_qtr_id)) |>
    dplyr::inner_join(
      dplyr::select(articles, dplyr::all_of(required_article_columns)),
      by = c("lagged_qtr_id" = "qtr_id")
    )
}

#' Load the sales and rental transactions used by the intensive-margin sweeps
#'
#' @param sales_path Character path to `house_price.parquet`.
#' @param rental_path Character path to `zoopla_rentals.parquet`.
#' @param start_month_id Integer first transaction month to retain.
#' @param sales_end_month_id Integer last sales month to retain.
#' @param rental_end_month_id Integer last rental month to retain.
#' @param base_year Calendar year of the first transaction quarter.
#' @return Named list with `sales` and `rentals` tibbles.
load_intensive_transactions <- function(
  sales_path,
  rental_path,
  start_month_id,
  sales_end_month_id,
  rental_end_month_id,
  base_year = 2021L
) {
  cat("Loading global sales and rental transactions...\n")

  sales <- arrow::open_dataset(sales_path) |>
    dplyr::filter(
      !is.na(.data$month_id),
      .data$month_id >= start_month_id,
      .data$month_id <= sales_end_month_id
    ) |>
    dplyr::select(
      "house_id", "price", "month_id", "qtr_id", "lsoa", "msoa", "latitude",
      "longitude", "property_type", "old_new", "duration"
    ) |>
    dplyr::collect() |>
    add_calendar_quarter(base_year) |>
    dplyr::mutate(
      property_type = forcats::as_factor(.data$property_type),
      old_new = forcats::as_factor(.data$old_new),
      duration = forcats::as_factor(.data$duration)
    )

  rentals <- arrow::open_dataset(rental_path) |>
    dplyr::filter(
      !is.na(.data$month_id),
      .data$month_id >= start_month_id,
      .data$month_id <= rental_end_month_id
    ) |>
    dplyr::select(
      "rental_id", "listing_price", "month_id", "qtr_id", "lsoa", "msoa",
      "latitude", "longitude", "property_type", "bedrooms", "bathrooms"
    ) |>
    dplyr::collect() |>
    add_calendar_quarter(base_year) |>
    dplyr::mutate(property_type = forcats::as_factor(.data$property_type))

  list(sales = sales, rentals = rentals)
}

#' Build the sales sample within one radius for the intensive-margin sweeps
#'
#' Keeps transactions with an overflow inside the radius and known exposure.
#' Exposure is NA when any nearby Site Group has unknown spill evidence.
#'
#' @param radius Integer search radius in metres.
#' @param sales Sales transactions from `load_intensive_transactions()`.
#' @param cross_section_path Character path to the prior-exposure cross-section.
#' @param start_month_id Integer first transaction month to retain.
#' @param end_month_id Integer last transaction month to retain.
#' @param drop_missing_msoa Whether to drop transactions without an MSOA code.
#' @return Tibble of transactions with weekly-average spill exposure.
prepare_intensive_sales_base <- function(
  radius,
  sales,
  cross_section_path,
  start_month_id,
  end_month_id,
  drop_missing_msoa
) {
  cat(sprintf("Loading %dm sales cross-section...\n", radius))

  dat_cs <- arrow::open_dataset(cross_section_path) |>
    dplyr::filter(.data$radius == .env$radius, .data$n_spill_sites > 0) |>
    dplyr::select(
      "house_id", "price", "spill_count_weekly_avg",
      "annual_returns_na_then_absent"
    ) |>
    dplyr::collect()

  dat <- dat_cs |>
    dplyr::inner_join(sales, by = "house_id") |>
    dplyr::mutate(log_price = log(.data$price.y)) |>
    dplyr::filter(
      .data$month_id >= start_month_id,
      .data$month_id <= end_month_id,
      !is.na(.data$spill_count_weekly_avg),
      !is.na(.data$lsoa),
      !drop_missing_msoa | !is.na(.data$msoa),
      !is.na(.data$month_id),
      !is.na(.data$latitude),
      !is.na(.data$longitude),
      !is.na(.data$property_type),
      !is.na(.data$old_new),
      !is.na(.data$duration),
      is.finite(.data$log_price)
    ) |>
    dplyr::mutate(
      msoa = forcats::fct_drop(forcats::as_factor(.data$msoa)),
      property_type = forcats::fct_drop(.data$property_type),
      old_new = forcats::fct_drop(.data$old_new),
      duration = forcats::fct_drop(.data$duration)
    )

  cat(sprintf("  Sales base sample: %s observations\n", format(nrow(dat), big.mark = ",")))
  dat
}

#' Build the rental sample within one radius for the intensive-margin sweeps
#'
#' Applies the same exposure rules as `prepare_intensive_sales_base()`.
#'
#' @param radius Integer search radius in metres.
#' @param rentals Rental transactions from `load_intensive_transactions()`.
#' @param cross_section_path Character path to the prior-exposure cross-section.
#' @param start_month_id Integer first transaction month to retain.
#' @param end_month_id Integer last transaction month to retain.
#' @param drop_missing_msoa Whether to drop transactions without an MSOA code.
#' @return Tibble of transactions with weekly-average spill exposure.
prepare_intensive_rental_base <- function(
  radius,
  rentals,
  cross_section_path,
  start_month_id,
  end_month_id,
  drop_missing_msoa
) {
  cat(sprintf("Loading %dm rental cross-section...\n", radius))

  dat_cs <- arrow::open_dataset(cross_section_path) |>
    dplyr::filter(.data$radius == .env$radius, .data$n_spill_sites > 0) |>
    dplyr::select(
      "rental_id", "listing_price", "spill_count_weekly_avg",
      "annual_returns_na_then_absent"
    ) |>
    dplyr::collect()

  dat <- dat_cs |>
    dplyr::inner_join(rentals, by = "rental_id") |>
    dplyr::mutate(log_price = log(.data$listing_price.y)) |>
    dplyr::filter(
      .data$month_id >= start_month_id,
      .data$month_id <= end_month_id,
      !is.na(.data$spill_count_weekly_avg),
      !is.na(.data$lsoa),
      !drop_missing_msoa | !is.na(.data$msoa),
      !is.na(.data$month_id),
      !is.na(.data$latitude),
      !is.na(.data$longitude),
      !is.na(.data$property_type),
      !is.na(.data$bedrooms),
      !is.na(.data$bathrooms),
      is.finite(.data$log_price)
    ) |>
    dplyr::mutate(
      msoa = forcats::fct_drop(forcats::as_factor(.data$msoa)),
      property_type = forcats::fct_drop(.data$property_type)
    )

  cat(sprintf("  Rental base sample: %s observations\n", format(nrow(dat), big.mark = ",")))
  dat
}

#' Build the near-far sales sample before any lag-specific attention measure
#'
#' @param comparison Validated comparison config.
#' @param sales_path Character path to `house_price.parquet`.
#' @param lookup_path Character path to `spill_house_lookup.parquet`.
#' @param start_month_id Integer first transaction month to retain.
#' @param end_month_id Integer last transaction month to retain.
#' @param base_year Calendar year of the first transaction quarter.
#' @return Tibble ready for estimation, with `near_bin` and `trend`.
prepare_extensive_sales_base <- function(
  comparison,
  sales_path,
  lookup_path,
  start_month_id,
  end_month_id,
  base_year = 2021L
) {
  cat("Loading sales transactions...\n")

  sales <- load_sales_transactions(sales_path) |>
    dplyr::filter(
      !is.na(.data$month_id),
      .data$month_id >= start_month_id,
      .data$month_id <= end_month_id
    )

  sales_lookup <- load_nearest_distance_lookup(
    path = lookup_path,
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
    add_calendar_quarter(base_year) |>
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

#' Build the near-far rental sample before any lag-specific attention measure
#'
#' @param comparison Validated comparison config.
#' @param rental_path Character path to `zoopla_rentals.parquet`.
#' @param lookup_path Character path to `spill_rental_lookup.parquet`.
#' @param start_month_id Integer first transaction month to retain.
#' @param end_month_id Integer last transaction month to retain.
#' @param base_year Calendar year of the first transaction quarter.
#' @return Tibble ready for estimation, with `near_bin` and `trend`.
prepare_extensive_rental_base <- function(
  comparison,
  rental_path,
  lookup_path,
  start_month_id,
  end_month_id,
  base_year = 2021L
) {
  cat("Loading rental transactions...\n")

  rentals <- load_rental_transactions(rental_path) |>
    dplyr::filter(
      !is.na(.data$month_id),
      .data$month_id >= start_month_id,
      .data$month_id <= end_month_id
    )

  rental_lookup <- load_nearest_distance_lookup(
    path = lookup_path,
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
    add_calendar_quarter(base_year) |>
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

#' Turn one fitted model into a row of the effect-size file
#'
#' @param model Fitted `fixest` model.
#' @param term Character name of the attention interaction coefficient.
#' @param margin Character margin label (`intensive` or `extensive`).
#' @param market Character market label (`sales` or `rentals`).
#' @param measure Character attention-measure label (`articles` or `post`).
#' @param radius Integer radius in metres.
#' @param lag Integer lag in quarters.
#' @return One-row tibble with the estimate, 95% interval, and sample size.
lag_result_row <- function(model, term, margin, market, measure, radius, lag) {
  coef_stats <- extract_fixest_term(model, term)
  critical_value <- stats::qnorm(0.975)

  tibble::tibble(
    margin = margin,
    market = market,
    measure = measure,
    radius = as.integer(radius),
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

#' Collect the intensive-margin sales lag paths and rental benchmarks
#'
#' @param results_by_radius List named by radius (`250m`), each holding
#'   `sales_models` named by lag (`lag_0`) and one `rental_model`.
#' @param radii Integer vector of radii in metres.
#' @param lags Integer vector of lags in quarters.
#' @param term Character name of the attention interaction coefficient.
#' @param measure Character attention-measure label.
#' @return Tibble with one row per radius, market, and lag.
build_intensive_lag_results <- function(
  results_by_radius,
  radii,
  lags,
  term,
  measure
) {
  rows <- list()
  row_id <- 0L

  for (radius in radii) {
    radius_result <- results_by_radius[[paste0(radius, "m")]]
    for (lag in lags) {
      row_id <- row_id + 1L
      rows[[row_id]] <- lag_result_row(
        radius_result$sales_models[[paste0("lag_", lag)]],
        term = term,
        margin = "intensive",
        market = "sales",
        measure = measure,
        radius = radius,
        lag = lag
      )
    }
    row_id <- row_id + 1L
    rows[[row_id]] <- lag_result_row(
      radius_result$rental_model,
      term = term,
      margin = "intensive",
      market = "rentals",
      measure = measure,
      radius = radius,
      lag = 0L
    )
  }

  dplyr::bind_rows(rows)
}

#' Collect the extensive-margin sales and rental lag paths
#'
#' @param sales_models Sales models named by lag (`lag_0`).
#' @param rental_models Rental models named by lag.
#' @param lags Integer vector of lags in quarters.
#' @param term Character name of the attention interaction coefficient.
#' @param measure Character attention-measure label.
#' @return Tibble with one row per market and lag.
build_extensive_lag_results <- function(
  sales_models,
  rental_models,
  lags,
  term,
  measure
) {
  rows <- list()
  row_id <- 0L

  for (market in c("sales", "rentals")) {
    market_models <- if (market == "sales") sales_models else rental_models
    for (lag in lags) {
      row_id <- row_id + 1L
      rows[[row_id]] <- lag_result_row(
        model = market_models[[paste0("lag_", lag)]],
        term = term,
        margin = "extensive",
        market = market,
        measure = measure,
        # Outer edge of the near band.
        radius = 1000L,
        lag = lag
      )
    }
  }

  dplyr::bind_rows(rows)
}

#' Write the effect-size file of a lag sweep
#'
#' @param results Tibble of `lag_result_row()` rows.
#' @param output_path Character path to the CSV file.
#' @return The output path, invisibly.
export_lag_results <- function(results, output_path) {
  ensure_output_dir(output_path)
  utils::write.csv(results, output_path, row.names = FALSE, na = "")
  cat(sprintf("Component results exported to: %s\n", output_path))
  invisible(output_path)
}
