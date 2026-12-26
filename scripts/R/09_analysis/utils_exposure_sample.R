# ==============================================================================
# Radius Exposure Sample Utilities
# ==============================================================================
#
# Purpose: Build the estimation samples of property transactions with spill
#          exposure measured within a radius, shared by the hedonic and
#          public-attention analyses.
#
# The calling script loads the transactions, with their factor controls, and
# passes the path of the exposure cross-section. Each sample rule prints the
# number of rows it drops:
#
#   build_radius_sample(
#     market = "sales", radius_m = 250L, window = "prior",
#     exposure_path = path, transactions = sales,
#     exposure_columns = c(
#       count = "spill_count_weekly_avg", hours = "spill_hrs_weekly_avg"
#     ),
#     price_policy = "unchecked", spatial_policy = "any_overflow",
#     exposure_policy = "count_and_hours_observed",
#     calendar = "month", trend = "calendar_year", factor_policy = "controls"
#   )
#
# Author: Jacopo Olivieri
# Date: 2026-12-26
#
# ==============================================================================

source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)

EXPOSURE_MARKETS <- list(
  sales = list(
    id = "house_id",
    price = "price",
    controls = c("property_type", "old_new", "duration"),
    factor_controls = c("property_type", "old_new", "duration")
  ),
  rentals = list(
    id = "rental_id",
    price = "listing_price",
    controls = c("property_type", "bedrooms", "bathrooms"),
    factor_controls = "property_type"
  )
)

#' Print the rows dropped by one sample rule
#'
#' @param market Character market name (`sales` or `rentals`).
#' @param radius_m Integer search radius in metres.
#' @param window Character name of the exposure window.
#' @param rule Character label of the rule.
#' @param n_before,n_after Number of rows before and after the rule.
#' @return `NULL`, invisibly.
log_sample_step <- function(market, radius_m, window, rule, n_before, n_after) {
  cat(sprintf(
    "[sample] %s %dm %s | %s | dropped %d | left %d\n",
    market, as.integer(radius_m), window, rule,
    as.integer(n_before - n_after), as.integer(n_after)
  ))
}

#' Build the sample of transactions with spill exposure within one radius
#'
#' Columns come in this order: the left table of the join, the right table,
#' `quarter_data`, the columns added by `before_filter`, `log_price`, a trend
#' from 2021 Q1, the calendar columns, and a calendar-year trend.
#'
#' @param market Character market name (`sales` or `rentals`).
#' @param radius_m Integer search radius in metres.
#' @param window Exposure window held at `exposure_path`: `prior`, `prior_12m`,
#'   or `study_period`.
#' @param exposure_path Character path to the exposure cross-section.
#' @param transactions Data frame with one row per property identifier.
#' @param exposure_columns Exposure columns to keep, in order. The element named
#'   `count`, and `hours` where used, are the ones `exposure_policy` checks. When
#'   the price is among them, the joined prices are suffixed `.x` and `.y`.
#' @param required Columns that must be present beyond geography and controls.
#' @param month_bounds First and last `month_id` to keep, or `NULL` for no date
#'   rule.
#' @param quarter_data Data frame with one row per `qtr_id`, or `NULL`.
#'   Transactions in other quarters are dropped.
#' @param quarter_required Columns of `quarter_data` that must be finite.
#' @param price_policy `unchecked`, `positive`, or `finite_log`.
#' @param spatial_policy `any_overflow` keeps properties with an overflow within
#'   the radius. `eligible_any_overflow` also requires `spatially_eligible`,
#'   which only the study-period cross-section holds.
#' @param exposure_policy `count_observed` or `count_and_hours_observed`.
#'   Exposure is NA when any overflow within the radius has unknown evidence.
#' @param join_left Left table of the join, `exposure` or `transactions`.
#' @param before_filter Function applied to the joined data, before `log_price`
#'   is added and any rule below the joins drops a row.
#' @param calendar `month` adds `lad`, `year`, and `quarter` from the transaction
#'   month, and `quarter` adds `year` and `quarter` from the transaction quarter.
#' @param trend `calendar_year` is measured in calendar years and needs
#'   `calendar`. `since_2021q1` is measured in years and is zero in 2021 Q1.
#' @param factor_policy `as_loaded` leaves every column as it is. The others drop
#'   the unused levels of the factor controls, and `controls_msoa` and
#'   `controls_msoa_lsoa` also make those locations factors.
#' @return Data frame of the class of the left table, with `log_price` added
#'   and rows in ascending order of transaction identifier.
build_radius_sample <- function(
  market,
  radius_m,
  window,
  exposure_path,
  transactions,
  exposure_columns,
  required = character(),
  month_bounds = NULL,
  quarter_data = NULL,
  quarter_required = character(),
  price_policy,
  spatial_policy,
  exposure_policy,
  join_left = "exposure",
  before_filter = identity,
  calendar = "none",
  trend = "none",
  factor_policy = "as_loaded"
) {
  market <- match.arg(market, names(EXPOSURE_MARKETS))
  window <- match.arg(window, c("prior", "prior_12m", "study_period"))
  price_policy <- match.arg(price_policy, c("unchecked", "positive", "finite_log"))
  spatial_policy <- match.arg(spatial_policy, c("any_overflow", "eligible_any_overflow"))
  exposure_policy <- match.arg(
    exposure_policy, c("count_observed", "count_and_hours_observed")
  )
  join_left <- match.arg(join_left, c("exposure", "transactions"))
  calendar <- match.arg(calendar, c("none", "month", "quarter"))
  trend <- match.arg(trend, c("none", "calendar_year", "since_2021q1"))
  factor_policy <- match.arg(
    factor_policy, c("as_loaded", "controls", "controls_msoa", "controls_msoa_lsoa")
  )
  if (spatial_policy == "eligible_any_overflow" && window != "study_period") {
    stop("Only the study-period cross-section holds `spatially_eligible`.", call. = FALSE)
  }

  spec <- EXPOSURE_MARKETS[[market]]
  coordinates <- c("latitude", "longitude", "easting", "northing")
  missing_geo <- setdiff(c("lsoa", "msoa", coordinates), names(transactions))
  if (length(missing_geo)) {
    stop("Missing transaction geography: ", paste(missing_geo, collapse = ", "), call. = FALSE)
  }
  log_step <- function(rule, n_before, n_after) {
    log_sample_step(market, radius_m, window, rule, n_before, n_after)
  }

  # Exposure within the radius -------------------------------------------------
  log_step("initial transactions", nrow(transactions), nrow(transactions))
  count_exposure <- function(rows) {
    rows |>
      dplyr::count() |>
      dplyr::collect() |>
      dplyr::pull("n")
  }
  in_radius <- arrow::open_dataset(exposure_path) |>
    dplyr::filter(.data$radius == .env$radius_m)
  n_in_radius <- count_exposure(in_radius)
  log_step("exposure rows at this radius", n_in_radius, n_in_radius)

  n_eligible <- n_in_radius
  if (spatial_policy == "eligible_any_overflow") {
    in_radius <- dplyr::filter(in_radius, .data$spatially_eligible)
    n_eligible <- count_exposure(in_radius)
    log_step("spatially_eligible", n_in_radius, n_eligible)
  }
  exposure <- in_radius |>
    dplyr::filter(.data$n_spill_sites > 0L) |>
    # A named vector would rename the columns.
    dplyr::select(dplyr::all_of(unname(c(spec$id, exposure_columns)))) |>
    dplyr::collect()
  log_step("n_spill_sites > 0", n_eligible, nrow(exposure))

  # Joins ----------------------------------------------------------------------
  data <- if (join_left == "exposure") {
    dplyr::inner_join(exposure, transactions, by = spec$id, relationship = "one-to-one")
  } else {
    dplyr::inner_join(transactions, exposure, by = spec$id, relationship = "one-to-one")
  }
  log_step("transactions with exposure", nrow(transactions), nrow(data))
  log_step("exposure with a transaction", nrow(exposure), nrow(data))

  if (!is.null(quarter_data)) {
    n_before <- nrow(data)
    data <- dplyr::inner_join(
      data, quarter_data, by = "qtr_id", relationship = "many-to-one"
    )
    log_step("qtr_id in the quarterly series", n_before, nrow(data))
  }

  # Variables that the rules use -----------------------------------------------
  data <- before_filter(data)

  # The transaction price, also where the exposure file's own price is kept
  price_col <- spec$price
  if (spec$price %in% exposure_columns) {
    price_col <- paste0(spec$price, if (join_left == "exposure") ".y" else ".x")
  }
  data <- dplyr::mutate(data, log_price = log(.data[[price_col]]))
  if (trend == "since_2021q1") {
    data <- dplyr::mutate(data, trend = (.data$qtr_id - 1) / 4)
  }

  # Sample rules ---------------------------------------------------------------
  keep <- rep(TRUE, nrow(data))
  apply_rule <- function(rule, passes) {
    kept <- keep & !is.na(passes) & passes
    log_step(rule, sum(keep), sum(kept))
    keep <<- kept
  }

  if (!is.null(month_bounds)) {
    apply_rule(
      paste("month_id from", month_bounds[[1]], "to", month_bounds[[2]]),
      data$month_id >= month_bounds[[1]] & data$month_id <= month_bounds[[2]]
    )
  }
  observed <- if (exposure_policy == "count_observed") "count" else c("count", "hours")
  for (col in exposure_columns[observed]) {
    apply_rule(paste(col, "observed"), !is.na(data[[col]]))
  }
  for (col in quarter_required) {
    apply_rule(paste(col, "finite"), is.finite(data[[col]]))
  }
  for (col in setdiff(c("lsoa", "msoa", required, spec$controls), coordinates)) {
    apply_rule(paste(col, "present"), !is.na(data[[col]]))
  }
  for (col in coordinates) {
    apply_rule(paste(col, "finite"), is.finite(data[[col]]))
  }
  if (price_policy == "positive") {
    apply_rule("price above zero", data[[price_col]] > 0)
  } else if (price_policy == "finite_log") {
    apply_rule("log_price finite", is.finite(data$log_price))
  }
  data <- dplyr::filter(data, .env$keep)

  # Calendar, trend, and factors -----------------------------------------------
  if (calendar == "month") {
    data <- add_district_year(data)
  } else if (calendar == "quarter") {
    data <- add_calendar_quarter(data)
  }
  if (trend == "calendar_year") {
    data <- dplyr::mutate(data, trend = .data$year + (.data$quarter - 1) / 4)
  }
  if (factor_policy != "as_loaded") {
    locations <- switch(
      factor_policy,
      controls = character(),
      controls_msoa = "msoa",
      controls_msoa_lsoa = c("msoa", "lsoa")
    )
    data <- data |>
      dplyr::mutate(
        dplyr::across(
          dplyr::all_of(locations), ~ forcats::fct_drop(forcats::as_factor(.x))
        ),
        dplyr::across(dplyr::all_of(spec$factor_controls), forcats::fct_drop)
      )
  }

  if (anyNA(data[[spec$id]]) || anyDuplicated(data[[spec$id]]) > 0L) {
    stop("The sample requires unique, non-missing values of ", spec$id, ".", call. = FALSE)
  }
  data <- dplyr::arrange(data, .data[[spec$id]], .locale = "C")
  log_step("final sample", nrow(data), nrow(data))
  data
}
