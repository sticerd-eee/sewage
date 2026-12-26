# ==============================================================================
# Radius Exposure Sample Utilities
# ==============================================================================
#
# Purpose: Build the estimation samples of property transactions with spill
#          exposure measured within a radius, shared by the hedonic and
#          public-attention analyses.
#
# The calling script loads the transactions with their property controls and
# passes the path of the exposure cross-section. Each sample rule prints the
# number of rows it drops:
#
#   build_radius_sample(
#     market = "sales", radius_m = 250L, window = "prior",
#     exposure_path = path, transactions = sales,
#     exposure_columns = c(
#       count = "spill_count_weekly_avg", hours = "spill_hrs_weekly_avg"
#     ),
#     spatial_policy = "any_overflow",
#     calendar = "month", trend = TRUE
#   )
#
# Author: Jacopo Olivieri
# Date: 2026-12-26
#
# ==============================================================================

source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)

RADIUS_COORDINATES <- c("latitude", "longitude", "easting", "northing")
RADIUS_BASE_YEAR <- 2021L
RADIUS_SPILL_START <- as.Date("2021-01-01")

EXPOSURE_MARKETS <- list(
  sales = list(
    end_year = 2024L,
    id = "house_id",
    price = "price",
    controls = c("property_type", "old_new", "duration"),
    control_levels = list(
      property_type = c("T", "O", "D", "F", "S"),
      old_new = c("N", "Y"),
      duration = c("F", "L")
    )
  ),
  rentals = list(
    end_year = 2023L,
    id = "rental_id",
    price = "listing_price",
    controls = c("property_type", "bedrooms", "bathrooms"),
    control_levels = list(property_type = c("F", "T", "D", "S", "B"))
  )
)

#' Transaction columns for one market, with optional grouping variables
radius_transaction_columns <- function(market, extra = character()) {
  spec <- EXPOSURE_MARKETS[[market]]
  c(spec$id, spec$price, extra, "month_id", "qtr_id", "lsoa", "msoa", RADIUS_COORDINATES, spec$controls)
}

#' First and last eligible transaction months
#'
#' @param market Character market name (`sales` or `rentals`).
#' @param window Exposure window (`prior`, `prior_12m`, or `study_period`).
#' @return Two inclusive month identifiers, with January 2021 equal to one.
radius_month_bounds <- function(market, window = "prior") {
  market <- match.arg(market, names(EXPOSURE_MARKETS))
  window <- match.arg(window, c("prior", "prior_12m", "study_period"))
  history_year <- as.integer(format(RADIUS_SPILL_START, "%Y"))
  history_month <- as.integer(format(RADIUS_SPILL_START, "%m"))
  first_spill_month <- (history_year - RADIUS_BASE_YEAR) * 12L + history_month
  full_months <- if (window == "prior_12m") 12L else 0L
  last_month <- (EXPOSURE_MARKETS[[market]]$end_year - RADIUS_BASE_YEAR + 1L) * 12L
  c(max(1L, first_spill_month + full_months), last_month)
}

#' Order the observed levels of a categorical control
#'
#' @param x Character or factor vector.
#' @param level_order Ordered categories, with the required reference first.
#'   Any remaining categories follow in radix order.
#' @return An unordered factor without unused levels.
radius_factor <- function(x, level_order = NULL) {
  values <- as.character(x)
  labels <- sort(unique(values), method = "radix")
  if (length(level_order) && length(values)) {
    reference <- level_order[[1L]]
    if (!reference %in% labels) {
      stop("Missing reference category: ", reference, ".", call. = FALSE)
    }
    labels <- c(intersect(level_order, labels), setdiff(labels, level_order))
  }
  factor(values, levels = labels)
}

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
#' `quarter_data`, the columns added by `before_filter`, `log_price`, the
#' optional trend, and the calendar columns.
#' Property types use terraced houses as the reference for sales and flats
#' for rentals. Established and freehold properties are the sales references
#' for new-build status and tenure. Locations follow radix order.
#'
#' @param market Character market name (`sales` or `rentals`).
#' @param radius_m Integer search radius in metres.
#' @param window Exposure window held at `exposure_path`: `prior`, `prior_12m`,
#'   or `study_period`.
#' @param exposure_path Character path to the exposure cross-section.
#' @param transactions Data frame with one row per property identifier.
#' @param exposure_columns Exposure columns to keep, in order. The elements named
#'   `count` and `hours` must be observed together. When the price is among the
#'   columns, the joined prices are suffixed `.x` and `.y`.
#' @param quarter_data Data frame with one row per `qtr_id`, or `NULL`.
#'   Transactions in other quarters are dropped.
#' @param quarter_required Columns of `quarter_data` that must be finite.
#' @param spatial_policy `any_overflow` keeps properties with an overflow within
#'   the radius. `eligible_any_overflow` also requires `spatially_eligible`,
#'   which only the study-period cross-section holds.
#' @param join_left Left table of the join, `exposure` or `transactions`.
#' @param before_filter Function applied to the joined data, before `log_price`
#'   is added and any rule below the joins drops a row.
#' @param calendar `month` adds `lad`, `year`, and `quarter` from the transaction
#'   month, and `quarter` adds `year` and `quarter` from the transaction quarter.
#' @param trend Whether to add a linear trend in years, with 2021 Q1 at zero.
#' @return Data frame of the class of the left table, with `log_price` added
#'   and rows in ascending order of transaction identifier.
build_radius_sample <- function(
  market,
  radius_m,
  window,
  exposure_path,
  transactions,
  exposure_columns,
  quarter_data = NULL,
  quarter_required = character(),
  spatial_policy,
  join_left = "exposure",
  before_filter = identity,
  calendar = "none",
  trend = FALSE
) {
  market <- match.arg(market, names(EXPOSURE_MARKETS))
  window <- match.arg(window, c("prior", "prior_12m", "study_period"))
  spatial_policy <- match.arg(spatial_policy, c("any_overflow", "eligible_any_overflow"))
  measures <- exposure_columns[c("count", "hours")]
  if (anyNA(measures) || anyDuplicated(measures) > 0L) {
    stop("Name distinct `count` and `hours` columns in `exposure_columns`.", call. = FALSE)
  }
  join_left <- match.arg(join_left, c("exposure", "transactions"))
  calendar <- match.arg(calendar, c("none", "month", "quarter"))
  if (!isTRUE(trend) && !isFALSE(trend)) {
    stop("`trend` must be TRUE or FALSE.", call. = FALSE)
  }
  if (spatial_policy == "eligible_any_overflow" && window != "study_period") {
    stop("Only the study-period cross-section holds `spatially_eligible`.", call. = FALSE)
  }

  spec <- EXPOSURE_MARKETS[[market]]
  month_bounds <- radius_month_bounds(market, window)
  missing_cols <- setdiff(radius_transaction_columns(market), names(transactions))
  if (length(missing_cols)) {
    stop("Missing transaction columns: ", paste(missing_cols, collapse = ", "), call. = FALSE)
  }
  missing_quarter <- setdiff(quarter_required, names(quarter_data))
  if (length(missing_quarter)) {
    stop("Missing quarterly columns: ", paste(missing_quarter, collapse = ", "), call. = FALSE)
  }
  if (!is.numeric(transactions$month_id) || !is.numeric(transactions$qtr_id)) {
    stop("Transactions require numeric `month_id` and `qtr_id` columns.", call. = FALSE)
  }
  if (market == "rentals" &&
      (!is.numeric(transactions$bedrooms) || !is.numeric(transactions$bathrooms))) {
    stop("Bedroom and bathroom counts must be numeric.", call. = FALSE)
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
  count_missing <- is.na(exposure[[measures[["count"]]]])
  hours_missing <- is.na(exposure[[measures[["hours"]]]])
  if (any(count_missing != hours_missing)) {
    stop("Spill counts and hours must be missing together.", call. = FALSE)
  }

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

  # Sample rules ---------------------------------------------------------------
  n_kept <- nrow(data)
  keep <- rep(TRUE, n_kept)
  apply_rule <- function(rule, passes) {
    if (length(passes) != length(keep)) {
      stop("Expected one result per row for ", rule, ".", call. = FALSE)
    }
    keep <<- keep & !is.na(passes) & passes
    n_after <- sum(keep)
    log_step(rule, n_kept, n_after)
    n_kept <<- n_after
  }

  for (col in c("month_id", "qtr_id")) {
    period <- data[[col]]
    apply_rule(paste(col, "valid integer"), is.finite(period) & period == floor(period))
  }
  apply_rule(
    paste("month_id from", month_bounds[[1]], "to", month_bounds[[2]]),
    data$month_id >= month_bounds[[1]] & data$month_id <= month_bounds[[2]]
  )
  apply_rule("quarter matches month", data$qtr_id == (data$month_id - 1) %/% 3 + 1)
  for (col in measures) {
    apply_rule(paste(col, "observed"), !is.na(data[[col]]))
  }
  for (col in quarter_required) {
    apply_rule(paste(col, "finite"), is.finite(data[[col]]))
  }
  for (col in c("lsoa", "msoa", spec$controls)) {
    apply_rule(paste(col, "present"), !is.na(data[[col]]))
  }
  for (col in RADIUS_COORDINATES) {
    apply_rule(paste(col, "finite"), is.finite(data[[col]]))
  }
  apply_rule("price finite and positive", is.finite(data[[price_col]]) & data[[price_col]] > 0)
  data <- dplyr::filter(data, .env$keep)

  # Log price, calendar, trend, and factors ------------------------------------
  data <- dplyr::mutate(data, log_price = log(.data[[price_col]]))
  if (trend) {
    data <- dplyr::mutate(data, trend = (.data$qtr_id - 1) / 4)
  }
  if (calendar == "month") {
    data <- add_district_year(data)
  } else if (calendar == "quarter") {
    data <- add_calendar_quarter(data)
  }
  for (col in names(spec$control_levels)) {
    data[[col]] <- radius_factor(data[[col]], spec$control_levels[[col]])
  }
  for (col in intersect(c("lsoa", "msoa", "lad"), names(data))) {
    data[[col]] <- radius_factor(data[[col]])
  }

  if (anyNA(data[[spec$id]]) || anyDuplicated(data[[spec$id]]) > 0L) {
    stop("The sample requires unique, non-missing values of ", spec$id, ".", call. = FALSE)
  }
  data <- dplyr::arrange(data, .data[[spec$id]], .locale = "C")
  log_step("final sample", nrow(data), nrow(data))
  data
}
