############################################################
# Fixed-Window Spill Exposure Utilities
# Project: Sewage
############################################################

# Expects spill_aggregation_utils.R, site_group_utils.R,
# dataset_publication_utils.R, and prior_exposure_utils.R to be sourced first.
# The window of each transaction ends at its endpoint and opens `window_days`
# complete days earlier, or at the data start when that is later.

fixed_window_evidence_flags <- function() {
  c(
    "annual_returns_absent", "annual_returns_na",
    "reported_positive_without_matched_events"
  )
}

#' Resolve the published schema of one market's fixed-window dataset.
#'
#' The prior radius schema without `annual_returns_na_then_absent`, which is
#' defined over the record from the data start and has no fixed-window meaning.
#'
#' @param market One of `sale` or `rental`.
#' @return An Arrow schema including the Hive `radius` field.
fixed_window_public_schema <- function(market) {
  schema <- prior_exposure_public_schema(market, "radius")
  keep <- schema$names != "annual_returns_na_then_absent"
  do.call(arrow::schema, schema$fields[keep])
}

#' Attach each transaction's window to the eligible-transaction ledger.
#'
#' @param transaction_dt The engine's ledger with `transaction_endpoint`,
#'   `n_days_in_window`, and `cutoff_year`.
#' @param data_start POSIXct start of the spill record.
#' @param window_days Window length in complete days, or `Inf` for no cap.
#' @return A copy of the ledger with `window_start`, `start_year`, and
#'   `n_days_in_window` capped at `window_days`.
fixed_window_transactions <- function(transaction_dt, data_start, window_days) {
  result <- data.table::copy(data.table::as.data.table(transaction_dt))
  data_start <- as.POSIXct(data_start, tz = "UTC")
  attr(data_start, "tzone") <- "UTC"
  if (is.finite(window_days)) {
    window_days <- as.integer(window_days)
    opening <- result$transaction_endpoint - window_days * 24 * 60 * 60
    window_start <- data.table::fifelse(opening > data_start, opening, data_start)
    attr(window_start, "tzone") <- "UTC"
    result[, `:=`(
      window_start = window_start,
      n_days_in_window = pmin(n_days_in_window, window_days)
    )]
  } else {
    result[, window_start := rep(data_start, .N)]
  }
  result[, start_year := as.integer(format(window_start, "%Y", tz = "UTC"))]
  result
}

#' Classify every Site Group-year the windows can touch.
#'
#' @param crosswalk Site Group crosswalk with `site_id`, `year`,
#'   `annual_status`, and `matched_event_count`.
#' @param years Years the windows can touch.
#' @return A data.table with one row per Site Group and year carrying three
#'   Atomic Evidence Flags.
fixed_window_site_year_flags <- function(crosswalk, years) {
  crosswalk <- as.data.frame(crosswalk)
  years <- sort(unique(as.integer(years)))
  unsupported <- setdiff(years, unique(as.integer(crosswalk$year)))
  if (length(unsupported) > 0L) {
    stop(
      "Unsupported Site Group crosswalk year(s): ",
      paste(unsupported, collapse = ", "), ".",
      call. = FALSE
    )
  }
  valid_statuses <- c("absent", "reported_zero", "reported_positive", "reported_na")
  if (anyNA(crosswalk$annual_status) ||
      any(!crosswalk$annual_status %in% valid_statuses)) {
    stop("Site Group crosswalk has invalid annual_status values.", call. = FALSE)
  }
  site_years <- data.frame(
    site_id = as.integer(crosswalk$site_id),
    year = as.integer(crosswalk$year),
    annual_status = as.character(crosswalk$annual_status),
    matched_event_count = as.integer(crosswalk$matched_event_count)
  )
  if (anyDuplicated(site_years[c("site_id", "year")])) {
    stop("Site Group crosswalk must be unique on site_id and year.", call. = FALSE)
  }
  site_years <- site_years[site_years$year %in% years, , drop = FALSE]
  universe <- expand_site_year_universe(
    site_years, site_ids = unique(as.integer(crosswalk$site_id)), years = years
  )
  classify_annual_returns_evidence(universe) |>
    as.data.frame() |>
    data.table::as.data.table()
}

#' Flag each pair when any year its window touches raises the flag.
#'
#' A Site Group the crosswalk never mentions reads as absent.
#'
#' @param pairs Pair rows with `site_id`, `start_year`, and `cutoff_year`.
#' @param site_year_flags Output of `fixed_window_site_year_flags()`.
#' @return `pairs` with the three atomic flags attached, in input order.
fixed_window_pair_flags <- function(pairs, site_year_flags) {
  flags <- fixed_window_evidence_flags()
  cumulative <- data.table::copy(site_year_flags)
  data.table::setorder(cumulative, site_id, year)
  cumulative[, (flags) := lapply(.SD, as.integer), .SDcols = flags]
  cumulative[, (flags) := lapply(.SD, cumsum), by = site_id, .SDcols = flags]

  result <- data.table::copy(data.table::as.data.table(pairs))
  site_year_key <- function(site_id, year) as.numeric(site_id) * 1e4 + year
  cumulative_key <- site_year_key(cumulative$site_id, cumulative$year)
  upper_row <- match(site_year_key(result$site_id, result$cutoff_year), cumulative_key)
  lower_row <- match(site_year_key(result$site_id, result$start_year - 1L), cumulative_key)
  known <- result$site_id %in% cumulative$site_id
  if (any(known & is.na(upper_row))) {
    stop("A pair's cutoff year lies outside the classified years.", call. = FALSE)
  }
  for (flag in flags) {
    upper <- cumulative[[flag]][upper_row]
    lower <- cumulative[[flag]][lower_row]
    lower[is.na(lower)] <- 0L
    raised <- !is.na(upper) & (upper - lower) > 0L
    data.table::set(
      result, j = flag,
      value = data.table::fifelse(known, raised, flag == "annual_returns_absent")
    )
  }
  assert_left_row_count(pairs, result, "Fixed-window evidence attachment")
  result
}

#' Clip each pair's events to its own window and total them.
#'
#' @param pairs Pair rows with `transaction_id`, `site_id`, `window_start`,
#'   and `transaction_endpoint`.
#' @param events Event rows with `site_id`, `start_time`, and `end_time`.
#' @return One row per pair with `spill_hrs` and `spill_count`, zero when no
#'   event falls in the window.
fixed_window_pair_measures <- function(pairs, events) {
  pairs <- data.table::as.data.table(pairs)[, .(
    transaction_id, site_id, window_start, transaction_endpoint
  )]
  result <- pairs[, .(transaction_id, site_id)]
  joined <- events[pairs, on = "site_id", nomatch = NULL, allow.cartesian = TRUE]
  if (nrow(joined) > 0L) {
    clipped <- clip_events_to_window(
      joined, joined$window_start, joined$transaction_endpoint
    )
    if (nrow(clipped) > 0L) {
      totals <- collapse_events_by_group(
        clipped,
        by = c("transaction_id", "site_id"),
        order_by = prior_exposure_event_order_key(),
        na.rm = TRUE
      )
      result <- merge(
        result, totals, by = c("transaction_id", "site_id"),
        all.x = TRUE, sort = FALSE
      )
    }
  }
  if (!"spill_hrs" %in% names(result)) {
    result[, `:=`(spill_hrs = NA_real_, spill_count = NA_real_)]
  }
  result[is.na(spill_hrs), spill_hrs := 0]
  result[is.na(spill_count), spill_count := 0]
  assert_left_row_count(pairs, result, "Fixed-window event totals")
  result
}

#' Measure one chunk of transaction-Site Group pairs.
#'
#' @param transaction_ids Transaction identifiers in this chunk.
#' @param data Output of `fixed_window_prepare()`.
#' @return One row per pair with its window, the three atomic flags, and
#'   unmasked `spill_hrs` and `spill_count`.
fixed_window_pairs <- function(transaction_ids, data) {
  ids <- data.table::data.table(transaction_id = transaction_ids)
  ledger <- data$transaction_dt[ids, on = "transaction_id", nomatch = 0L]
  lookup_pairs <- data$internal_lookup_dt[ids, on = "transaction_id", nomatch = 0L][
    , .(transaction_id, site_id, distance_m)
  ]
  pairs <- ledger[, .(
    transaction_id, transaction_value, n_days_in_window, transaction_endpoint,
    window_start, start_year, cutoff_year
  )][lookup_pairs, on = "transaction_id", nomatch = 0L]
  assert_left_row_count(lookup_pairs, pairs, "Fixed-window ledger attachment")

  pairs <- fixed_window_pair_flags(pairs, data$site_year_flags)
  measures <- fixed_window_pair_measures(pairs, data$raw_events_dt)
  pairs <- measures[pairs, on = .(transaction_id, site_id)]
  assert_left_row_count(measures, pairs, "Fixed-window pair measures")
  pairs
}

#' Build one chunk of the fixed-window site dataset.
#'
#' @param pairs Output of `fixed_window_pairs()`.
#' @param data Output of `fixed_window_prepare()`.
#' @return One row per pair and radius containing it, cast to the prior site
#'   schema.
fixed_window_site_chunk <- function(pairs, data) {
  contract <- data$contract
  result <- prior_exposure_reduce_site(pairs, data$config$radius_thresholds)
  result[
    annual_returns_absent | annual_returns_na |
      reported_positive_without_matched_events,
    `:=`(spill_hrs = NA_real_, spill_count = NA_real_)
  ]
  result[, site_missing := annual_returns_absent]
  prior_exposure_attach_rates(result)
  data.table::setnames(
    result, c("transaction_id", "transaction_value"),
    c(contract$id, contract$value)
  )
  prior_exposure_cast_to_schema(
    result[, data$site_schema$names, with = FALSE], data$site_schema,
    identifier_label = "transaction identifiers"
  )
}

#' Build one chunk of the fixed-window radius dataset.
#'
#' Each radius keeps only transactions with at least one Site Group within it.
#'
#' @param transaction_ids Transaction identifiers in this chunk.
#' @param data Output of `fixed_window_prepare()`.
#' @param pairs Output of `fixed_window_pairs()` for the same transactions.
#' @return The chunk's public rows, cast to the fixed-window schema.
fixed_window_radius_chunk <- function(transaction_ids, data,
                                      pairs = fixed_window_pairs(transaction_ids, data)) {
  contract <- data$contract
  site_metrics <- pairs[, .(
    transaction_id, site_id, distance_m,
    site_missing = annual_returns_absent,
    site_unknown_evidence = annual_returns_absent | annual_returns_na |
      reported_positive_without_matched_events,
    spill_hrs, spill_count
  )]
  metrics <- prior_exposure_reduce_radius(
    site_metrics, transaction_ids, data$config$radius_thresholds
  )[n_spill_sites > 0L]
  metrics[has_unknown_evidence == TRUE, `:=`(
    spill_hrs = NA_real_, spill_count = NA_real_
  )]
  result <- prior_exposure_metadata(data$transaction_dt)[
    metrics, on = "transaction_id"
  ]
  prior_exposure_attach_rates(result)
  data.table::setnames(
    result, c("transaction_id", "transaction_value"),
    c(contract$id, contract$value)
  )
  prior_exposure_cast_to_schema(
    result[, data$schema$names, with = FALSE], data$schema,
    identifier_label = "transaction identifiers"
  )
}

#' Turn the engine's loaded inputs into fixed-window inputs.
#'
#' Keeps only transactions with at least one Site Group within the largest
#' radius, since the hedonic samples condition on that.
#'
#' @param data Output of `prior_exposure_load_data()` at radius grain.
#' @param crosswalk Site Group crosswalk.
#' @param config Builder configuration with `window_start`, `window_days`,
#'   `base_year`, and `radius_thresholds`.
#' @return A list of the inputs the chunk builders read.
fixed_window_prepare <- function(data, crosswalk, config) {
  ledger <- fixed_window_transactions(
    data$transaction_dt, config$window_start, config$window_days
  )
  ledger <- ledger[transaction_id %in% data$internal_lookup_dt$transaction_id]
  data.table::setkey(ledger, transaction_id)
  years <- seq.int(as.integer(config$base_year), max(ledger$cutoff_year))
  list(
    transaction_dt = ledger,
    internal_lookup_dt = data$internal_lookup_dt,
    raw_events_dt = data$raw_events_dt,
    site_year_flags = fixed_window_site_year_flags(crosswalk, years),
    contract = data$contract,
    schema = fixed_window_public_schema(data$contract$market),
    site_schema = prior_exposure_public_schema(data$contract$market, "site"),
    config = config
  )
}

fixed_window_validate_stage <- function(path, schema, radii, expected_rows,
                                        window_days) {
  prior_exposure_validate_stage(path, schema, radii, expected_rows)
  max_days <- arrow::open_dataset(path) |>
    dplyr::summarise(max_days = max(.data$n_days_in_window)) |>
    dplyr::collect() |>
    dplyr::pull(.data$max_days)
  if (max_days > window_days) {
    stop(
      "Published rows exceed the window length of ", window_days, " days.",
      call. = FALSE
    )
  }
  invisible(TRUE)
}

#' Build and publish one market's fixed-window exposure datasets.
#'
#' The radius dataset has one row per transaction and radius, the site dataset
#' one row per transaction, Site Group, and radius.
#'
#' @param config Builder configuration. `output_path` (radius dataset) and
#'   `site_output_path` (site dataset) must not exist yet.
#' @return `config$output_path`, invisibly.
build_fixed_window_exposure <- function(config) {
  output_paths <- c(radius = config$output_path, site = config$site_output_path)
  for (output_path in output_paths) {
    if (dir.exists(output_path) || dir.exists(paste0(output_path, ".prev"))) {
      stop("Fixed-window output already exists: ", output_path, call. = FALSE)
    }
  }
  loaded <- prior_exposure_load_data(config, config$market, "radius")
  crosswalk <- arrow::read_parquet(
    config$site_group_crosswalk_path,
    col_select = c("site_id", "year", "annual_status", "matched_event_count")
  ) |>
    as.data.frame()
  data <- fixed_window_prepare(loaded, crosswalk, config)
  rm(loaded, crosswalk)
  gc(verbose = FALSE)

  transaction_ids <- data$transaction_dt$transaction_id
  radii <- prior_exposure_validate_radii(config$radius_thresholds)
  logger::log_info(
    "Fixed-window ledger: {length(transaction_ids)} transactions within {max(radii)}m, window_days={config$window_days}"
  )

  stage_paths <- vapply(output_paths, prior_exposure_create_stage, character(1))
  on.exit(unlink(stage_paths, recursive = TRUE), add = TRUE)

  starts <- seq.int(1L, length(transaction_ids), by = as.integer(config$chunk_size))
  written_rows <- c(radius = 0, site = 0)
  for (chunk_index in seq_along(starts)) {
    started_at <- proc.time()[["elapsed"]]
    end <- min(
      starts[[chunk_index]] + as.integer(config$chunk_size) - 1L,
      length(transaction_ids)
    )
    chunk_ids <- transaction_ids[starts[[chunk_index]]:end]
    pairs <- fixed_window_pairs(chunk_ids, data)
    chunk <- fixed_window_radius_chunk(chunk_ids, data, pairs)
    site_chunk <- fixed_window_site_chunk(pairs, data)
    key <- c(data$contract$id, "radius")
    if (nrow(chunk) != data.table::uniqueN(site_chunk, by = key) ||
        anyDuplicated(chunk[, ..key])) {
      stop(
        "Fixed-window chunk ", chunk_index, " does not have one row per ",
        "transaction and radius.",
        call. = FALSE
      )
    }
    prior_exposure_write_chunk(chunk, stage_paths[["radius"]], chunk_index)
    prior_exposure_write_chunk(site_chunk, stage_paths[["site"]], chunk_index)
    written_rows <- written_rows + c(nrow(chunk), nrow(site_chunk))
    logger::log_info(
      "Fixed-window chunk {chunk_index}/{length(starts)}: transactions={length(chunk_ids)}, radius_rows={nrow(chunk)}, site_rows={nrow(site_chunk)}, elapsed_seconds={round(proc.time()[['elapsed']] - started_at, 3)}"
    )
    rm(pairs, chunk, site_chunk)
    gc(verbose = FALSE)
  }

  schemas <- list(radius = data$schema, site = data$site_schema)
  for (grain in names(output_paths)) {
    publish_validated_dataset(
      stage_path = stage_paths[[grain]],
      output_path = output_paths[[grain]],
      validate = function(path) {
        fixed_window_validate_stage(
          path, schemas[[grain]], radii, written_rows[[grain]], config$window_days
        )
      }
    )
    logger::log_info("Published {written_rows[[grain]]} rows to {output_paths[[grain]]}")
  }
  invisible(config$output_path)
}
