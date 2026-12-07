# ==============================================================================
# Local SAS Attention Utilities
# ==============================================================================
#
# Purpose: Build log SAS notifications at the SSRS locations linked to the Site
#          Groups near each property, counted to the end of the quarter before
#          the transaction quarter, for the local attention analyses.
#
# Author: Thoriq Akbar
# Date: 2026-11-16
#
# ==============================================================================

#' Load the overflow-to-SSRS link, coverage and quarterly notification counts
#'
#' @param sas_dir Directory with the SAS processed outputs.
#' @param end_qtr_id Last transaction quarter (2021 Q1 = 1).
#' @param all_feed_locations Build `cum` for every location in the SAS spill
#'   extract (coordinate-match robustness), not only the linked ones.
#' @param window NULL for the count since January 2021, or the number of
#'   trailing quarters. Counts stop at the end of the quarter before the
#'   transaction quarter, and `cum` starts at the first full count.
#' @return List with `link`, `status`, `cum` (location x transaction quarter,
#'   with `covered`) and `first_qtr_id`.
load_sas_overflow_link <- function(sas_dir, end_qtr_id = 16L, all_feed_locations = FALSE,
                                   window = NULL) {
  link <- arrow::read_parquet(file.path(sas_dir, "site_group_ssrs_link.parquet"))
  status <- arrow::read_parquet(file.path(sas_dir, "site_group_bw_status.parquet"))
  coverage <- arrow::read_parquet(file.path(sas_dir, "ssrs_coverage.parquet")) |>
    dplyr::mutate(covered = TRUE)

  locations <- if (all_feed_locations) {
    arrow::read_parquet(file.path(sas_dir, "sas_spills.parquet"), col_select = "location_key") |>
      dplyr::distinct() |>
      dplyr::pull("location_key") |>
      sort()
  } else {
    sort(unique(link$location_key))
  }
  counts <- arrow::read_parquet(
    file.path(sas_dir, "sas_notifications.parquet"),
    col_select = c("location_key", "month_id")
  ) |>
    dplyr::filter(
      .data$location_key %in% locations,
      .data$month_id >= 1L, .data$month_id <= 3L * (end_qtr_id - 1L)
    ) |>
    dplyr::mutate(notif_qtr = (.data$month_id - 1L) %/% 3L + 1L) |>
    dplyr::count(.data$location_key, .data$notif_qtr, name = "notif_count")

  # Notifications in quarters 1..q-1 (or q-window..q-1) for transaction quarter q
  first_qtr_id <- if (is.null(window)) 2L else window + 1L
  cum <- tidyr::expand_grid(location_key = locations, notif_qtr = seq_len(end_qtr_id - 1L)) |>
    dplyr::left_join(counts, by = c("location_key", "notif_qtr")) |>
    dplyr::mutate(notif_count = dplyr::coalesce(.data$notif_count, 0L)) |>
    dplyr::arrange(.data$location_key, .data$notif_qtr) |>
    dplyr::mutate(cum_notif = cumsum(.data$notif_count), .by = "location_key") |>
    dplyr::mutate(
      cum_notif = if (is.null(window)) .data$cum_notif
                  else .data$cum_notif - dplyr::lag(.data$cum_notif, window, default = 0L),
      .by = "location_key"
    ) |>
    dplyr::mutate(qtr_id = .data$notif_qtr + 1L) |>
    dplyr::filter(.data$qtr_id >= first_qtr_id) |>
    dplyr::mutate(year = 2021L + (.data$qtr_id - 1L) %/% 4L) |>
    dplyr::left_join(coverage, by = c("location_key", "year")) |>
    dplyr::mutate(covered = dplyr::coalesce(.data$covered, FALSE)) |>
    dplyr::select("location_key", "qtr_id", "cum_notif", "covered")

  stopifnot(
    !anyDuplicated(status$site_id),
    all(link$site_id %in% status$site_id[status$bw_status == "linked"])
  )
  list(link = link, status = status, cum = cum, first_qtr_id = first_qtr_id)
}

#' Attach the overflow-linked local attention measure to transactions
#'
#' @param data Transactions with an `id` column and `qtr_id`, from
#'   `sas$first_qtr_id` onward.
#' @param lookup_path Property-to-Site-Group lookup (spill_*_lookup.parquet).
#' @param id_col Identifier column name in the lookup.
#' @param radius Property-to-overflow radius in metres.
#' @param sas List from `load_sas_overflow_link()`.
#' @return `data` with `attention`, `cum_notif` and `n_ssrs`, attrition counts
#'   attached as attribute "attrition". Properties are dropped if they have no
#'   linked Site Group within the radius, a Site Group of unknown bathing-water
#'   status or a linked location off the platform in the transaction year
#'   (NA-Propagation Convention, CONCEPTS.md), or zero notifications, because
#'   the log is undefined at zero.
attach_overflow_attention <- function(data, lookup_path, id_col, radius, sas) {
  stopifnot(all(data$qtr_id >= sas$first_qtr_id))
  ids <- unique(data$id)
  pairs <- arrow::open_dataset(lookup_path) |>
    dplyr::select(dplyr::all_of(c(id_col, "site_id", "distance_m"))) |>
    dplyr::filter(.data$distance_m <= radius) |>
    dplyr::collect() |>
    dplyr::rename(id = dplyr::all_of(id_col)) |>
    dplyr::filter(.data$id %in% ids) |>
    dplyr::left_join(sas$status, by = "site_id") |>
    dplyr::mutate(bw_status = dplyr::coalesce(.data$bw_status, "unknown"))

  per_id <- pairs |>
    dplyr::summarise(
      n_linked = sum(.data$bw_status == "linked"),
      n_unknown = sum(.data$bw_status == "unknown"),
      .by = "id"
    )
  in_scope <- per_id$id[per_id$n_linked > 0L]
  complete <- per_id$id[per_id$n_linked > 0L & per_id$n_unknown == 0L]

  ssrs_sets <- pairs |>
    dplyr::filter(.data$bw_status == "linked", .data$id %in% complete) |>
    dplyr::select("id", "site_id") |>
    dplyr::inner_join(sas$link, by = "site_id", relationship = "many-to-many") |>
    dplyr::distinct(.data$id, .data$location_key)

  scored <- data |>
    dplyr::filter(.data$id %in% complete) |>
    dplyr::select("id", "qtr_id") |>
    dplyr::inner_join(ssrs_sets, by = "id", relationship = "one-to-many") |>
    dplyr::left_join(sas$cum, by = c("location_key", "qtr_id")) |>
    dplyr::summarise(
      cum_notif = sum(.data$cum_notif),
      all_covered = all(.data$covered),
      n_ssrs = dplyr::n(),
      .by = c("id", "qtr_id")
    )
  stopifnot(!anyNA(scored$cum_notif))

  covered <- data |>
    dplyr::inner_join(dplyr::filter(scored, .data$all_covered), by = c("id", "qtr_id"))
  out <- covered |>
    dplyr::filter(.data$cum_notif > 0) |>
    dplyr::mutate(attention = log(.data$cum_notif))

  stopifnot(!anyDuplicated(out$id))
  attr(out, "attrition") <- tibble::tibble(
    radius = radius,
    n_base = length(ids),
    n_linked_overflow = length(in_scope),
    n_complete_status = length(complete),
    n_covered = nrow(covered),
    n_positive = nrow(out),
    share_zero = mean(covered$cum_notif == 0)
  )
  out
}

#' Print the attrition of the local sample
#'
#' @param data Output of `attach_overflow_attention()`.
#' @param label Market label for the printed line.
#' @return NULL, invisibly.
print_overflow_attrition <- function(data, label) {
  attrition <- attr(data, "attrition")
  cat(sprintf(
    paste0("  %s (overflows <= %dm): base %s, with a linked overflow %s, ",
           "complete bathing-water status %s, SSRS covered %s, ",
           "notifications > 0 %s (dropped %.1f%%)\n"),
    label, attrition$radius, format(attrition$n_base, big.mark = ","),
    format(attrition$n_linked_overflow, big.mark = ","),
    format(attrition$n_complete_status, big.mark = ","),
    format(attrition$n_covered, big.mark = ","),
    format(attrition$n_positive, big.mark = ","),
    100 * attrition$share_zero
  ))
  invisible(NULL)
}
