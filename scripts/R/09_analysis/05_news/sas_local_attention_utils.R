# ==============================================================================
# Local SAS Attention Utilities
# ==============================================================================
#
# Purpose: Measure the Surfers Against Sewage (SAS) notifications linked to the
#          overflows near each property for the local public-attention analyses.
#
# Author: Thoriq Akbar
# Date: 2026-11-16
#
# ==============================================================================

#' Load the overflow-to-SSRS link, coverage, and quarterly notification counts
#'
#' Counts stop at the end of the quarter before the transaction quarter.
#'
#' @param sas_dir Directory with the SAS processed outputs.
#' @param end_qtr_id Last transaction quarter (2021 Q1 = 1).
#' @param window NULL for the count since January 2021, or the number of
#'   trailing quarters. `cum` starts at the first full count.
#' @param notifications_file Notification file in `sas_dir`, which sets the
#'   notification rule.
#' @return List with `link`, `status`, `cum` (location x transaction quarter,
#'   with `covered`: on the platform in every quarter counted), and
#'   `first_qtr_id`.
load_sas_overflow_link <- function(sas_dir, end_qtr_id = 16L, window = NULL,
                                   notifications_file = "sas_notifications.parquet") {
  link <- arrow::read_parquet(file.path(sas_dir, "site_group_ssrs_link.parquet"))
  status <- arrow::read_parquet(file.path(sas_dir, "site_group_bathing_water_status.parquet"))
  coverage <- arrow::read_parquet(file.path(sas_dir, "ssrs_location_coverage_yearly.parquet")) |>
    dplyr::mutate(covered = TRUE)

  # All extract locations, because the coordinate match also uses unlinked ones
  locations <- arrow::read_parquet(
    file.path(sas_dir, "sas_spills.parquet"), col_select = "location_key"
  ) |>
    dplyr::distinct() |>
    dplyr::pull("location_key") |>
    sort()
  counts <- arrow::read_parquet(
    file.path(sas_dir, notifications_file),
    col_select = c("location_key", "month_id")
  ) |>
    dplyr::filter(
      .data$month_id >= 1L, .data$month_id <= 3L * (end_qtr_id - 1L)
    ) |>
    dplyr::mutate(notif_qtr = (.data$month_id - 1L) %/% 3L + 1L) |>
    dplyr::count(.data$location_key, .data$notif_qtr, name = "notif_count")

  # Notifications in quarters 1..q-1 (or q-window..q-1) for transaction quarter q
  first_qtr_id <- if (is.null(window)) 2L else window + 1L
  cum <- tidyr::expand_grid(location_key = locations, notif_qtr = seq_len(end_qtr_id - 1L)) |>
    dplyr::left_join(counts, by = c("location_key", "notif_qtr"), relationship = "one-to-one") |>
    dplyr::mutate(
      notif_count = dplyr::coalesce(.data$notif_count, 0L),
      year = 2021L + (.data$notif_qtr - 1L) %/% 4L
    ) |>
    dplyr::left_join(coverage, by = c("location_key", "year"), relationship = "many-to-one") |>
    dplyr::arrange(.data$location_key, .data$notif_qtr) |>
    dplyr::mutate(
      cum_notif = cumsum(.data$notif_count),
      # Quarters off the platform, where notifications are unknown
      cum_off = cumsum(is.na(.data$covered)),
      .by = "location_key"
    ) |>
    dplyr::mutate(
      dplyr::across(
        c("cum_notif", "cum_off"),
        ~ if (is.null(window)) .x else .x - dplyr::lag(.x, window, default = 0L)
      ),
      .by = "location_key"
    ) |>
    dplyr::mutate(qtr_id = .data$notif_qtr + 1L, covered = .data$cum_off == 0L) |>
    dplyr::filter(.data$qtr_id >= first_qtr_id) |>
    dplyr::select("location_key", "qtr_id", "cum_notif", "covered")

  list(link = link, status = status, cum = cum, first_qtr_id = first_qtr_id)
}

#' Attach the overflow-linked local attention measure to transactions
#'
#' Drops a property if it has no linked Site Group within the radius, if any
#' Site Group there has unknown bathing-water status, if a linked location is
#' off the platform in a quarter the count covers, or if it has no notifications,
#' because the log is undefined at zero.
#'
#' @param data Transactions with an `id` column and `qtr_id`. Those before
#'   `sas$first_qtr_id` are dropped.
#' @param lookup_path Property-to-Site-Group lookup (*_site_group_pairs_within_10km.parquet).
#' @param id_col Identifier column name in the lookup.
#' @param radius Property-to-overflow radius in metres.
#' @param sas List from `load_sas_overflow_link()`.
#' @return List with `data`, which gains `attention` and `cum_notif`, and the
#'   sample counts in `attrition`.
attach_overflow_attention <- function(data, lookup_path, id_col, radius, sas) {
  data <- dplyr::filter(data, .data$qtr_id >= sas$first_qtr_id)
  relevant <- dplyr::filter(sas$status, .data$bw_status %in% c("linked", "unknown"))
  pairs <- arrow::open_dataset(lookup_path) |>
    dplyr::select(id = dplyr::all_of(id_col), "site_id", "distance_m") |>
    dplyr::filter(.data$distance_m <= radius, .data$site_id %in% relevant$site_id) |>
    dplyr::collect() |>
    dplyr::filter(.data$id %in% data$id) |>
    dplyr::left_join(relevant, by = "site_id", relationship = "many-to-one")

  in_scope <- unique(pairs$id[pairs$bw_status == "linked"])
  complete <- setdiff(in_scope, pairs$id[pairs$bw_status == "unknown"])

  # A Site Group can link several properties to several SSRS locations.
  stopifnot(
    !anyDuplicated(pairs[c("id", "site_id")]),
    !anyDuplicated(sas$link[c("site_id", "location_key")])
  )
  ssrs_sets <- pairs |>
    dplyr::filter(.data$id %in% complete) |>
    dplyr::inner_join(sas$link, by = "site_id", relationship = "many-to-many") |>
    dplyr::distinct(.data$id, .data$location_key)

  scored <- data |>
    dplyr::select("id", "qtr_id") |>
    dplyr::inner_join(ssrs_sets, by = "id", relationship = "one-to-many") |>
    dplyr::left_join(sas$cum, by = c("location_key", "qtr_id"), relationship = "many-to-one") |>
    dplyr::summarise(
      cum_notif = sum(.data$cum_notif),
      all_covered = all(.data$covered),
      .by = "id"
    )
  stopifnot(!anyNA(scored$cum_notif))

  covered <- dplyr::inner_join(
    data, dplyr::filter(scored, .data$all_covered), by = "id", relationship = "one-to-one"
  )
  out <- covered |>
    dplyr::filter(.data$cum_notif > 0) |>
    dplyr::mutate(attention = log(.data$cum_notif))

  list(
    data = out,
    attrition = tibble::tibble(
      radius = radius,
      n_base = nrow(data),
      n_linked_overflow = length(in_scope),
      n_complete_status = length(complete),
      n_covered = nrow(covered),
      n_positive = nrow(out),
      share_zero = mean(covered$cum_notif == 0)
    )
  )
}
