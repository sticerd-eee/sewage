# ==============================================================================
# Upstream vs. Downstream Sample Construction Helpers
# ==============================================================================
#
# Purpose: Build nearest, inverse-distance-weighted, and 250 m binned
#          upstream/downstream regression samples matching updown_both_sites,
#          updown_full_weighted, and updown_bins_full_250. Sourced by
#          estimate.R without attaching packages globally.
#
# Author: Jacopo Olivieri
# Date: 2026-12-15
#
# Inputs:
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - upstream_downstream/output/spill_{house,rental}_signed.csv
#   - data/processed/cross_section/{sales,rentals}/prior_to_{sale,rental}_{house,rental}_site
#     (or docs/reports/2026-11-16-001-hedonic-fe-specifications/cache/prior_12m_to_{sale,rental}_site.parquet)
#   - data/processed/repeated_transactions/repeated_{sales,rentals}.parquet
#
# Used by:
#   - docs/reports/2026-12-15-001-upstream-downstream-fe-specifications/estimate.R
#
# ==============================================================================


# ==============================================================================
# 1. Configuration
# ==============================================================================

UPDOWN_CONTROLS <- list(
  Sales = c("property_type", "old_new", "duration"),
  Rentals = c("property_type", "bedrooms", "bathrooms")
)
UPDOWN_RADII <- c(1000L, 500L, 250L) # Descending so nearest_pairs runs once at 1,000 m.
UPDOWN_LATERAL_MAX_M <- 250
UPDOWN_BIN_BREAKS <- c(0, 50, 100, 150, 250)


# ==============================================================================
# 2. Pair Selection & Aggregation Helpers
# ==============================================================================

#' Attach district, calendar, and linear-trend regressors for upstream/downstream models.
prep_updown <- function(d) {
  add_district_year(d) |>
    dplyr::mutate(
      trend = (.data$qtr_id - 1L) / 4,
      yq = .data$qtr_id,
      ym = .data$month_id,
      cq = .data$quarter,
      cm = (.data$month_id - 1L) %% 12L + 1L
    )
}

#' Locate signed river-distance CSV, preferring repo root with Dropbox-sibling fallback.
resolve_river_path <- function(unit) {
  filename <- paste0("spill_", unit, "_signed.csv")
  candidates <- unique(c(
    here::here("upstream_downstream", "output", filename),
    file.path(dirname(normalizePath(here::here("data"), mustWork = FALSE)),
              "upstream_downstream", "output", filename)
  ))
  found <- candidates[file.exists(candidates)]
  if (!length(found)) {
    stop("Could not find ", filename, ". Checked: ",
         paste(candidates, collapse = ", "), call. = FALSE)
  }
  found[1]
}

#' Select paired nearest upstream and downstream overflows per transaction.
#' Retains `river == 0` candidates on both sides so `dist_up > 0, dist_down > 0`
#' disqualifies any transaction co-located with an overflow on the river rather
#' than falling back to a farther overflow; checks exposure completeness after selection.
nearest_pairs <- function(pairs) {
  ranked <- dplyr::arrange(pairs, .data$river, .data$distance_m)
  up <- ranked |>
    dplyr::filter(.data$direction == 1 | .data$river == 0) |>
    dplyr::distinct(.data$id, .keep_all = TRUE) |>
    dplyr::transmute(id = .data$id, up = .data$count, dist_up = .data$river)
  down <- ranked |>
    dplyr::filter(.data$direction != 1 | .data$river == 0) |>
    dplyr::distinct(.data$id, .keep_all = TRUE) |>
    dplyr::transmute(id = .data$id, down = .data$count, dist_down = .data$river)
  dplyr::inner_join(up, down, by = "id") |>
    dplyr::filter(.data$dist_up > 0, .data$dist_down > 0, !is.na(.data$up), !is.na(.data$down))
}

#' Aggregate directional spill exposure across upstream/downstream sides
#' (inverse along-river distance weights or 250 m distance bins), assigning zero to empty sides/bands.
aggregate_pairs <- function(pairs, binned) {
  x <- if (binned) pairs$count else pairs$count / pairs$river
  band <- if (binned) cut(pairs$river, UPDOWN_BIN_BREAKS, labels = FALSE) else 1L
  columns <- if (binned) 1:4 else 1L
  mat <- do.call(cbind, lapply(columns, function(k) {
    cbind(
      x * (pairs$direction == 1 & band == k),
      x * (pairs$direction != 1 & band == k)
    )
  }))
  colnames(mat) <- if (binned) {
    paste0(c("up", "down"), rep(columns, each = 2))
  } else {
    c("up", "down")
  }
  ids <- unique(pairs$id)
  data.frame(id = ids, rowsum(mat, match(pairs$id, ids), reorder = FALSE), row.names = NULL)
}


# ==============================================================================
# 3. Sample Assembly
# ==============================================================================

#' Build all seven upstream/downstream estimation samples for a market and window.
#'
#' @param panel Market label (`"Sales"` or `"Rentals"`).
#' @param window Exposure window (`"prior"` since Jan 2021, or `"12m"` prior 365 days from 2022+).
#' @return Named list of 7 complete-case estimation data frames:
#'   `nearest_{1000,500,250}`, `weighted_{1000,500,250}`, and `bins_250`.
samples <- function(panel, window = "prior") {
  sale <- panel == "Sales"
  unit <- if (sale) "house" else "rental"
  id_col <- paste0(unit, "_id")
  market <- tolower(panel)
  file <- if (sale) "house_price.parquet" else "zoopla/zoopla_rentals.parquet"
  price <- if (sale) "price" else "listing_price"
  fields <- c(
    id_col, price, "lsoa", "msoa", "latitude", "longitude",
    "qtr_id", "month_id", UPDOWN_CONTROLS[[panel]]
  )

  properties <- arrow::open_dataset(here::here("data", "processed", file)) |>
    dplyr::select(dplyr::all_of(fields)) |>
    dplyr::collect() |>
    dplyr::filter(dplyr::if_all(dplyr::all_of(c("lsoa", UPDOWN_CONTROLS[[panel]])), ~ !is.na(.x))) |>
    dplyr::mutate(
      log_price = log(.data[[price]]),
      dplyr::across(
        dplyr::all_of(if (sale) UPDOWN_CONTROLS$Sales else "property_type"),
        forcats::as_factor
      )
    ) |>
    dplyr::rename(id = dplyr::all_of(id_col))

  river <- rio::import(resolve_river_path(unit)) |>
    dplyr::filter(
      .data$spill_lateral_m <= UPDOWN_LATERAL_MAX_M,
      .data[[paste0(unit, "_lateral_m")]] <= UPDOWN_LATERAL_MAX_M,
      abs(.data$signed_dist_m) <= max(UPDOWN_RADII)
    ) |>
    dplyr::transmute(
      id = .data[[id_col]],
      site_id = .data$site_id,
      direction = .data$direction,
      river = abs(.data$signed_dist_m),
      straight = .data[[paste0("spill_", unit, "_euclid_m")]]
    )

  sites <- if (window == "12m") {
    # The 365 days before transactions from 2022 onward, built by prior_12m_exposure.R.
    arrow::open_dataset(here::here(
      "docs", "reports", "2026-11-16-001-hedonic-fe-specifications", "cache",
      paste0("prior_12m_to_", if (sale) "sale" else "rental", "_site.parquet")
    ))
  } else {
    arrow::open_dataset(here::here(
      "data", "processed", "cross_section", market,
      if (sale) "prior_to_sale_house_site" else "prior_to_rental_rental_site"
    ))
  }

  # Scan once at <= 1000 m and slice tighter cutoffs in memory.
  if ("radius" %in% names(sites)) {
    max_radius <- max(UPDOWN_RADII)
    sites <- dplyr::filter(sites, .data$radius == max_radius)
  }
  all_prior <- sites |>
    dplyr::select(dplyr::all_of(c(
      id_col, "site_id", "distance_m", "spill_count_weekly_avg", "spill_hrs_weekly_avg"
    ))) |>
    dplyr::collect() |>
    dplyr::transmute(
      id = .data[[id_col]],
      site_id = .data$site_id,
      distance_m = .data$distance_m,
      # NA-Propagation Convention: mask count when spill hours are unavailable.
      count = ifelse(is.na(.data$spill_hrs_weekly_avg), NA_real_, .data$spill_count_weekly_avg)
    )

  out <- list()
  for (rad in UPDOWN_RADII) {
    prior_rows <- dplyr::filter(all_prior, .data$distance_m <= rad)
    # Any missing overflow within straight-line radius `rad` disqualifies weighted/binned sums.
    missing_ids <- unique(prior_rows$id[is.na(prior_rows$count)])
    pairs <- dplyr::inner_join(
      prior_rows,
      dplyr::filter(river, .data$straight <= rad, .data$river <= rad),
      by = c("id", "site_id")
    )
    if (rad == max(UPDOWN_RADII)) {
      nearest <- nearest_pairs(pairs)
      for (cutoff in UPDOWN_RADII) {
        out[[paste0("nearest_", cutoff)]] <- dplyr::filter(
          nearest, .data$dist_up <= cutoff, .data$dist_down <= cutoff
        )
      }
    }
    complete <- dplyr::filter(pairs, !.data$id %in% missing_ids, !is.na(.data$direction), .data$river > 0)
    out[[paste0("weighted_", rad)]] <- aggregate_pairs(complete, FALSE)
    if (rad == min(UPDOWN_RADII)) out$bins_250 <- aggregate_pairs(complete, TRUE)
  }

  properties <- properties |>
    dplyr::filter(.data$id %in% unique(unlist(lapply(out, "[[", "id")))) |>
    prep_updown()
  properties$property <- fe_grid_property_ids(properties$id, id_col, market)
  lapply(out, function(x) {
    d <- dplyr::inner_join(x, properties, by = "id") |>
      dplyr::arrange(.data$id) |>
      as.data.frame()
    stopifnot(!anyDuplicated(d$id), all(stats::complete.cases(d)))
    d
  })
}
