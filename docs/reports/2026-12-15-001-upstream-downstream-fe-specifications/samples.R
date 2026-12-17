# Sample rules follow updown_both_sites, updown_full_weighted and
# updown_bins_full_250 on az/upstream-downstream (1395591). Distances are in metres.
suppressPackageStartupMessages({
  library(arrow); library(rio); library(dplyr); library(fixest); library(here)
})
source(here("scripts", "R", "09_analysis", "utils_table_formatting.R"))

# District is the local authority district, taken from the LSOA name.
prep <- function(d) {
  mutate(d,
    lad = sub(" [0-9]{3}[A-Z]$", "", lsoa),
    year = 2021L + (qtr_id - 1L) %/% 4L,
    trend = (qtr_id - 1L) / 4,
    yq = qtr_id, ym = month_id,
    cq = (qtr_id - 1L) %% 4L + 1L, cm = (month_id - 1L) %% 12L + 1L
  )
}

# Repeat transactions share a property ID. Keep each unmapped transaction
# as a separate property, with IDs in a different namespace.
property_ids <- function(ids, id, market) {
  mapping <- open_dataset(here("data", "processed", "repeated_transactions",
                               paste0("repeated_", market, ".parquet"))) |>
    select(all_of(c(id, "repeat_id"))) |>
    filter(.data[[id]] %in% ids) |>
    collect()
  stopifnot(!anyNA(ids), !anyDuplicated(ids), !anyDuplicated(mapping[[id]]), !anyNA(mapping$repeat_id))
  rid <- mapping$repeat_id[match(ids, mapping[[id]])]
  key <- ifelse(is.na(rid), paste0("t", ids), paste0("r", rid))
  match(key, unique(key))
}


controls <- list(Sales = c("property_type", "old_new", "duration"),
                 Rentals = c("property_type", "bedrooms", "bathrooms"))

# Select first, then check completeness. A zero-distance candidate is
# nearest in both directions and disqualifies the transaction.
nearest_pairs <- function(pairs) {
  ranked <- arrange(pairs, river, distance_m)
  up <- ranked |>
    filter(direction == 1 | river == 0) |>
    distinct(id, .keep_all = TRUE) |>
    transmute(id, up = count, dist_up = river)
  down <- ranked |>
    filter(direction != 1 | river == 0) |>
    distinct(id, .keep_all = TRUE) |>
    transmute(id, down = count, dist_down = river)
  inner_join(up, down, by = "id") |>
    filter(dist_up > 0, dist_down > 0, !is.na(up), !is.na(down))
}

# Aggregate both sides, assigning zero to an empty side or band.
aggregate_pairs <- function(pairs, binned) {
  x <- if (binned) pairs$count else pairs$count / pairs$river
  band <- if (binned) cut(pairs$river, c(0, 50, 100, 150, 250), labels = FALSE) else 1L
  columns <- if (binned) 1:4 else 1L
  mat <- do.call(cbind, lapply(columns, function(k) {
    cbind(x * (pairs$direction == 1 & band == k),
          x * (pairs$direction != 1 & band == k))
  }))
  colnames(mat) <- if (binned) paste0(c("up", "down"), rep(columns, each = 2)) else c("up", "down")
  ids <- unique(pairs$id)
  data.frame(id = ids, rowsum(mat, match(pairs$id, ids), reorder = FALSE), row.names = NULL)
}

samples <- function(panel, window = "prior") {
  sale <- panel == "Sales"
  unit <- if (sale) "house" else "rental"
  id <- paste0(unit, "_id")
  market <- tolower(panel)
  file <- if (sale) "house_price.parquet" else "zoopla/zoopla_rentals.parquet"
  price <- if (sale) "price" else "listing_price"
  fields <- c(id, price, "lsoa", "msoa", "latitude", "longitude", "qtr_id", "month_id", controls[[panel]])
  properties <- open_dataset(here("data", "processed", file)) |>
    select(all_of(fields)) |> collect() |>
    filter(if_all(all_of(c("lsoa", controls[[panel]])), ~ !is.na(.x))) |>
    mutate(log_price = log(.data[[price]]),
           across(all_of(if (sale) controls$Sales else "property_type"), forcats::as_factor)) |>
    rename(id = all_of(id))
  # The project data directory can be a symlink to the shared Dropbox project.
  river_root <- file.path(dirname(normalizePath(here("data"))), "upstream_downstream", "output")
  river <- import(file.path(river_root, paste0("spill_", unit, "_signed.csv"))) |>
    filter(spill_lateral_m <= 250, .data[[paste0(unit, "_lateral_m")]] <= 250,
           abs(signed_dist_m) <= 1000) |>
    transmute(id = .data[[id]], site_id, direction, river = abs(signed_dist_m),
              straight = .data[[paste0("spill_", unit, "_euclid_m")]])
  sites <- if (window == "12m") {
    # The 365 days before transactions from 2022 onward, built by the hedonic
    # report's prior_12m_exposure.R.
    open_dataset(here("docs", "reports", "2026-11-16-001-hedonic-fe-specifications", "cache",
                      paste0("prior_12m_to_", if (sale) "sale" else "rental", "_site.parquet")))
  } else {
    open_dataset(here("data", "processed", "cross_section", market,
                      if (sale) "prior_to_sale_house_site" else "prior_to_rental_rental_site"))
  }
  out <- list()
  for (rad in c(1000L, 500L, 250L)) {
    prior_rows <- sites |>
      filter(radius == rad) |>
      select(all_of(c(id, "site_id", "distance_m", "spill_count_weekly_avg", "spill_hrs_weekly_avg"))) |>
      collect() |>
      transmute(id = .data[[id]], site_id, distance_m,
                count = ifelse(is.na(spill_hrs_weekly_avg), NA_real_, spill_count_weekly_avg))
    missing_ids <- unique(prior_rows$id[is.na(prior_rows$count)])
    pairs <- inner_join(prior_rows, filter(river, straight <= rad, .data$river <= rad),
                        by = c("id", "site_id"))
    if (rad == 1000L) {
      nearest <- nearest_pairs(pairs)
      for (cutoff in c(1000, 500, 250)) {
        out[[paste0("nearest_", cutoff)]] <- filter(nearest, dist_up <= cutoff, dist_down <= cutoff)
      }
    }
    complete <- filter(pairs, !id %in% missing_ids, !is.na(direction), river > 0)
    out[[paste0("weighted_", rad)]] <- aggregate_pairs(complete, FALSE)
    if (rad == 250L) out$bins_250 <- aggregate_pairs(complete, TRUE)
  }
  properties <- properties |> filter(id %in% unique(unlist(lapply(out, "[[", "id")))) |> prep()
  properties$property <- property_ids(properties$id, id, market)
  lapply(out, function(x) {
    d <- inner_join(x, properties, by = "id") |> arrange(id) |> as.data.frame()
    stopifnot(!anyDuplicated(d$id), all(complete.cases(d)))
    d
  })
}
