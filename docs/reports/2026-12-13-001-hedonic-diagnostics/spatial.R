# Spatial controls and distance decay in prior-to-transaction weekly exposure.
source(here::here("docs", "reports", "2026-12-13-001-hedonic-diagnostics", "common.R"))

radius_set <- c(250L, 500L, 1000L)
ring_limits <- c(50L, 100L, radius_set)
ring_terms <- paste0("r", ring_limits)

# Restrict the in-memory frame to the common predictors used below.
sample_at <- function(market, radius) {
  pc <- if (market == "Sales") c("old_new", "duration") else c("bedrooms", "bathrooms")
  cols <- c("id", "log_price", "x", "n_spill_sites", "min_distance", "easting", "northing",
            "latitude", "longitude", "property_type", pc, "trend", "cq", "year", "yq", "lad", "lsoa")
  d <- get_data(market, radius)[, cols]
  stopifnot(!anyDuplicated(d$id), all(is.finite(d$x)), all(d$n_spill_sites > 0),
            all(d$min_distance > 0 & d$min_distance <= radius))
  d
}

spatial_controls <- function(market) {
  d <- sample_at(market, 250L)
  coords <- read_parquet(here::here("docs", "reports", "2026-12-09-001-public-attention-updown-river",
                                   "cache", "coord_river_cso_dist.parquet"),
                         col_select = c("easting", "northing", "river_dist_m"))
  geo <- d |>
    mutate(across(c(easting, northing), as.integer)) |>
    left_join(coords, by = c("easting", "northing"), relationship = "many-to-one") |>
    filter(is.finite(river_dist_m)) |>
    mutate(
      river_100m = river_dist_m / 100,
      cso_100m = min_distance / 100,
      river_band = cut(river_dist_m, c(0, 50, 100, 250, 500, 1000, Inf), include.lowest = TRUE),
      cso_band = cut(min_distance, seq(0, 250, 50), include.lowest = TRUE),
      distance_cell = interaction(river_band, cso_band, drop = TRUE),
      site_band = factor(pmin(n_spill_sites, 3L))
    )
  single <- geo[geo$n_spill_sites == 1, ]
  message(market, " matched to river: ", nrow(geo), " of ", nrow(d),
          ". One site: ", nrow(single))
  stopifnot(!anyNA(geo$distance_cell))
  print(table(geo$river_band, geo$cso_band))
  print(table(geo$n_spill_sites))
  designs <- c(
    geo_base = "x",
    river_linear = "x + river_100m",
    river_bins = "x + river_band",
    cso_linear = "x + cso_100m",
    sites_linear = "x + n_spill_sites",
    river_cso = "x + river_band + cso_100m",
    river_cso_n = "x + river_band + cso_100m + n_spill_sites",
    geo_bands = "x + river_band + cso_band + site_band",
    geo_flexible = "x + distance_cell + site_band",
    geo_one_base = "x",
    geo_one_flexible = "x + distance_cell"
  )
  rows <- bind_rows(lapply(names(designs), function(key) {
    message(market, " ", key)
    dd <- if (startsWith(key, "geo_one_")) single else geo
    fit_grid(dd, market, key, designs[[key]])
  }))
  # Distance controls must preserve the matched sample within each time design.
  stopifnot(all(tapply(rows$n, list(rows$spec, startsWith(rows$variant, "geo_one_")),
                       function(z) length(unique(z))) == 1))
  rows
}

# The 1 km partition enumerates each pair once. The sample_at() filter uses
# the current radius. Missing outer records cannot exclude an otherwise
# valid inner-radius transaction.
read_pairs <- function(market) {
  path <- switch(market, Sales = "prior_to_sale_site_group_pairs", Rentals = "prior_to_rental_site_group_pairs")
  key <- if (market == "Sales") "house_id" else "rental_id"
  p <- open_dataset(here::here("data", "processed", "analysis_datasets", "cross_section", tolower(market),
                              path, "radius=1000")) |>
    select(all_of(c(key, "site_id", "distance_m", "spill_count_weekly_avg"))) |>
    collect() |>
    as.data.frame()
  names(p)[1] <- "id"
  stopifnot(!anyDuplicated(data.table::as.data.table(p), by = c("id", "site_id")),
            all(p$distance_m > 0 & p$distance_m <= 1000))
  p
}

add_weights <- function(d, pairs, radius) {
  index <- match(pairs$id, d$id, nomatch = 0L)
  keep <- index > 0 & pairs$distance_m <= radius
  index <- index[keep]
  distance <- pairs$distance_m[keep]
  rate <- pairs$spill_count_weekly_avg[keep]
  stopifnot(all(is.finite(rate)), all(tabulate(index, nrow(d)) == d$n_spill_sites))
  # Zero in an empty band is structural. All sites in the radius have
  # already passed the coverage and nonmissing-rate checks above.
  group_order <- match(seq_len(nrow(d)), unique(index))
  by_transaction <- function(values) {
    rowsum(values, index, reorder = FALSE, na.rm = FALSE)[group_order, , drop = FALSE]
  }
  weighted <- by_transaction(cbind(
    flat = rate,
    idw = rate * 100 / distance,
    floor10 = rate * 100 / pmax(10, distance),
    exp = rate * 2^(-distance / 100)
  ))
  stopifnot(max(abs(weighted[, "flat"] - d$x)) < 1e-10)
  message(radius, "m, ", nrow(d), " transactions, ", length(rate),
          " pairs, ", sum(distance < 10), " pairs below 10 m. Minimum ", min(distance), " m.")
  if (radius == 1000L) {
    band <- cut(distance, c(0L, ring_limits), labels = FALSE)
    for (j in seq_along(ring_terms)) {
      in_band <- as.integer(band == j)
      sums <- by_transaction(cbind(in_band * rate, in_band))
      d[[ring_terms[j]]] <- sums[, 1L]
      d[[paste0("n", ring_limits[j])]] <- sums[, 2L]
    }
    stopifnot(max(abs(rowSums(d[, ring_terms]) - d$x)) < 1e-10,
              all(rowSums(d[, paste0("n", ring_limits)]) == d$n_spill_sites))
    print(colSums(d[, ring_terms] > 0))
  }
  cbind(d, weighted)
}

# Report the covariance-aware inner-minus-outer contrast. A second test
# compares all five slopes, using four independent differences.
fit_rings <- function(d, market, variant, counts = FALSE) {
  message(market, " ", variant)
  rhs <- paste(c(ring_terms, if (counts) paste0("n", ring_limits)), collapse = " + ")
  contrasts <- cbind(diag(4), -1)
  bind_rows(lapply(seq_along(time_names), function(spec) {
    m <- fit_one(d, market, spec, rhs)
    b <- coef(m)[ring_terms]
    v <- vcov(m)[ring_terms, ring_terms]
    delta <- contrasts %*% b
    covariance <- contrasts %*% v %*% t(contrasts)
    stat <- drop(crossprod(delta, solve(covariance, delta)))
    stopifnot(all(is.finite(b)), all(diag(v) > 0), covariance[1, 1] > 0,
              is.finite(stat), stat >= 0)
    data.frame(market, spec, variant, term = c(ring_terms, "near_minus_far"),
               b = c(unname(b), delta[1]), se = sqrt(c(unname(diag(v)), covariance[1, 1])),
               n = nobs(m), sd_x = NA_real_,
               p_equal = c(rep(NA_real_, 5), pchisq(stat, 4L, lower.tail = FALSE)))
  }))
}

distance_decay <- function(market) {
  pairs <- read_pairs(market)
  # Order the common sample identically at each radius. The explicit
  # intersection also works if a future data release breaks nesting.
  ids <- lapply(radius_set, function(radius) sample_at(market, radius)$id)
  common_ids <- Reduce(intersect, ids)
  message(market, " common sample before FE removal: ", length(common_ids))
  results <- list()
  for (radius in radius_set) {
    d <- add_weights(sample_at(market, radius), pairs, radius)
    common <- d[match(common_ids, d$id), ]
    stopifnot(identical(common$id, common_ids))
    for (sample in c("common", "max")) {
      dd <- if (sample == "max") d else common
      for (weight in c("flat", "idw", "floor10", "exp")) {
        key <- paste(weight, radius, sample, sep = "_")
        message(format(Sys.time(), "%T"), " ", market, " ", key)
        dd$x <- dd[[weight]]
        results[[key]] <- fit_grid(dd, market, key)
      }
      if (radius == 1000L) {
        key <- paste0("rings_", sample)
        results[[key]] <- fit_rings(dd, market, key)
        key <- paste0("rings_counts_", sample)
        results[[key]] <- fit_rings(dd, market, key, counts = TRUE)
      }
    }
  }
  rows <- bind_rows(results)
  same_n <- rows |>
    mutate(group = ifelse(endsWith(variant, "_common"), "common",
                          ifelse(startsWith(variant, "rings_"), "1000",
                                 sub("^[^_]+_([0-9]+)_max$", "\\1", variant)))) |>
    group_by(spec, group) |>
    summarise(n_sizes = n_distinct(n), .groups = "drop")
  stopifnot(all(same_n$n_sizes == 1L))
  rows
}

save_spatial <- function(rows) {
  stopifnot(!anyDuplicated(rows[, c("market", "spec", "variant", "term")]),
            all(is.finite(rows$b)), all(is.finite(rows$se) & rows$se > 0),
            all(is.finite(rows$p_equal) == (rows$term == "near_minus_far")))
  # The coordinate cache currently matches all eligible 250 m transactions.
  # A change in that overlap requires separate geographic benchmarks.
  reference <- rows[rows$variant == "geo_base", ]
  flat <- rows[rows$variant == "flat_250_max", ]
  stopifnot(identical(reference$market, flat$market), identical(reference$spec, flat$spec),
            all(reference$n == flat$n), max(abs(reference$b - flat$b)) < 1e-10,
            max(abs(reference$se - flat$se)) < 1e-10)
  save_rows(rows, "spatial")
}

if (sys.nframe() == 0L) {
  save_spatial(bind_rows(lapply(markets, function(market) {
    bind_rows(spatial_controls(market), distance_decay(market))
  })))
}
