# Exposure window diagnostics at 250 m. Run from the project root.
# Rscript docs/reports/2026-12-13-001-hedonic-diagnostics/windows.R
# Optional arguments: build (exposure cache only), fit (reuse the built cache).
suppressPackageStartupMessages({
  library(data.table)
  library(arrow)
  library(dplyr)
})
options(arrow.use_altrep = FALSE)
data.table::setDTthreads(2L)
arrow::set_cpu_count(2L)
for (util in c("spill_aggregation", "site_group", "dataset_publication",
               "prior_exposure", "fixed_window_exposure")) {
  source(here::here("scripts", "R", "utils", paste0(util, "_utils.R")))
}
report <- here::here("docs", "reports", "2026-12-13-001-hedonic-diagnostics")
cache <- function(label) file.path(report, "cache", paste0("windows_", label, ".rds"))
dir.create(file.path(report, "cache"), recursive = TRUE, showWarnings = FALSE)
caps <- c(m03 = 91L, m06 = 182L, m12 = 365L, m24 = 730L)
origin <- as.Date("2021-01-01")
year_starts <- as.integer(as.Date(paste0(2020:2025, "-01-01")) - origin)
jan <- function(y) year_starts[y - 2019L]
years_at <- function(day) 2020L + findInterval(day, jan(2021:2025))
utc <- function(day) as.POSIXct(origin, tz = "UTC") + 86400 * day
markets <- c("Sales", "Rentals")
input <- function(...) here::here("data", "processed", ...)
read_250 <- function(market, family, cols) {
  id_col <- if (market == "Sales") "house_id" else "rental_id"
  z <- open_dataset(input("analysis_datasets", "cross_section", tolower(market), family, "radius=250")) |>
    select(all_of(c(id_col, cols))) |> collect() |> as.data.frame() |> as.data.table()
  setnames(z, id_col, "id")
  z
}

# One row per transaction-site pair, even if prior exposure was unknown.
# Both markets' endpoints are UTC midnight and the prior window starts Jan 1, 2021.
pairs_for <- function(market) {
  family <- if (market == "Sales") "prior_to_sale_site_group_pairs" else "prior_to_rental_site_group_pairs"
  p <- read_250(market, family, c("n_days_in_window", "site_id", "spill_count"))
  stopifnot(!anyDuplicated(p, by = c("id", "site_id")), all(p$n_days_in_window >= 30L))
  p[, market_name := market]
  setnames(p, c("n_days_in_window", "spill_count"), c("day", "prior"))
  p
}

# Site-period counts are computed only once for a given [opening, closing)
# interval, regardless of how many properties or markets share it. The shared
# 12/24 engine clips events again at each bound, including across New Year.
interval_counts <- function(q, events, flags) {
  stopifnot(all(q$hi > q$lo), all(q$lo >= 0L))
  q[, `:=`(start_year = years_at(lo), cutoff_year = years_at(hi - 1L))]
  q <- fixed_window_pair_flags(q, flags)
  q[, unknown := annual_returns_absent | annual_returns_na | reported_positive_without_matched_events]
  stopifnot(!anyNA(q$unknown))
  q[, count := NA_real_]
  q[, transaction_id := .I]
  keep <- q[unknown == FALSE, transaction_id]
  # Small bounded joins keep memory independent of transaction sample size.
  sizes <- events[, .N, by = site_id]
  sizes <- sizes$N[match(q$site_id[keep], sizes$site_id)]
  sizes[is.na(sizes)] <- 0L
  chunks <- split(keep, cumsum(1 + sizes) %/% 1800000)
  for (j in seq_along(chunks)) {
    block <- q[chunks[[j]], .(transaction_id, site_id, window_start = utc(lo),
                                transaction_endpoint = utc(hi))]
    v <- fixed_window_pair_measures(block, events)
    set(q, i = v$transaction_id, j = "count", value = v$spill_count)
    if (j %% 15L == 0L) message(Sys.time(), "   chunk ", j, " / ", length(chunks))
  }
  stopifnot(identical(is.na(q$count), q$unknown))
  q$count
}

# A leave-year-out interval can have two disconnected pieces. Count them
# independently, then divide the combined count by their combined days.
build_counts <- function() {
  p <- rbindlist(lapply(markets, pairs_for))
  p[, `:=`(yr = years_at(day), finish = fifelse(market_name == "Sales", jan(2025), jan(2024)))]
  stopifnot(all(p$day < p$finish))
  crosswalk <- read_parquet(input("spills", "matched_events", "site_group_crosswalk.parquet"),
                            col_select = c("site_id", "year", "annual_status", "matched_event_count"))
  flags <- fixed_window_site_year_flags(crosswalk, 2021:2024)
  events <- read_parquet(input("spills", "matched_events", "spill_events_matched.parquet"),
                          col_select = c("site_id", "start_time", "end_time", "year")) |>
    as.data.frame() |> as.data.table()
  events <- events[year >= 2021L & site_id %in% p$site_id, .(site_id, start_time, end_time)]
  setkey(events, site_id)
  message(Sys.time(), "  Pairs ", nrow(p), ", events ", nrow(events))
  # Each element of opening/closing is indexed by pair. Empty intervals
  # contribute zero, except previous year in 2021 which is unavailable.
  measure <- function(label, lo, hi, reuse_prior = FALSE) {
    valid <- hi > lo
    result <- numeric(nrow(p))
    if (reuse_prior) {
      inherited <- lo == 0L & hi == p$day
      result[inherited] <- p$prior[inherited]
      valid <- valid & !inherited
    }
    qs <- data.table(site_id = p$site_id[valid], lo = lo[valid], hi = hi[valid])
    unique_q <- unique(qs)
    setkey(unique_q, site_id, lo, hi)
    message(Sys.time(), "  ", label, " / unique intervals ", nrow(unique_q))
    unique_q[, total := interval_counts(copy(unique_q), events, flags)]
    result[valid] <- unique_q[qs, on = .(site_id, lo, hi), total]
    result
  }
  zeros <- integer(nrow(p))
  p[, prev := measure("previous", jan(yr - 1L) * (yr > 2021L), jan(yr))]
  p[yr == 2021L, prev := NA_real_]
  p[, study := measure("study", zeros, finish)]
  p[, leave := measure("leave-before", zeros, jan(yr)) +
              measure("leave-after", jan(yr + 1L), finish)]
  for (key in c("m12", "m03", "m06", "m24")) {
    start <- pmax.int(0L, p$day - caps[[key]])
    p[, (key) := measure(key, start, day, reuse_prior = key != "m12")]
    if (key == "m12") {
      stopifnot(isTRUE(all.equal(p[day <= 365L, prior], p[day <= 365L, m12])))
    }
  }
  # Sum without na.rm: unknown exposure at one site makes the radius unknown.
  cols <- c("prior", "prev", "study", "leave", names(caps))
  z <- p[, c(list(sites = .N), lapply(.SD, sum)), by = .(market_name, id, day, yr, finish),
         .SDcols = cols]
  z[, prior := 7 * (prior / day)]
  z[, prev := 7 * (prev / (jan(yr) - jan(yr - 1L)))]
  z[, study := 7 * (study / finish)]
  z[, leave := 7 * (leave / (finish - jan(yr + 1L) + jan(yr)))]
  for (key in names(caps)) z[, (key) := 7 * (get(key) / pmin.int(day, caps[[key]]))]
  for (market in markets) {
    d <- z[market_name == market]
    stopifnot(!anyDuplicated(d$id))
    suffix <- if (market == "Sales") "sale" else "rental"
    family <- c(prior = paste0("prior_to_", suffix),
                m12 = paste0("prior_12_months_to_", suffix), study = "study_period")
    for (key in names(family)) {
      ref <- read_250(market, family[[key]], c("spill_count_weekly_avg", "n_spill_sites"))
      idx <- match(d$id, ref$id)
      stopifnot(!anyDuplicated(ref$id), !anyNA(idx),
                all(d$sites == ref$n_spill_sites[idx]),
                isTRUE(all.equal(d[[key]], ref$spill_count_weekly_avg[idx], tolerance = 1e-12)))
      message("Validated ", key, " across ", nrow(d), " ", market, " transactions")
    }
    saveRDS(d, cache(market))
  }
}

test_windows <- function() {
  # The first spill crosses a year boundary. Leaving out 2022 removes
  # unknown evidence for site 1. Site 2 has verified zeroes and no events.
  flags <- fixed_window_site_year_flags(data.frame(
    site_id = rep(1:2, each = 3L), year = rep(2021:2023, 2L),
    annual_status = c("reported_positive", "reported_na", "reported_positive",
                      rep("reported_zero", 3L)),
    matched_event_count = c(1L, 0L, 1L, 0L, 0L, 0L)
  ), 2021:2023)
  events <- data.table(site_id = 1L, start_time = utc(c(364, 730)), end_time = utc(c(366, 731)))
  q <- data.table(site_id = c(1L, 1L, 1L, 1L, 2L, 3L),
                  lo = c(0L, 365L, 730L, 0L, 0L, 0L),
                  hi = c(365L, 730L, 1095L, 1095L, 1095L, 1095L))
  stopifnot(identical(interval_counts(q, events, flags), c(2, NA, 2, NA, 0, NA)),
            jan(2025) - jan(2024) == 366L)
  message("Window boundary and missingness fixtures passed")
}

fit_windows <- function(market) {
  d <- get_data(market, 250L, complete = FALSE)
  raw <- readRDS(cache(market))
  z <- as.data.frame(raw)[match(d$id, raw$id), ]
  stopifnot(!anyDuplicated(d$id), !anyDuplicated(raw$id), identical(d$id, z$id),
            all(d$date == origin + z$day), all(d$year == z$yr),
            all(is.na(d$x) == is.na(d$hours)), all(z$sites == d$n_spill_sites),
            isTRUE(all.equal(z$prior, d$x, tolerance = 1e-12)))
  # In these study years, January 1 always follows a 365-day year.
  at_new_year <- z$day == jan(z$yr)
  at_last <- at_new_year & jan(z$yr + 1L) == z$finish
  stopifnot(all(is.na(z$prev[z$yr == 2021L])),
            identical(z$prev[at_new_year], z$m12[at_new_year]),
            identical(z$leave[at_last], z$prior[at_last]))
  # Empty and partial intervals never pass as complete. Retain the
  # production-capped estimates separately from the full-window rows.
  n_days <- list(prior = z$day, prev = jan(z$yr) - jan(z$yr - 1L),
                 study = z$finish, leave = z$finish - jan(z$yr + 1L) + jan(z$yr))
  for (key in names(caps)) {
    n_days[[key]] <- pmin.int(z$day, caps[[key]])
    short <- z$day < caps[[key]]
    stopifnot(identical(z[[key]][short], z$prior[short]))
  }
  past <- is.finite(z$prior)
  all_ids <- rep(TRUE, nrow(d))
  saved <- list()
  # Reuse a model only when both the exact input rows and the exposure
  # specification are identical. All models use identical control columns.
  run <- function(key, variant, ids = all_ids) {
    idx <- which(ids & is.finite(z[[key]]))
    dup <- which(vapply(saved, function(a) identical(a$key, key) && identical(a$idx, idx), logical(1)))
    if (length(dup)) {
      result <- saved[[dup[1L]]]$rows
      result$variant <- variant
      return(result)
    }
    dd <- d[idx, , drop = FALSE]
    dd$x <- z[[key]][idx]
    year_set <- sort(unique(dd$year))
    message(Sys.time(), " ", market, " ", variant, " / ", nrow(dd))
    result <- fit_grid(dd, market, variant)
    result$years <- length(year_set)
    result$first_year <- min(year_set)
    result$last_year <- max(year_set)
    result$single_year <- length(year_set) == 1L
    result$n_input <- length(idx)
    result$n_short <- if (key %in% names(caps)) sum(z$day[idx] < caps[[key]]) else 0L
    result$n_full <- result$n_input - result$n_short
    result$mean_days <- mean(n_days[[key]][idx])
    stopifnot(all(is.finite(result$sd_x)), all(result$sd_x > 0), identical(result$spec, 1:7))
    saved[[length(saved) + 1L]] <<- list(key = key, idx = idx, rows = result)
    result
  }
  paired <- function(key, variant, eligible) {
    ids <- eligible & is.finite(z[[key]]) & past
    base <- run("prior", paste0("base_", variant), ids)
    target <- run(key, paste0("pair_", variant), ids)
    stopifnot(identical(base$n, target$n), all(base$n_input == sum(ids)),
              all(target$n_input == sum(ids)))
    bind_rows(base, target)
  }
  available <- list(run("prior", "prior"), run("prior", "prior_2022", d$year >= 2022L),
                    run("prior", "prior_2023", d$year >= 2023L))
  for (key in c(names(caps), "prev", "study", "leave")) {
    available[[key]] <- bind_rows(run(key, key), paired(key, key, all_ids))
    if (key %in% names(caps)) {
      full <- paste0(key, "_full")
      eligible <- z$day >= caps[[key]]
      available[[full]] <- bind_rows(run(key, full, eligible), paired(key, full, eligible),
                                     run(key, paste0(key, "_truncated"), !eligible))
    }
  }
  shared <- function(label, keys, eligible) {
    ids <- eligible & complete.cases(z[, keys])
    result <- bind_rows(lapply(keys, function(key) run(key, paste0(label, "_", key), ids)))
    stopifnot(all(result$n_input == sum(ids)), all(result$n_short == 0L),
              all(vapply(split(result$n, result$spec), function(n) length(unique(n)) == 1L,
                         logical(1))))
    result
  }
  common22 <- shared("common22", c("prior", "m03", "m06", "m12", "prev"), d$year >= 2022L)
  common23 <- shared("common23", c("prior", names(caps), "prev"), d$year >= 2023L)
  # Separate diagnostic using future observations, with a stricter
  # intersection than the individual pairwise comparisons above.
  future <- shared("future", c("prior", "study", "leave"), all_ids)
  result <- bind_rows(available, common22, common23, future)
  stopifnot(!anyDuplicated(result[c("variant", "spec")]))
  result
}

mode_arg <- commandArgs(trailingOnly = TRUE)
stopifnot(!length(mode_arg) || mode_arg[1] %in% c("test", "build", "fit"))
test_windows()
if (!length(mode_arg) || mode_arg[1] == "build") build_counts()
if (!length(mode_arg) || mode_arg[1] == "fit") {
  source(file.path(report, "common.R"))
  rows <- bind_rows(lapply(markets, fit_windows))
  save_rows(rows, "windows")
}
