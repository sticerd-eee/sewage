# Twelve-month spill exposure before each transaction from 2022 onward, so the
# window always spans the full 365 days, at 250, 500 and 1000 m, by radius
# (hedonics) and by overflow (upstream/downstream).

suppressPackageStartupMessages({
  library(arrow); library(data.table); library(dplyr); library(here)
})
for (f in c("spill_aggregation_utils.R", "site_group_utils.R", "prior_exposure_utils.R",
            "fixed_window_exposure_utils.R")) {
  source(here("scripts", "R", "utils", f))
}

OUT <- here("docs", "reports", "2026-11-16-001-hedonic-fe-specifications", "cache")
RADII <- c(250L, 500L, 1000L)
DATA_START <- as.POSIXct("2021-01-01", tz = "UTC")
WINDOW_DAYS <- 365L
CHUNK <- 2000L
SITE_PAIRS <- c(sale = "sales/prior_to_sale_house_site",
                rental = "rentals/prior_to_rental_rental_site")

events <- open_dataset(here("data", "processed", "matched_events_annual_data",
                            "matched_events_annual_data.parquet")) |>
  select(site_id, start_time, end_time, year) |>
  filter(year >= 2021L) |>
  collect() |>
  as.data.frame() |>
  as.data.table()
events[, year := NULL]
setkey(events, site_id)
crosswalk <- read_parquet(
  here("data", "processed", "matched_events_annual_data", "site_group_crosswalk.parquet"),
  col_select = c("site_id", "year", "annual_status", "matched_event_count")
)

build_market <- function(market) {
  contract <- prior_exposure_variant(market, "radius")
  raw <- open_dataset(here("data", "processed", contract$input)) |>
    select(all_of(c(contract$id, contract$value, contract$endpoint))) |>
    collect() |>
    as.data.frame()
  since_start <- prior_exposure_normalize_transactions(raw, contract, DATA_START, contract$input)
  # Keep transactions whose window from January 2021 already spans 365 days.
  ledger <- fixed_window_transactions(since_start[n_days_in_window >= WINDOW_DAYS],
                                      DATA_START, WINDOW_DAYS)

  # Every overflow within 1000 m, from the published site-grain partition.
  pairs <- open_dataset(here("data", "processed", "cross_section", SITE_PAIRS[[market]])) |>
    filter(radius == 1000L) |>
    select(all_of(c(contract$id, "site_id", "distance_m"))) |>
    collect() |>
    as.data.frame() |>
    as.data.table()
  setnames(pairs, contract$id, "transaction_id")
  pairs <- pairs[transaction_id %in% ledger$transaction_id]
  setkey(pairs, transaction_id)
  ledger <- ledger[transaction_id %in% pairs$transaction_id]
  setkey(ledger, transaction_id)
  flags <- fixed_window_site_year_flags(crosswalk, seq.int(2021L, max(ledger$cutoff_year)))
  schema <- fixed_window_public_schema(market)

  ids <- ledger$transaction_id
  site_rows <- radius_rows <- vector("list", ceiling(length(ids) / CHUNK))
  for (k in seq_along(site_rows)) {
    chunk <- data.table(transaction_id = ids[((k - 1L) * CHUNK + 1L):min(k * CHUNK, length(ids))])
    led <- ledger[chunk, on = "transaction_id", nomatch = 0L]
    p <- led[, .(transaction_id, transaction_endpoint, window_start, start_year, cutoff_year)][
      pairs[chunk, on = "transaction_id", nomatch = 0L], on = "transaction_id"]
    p <- fixed_window_pair_flags(p, flags)
    p <- fixed_window_pair_measures(p, events)[p, on = .(transaction_id, site_id)]
    p[, unknown := annual_returns_absent | annual_returns_na | reported_positive_without_matched_events]

    # Overflow grain: unknown evidence over the window masks the site's measures.
    s <- p[, .(transaction_id, site_id, distance_m, site_missing = annual_returns_absent,
               spill_hrs = fifelse(unknown, NA_real_, spill_hrs),
               spill_count = fifelse(unknown, NA_real_, spill_count))]
    s <- led[, .(transaction_id, n_days_in_window)][s, on = "transaction_id"]
    prior_exposure_attach_rates(s)
    s <- s[rep(seq_len(.N), each = length(RADII))][, radius := rep(RADII, length.out = .N)][distance_m <= radius]
    site_rows[[k]] <- s

    # Radius grain: the published fixed-window reduction and mask.
    m <- prior_exposure_reduce_radius(
      p[, .(transaction_id, site_id, distance_m, site_missing = annual_returns_absent,
            site_unknown_evidence = unknown, spill_hrs, spill_count)],
      led$transaction_id, RADII)
    m[has_unknown_evidence == TRUE, `:=`(spill_hrs = NA_real_, spill_count = NA_real_)]
    r <- led[, .(transaction_id, transaction_value, n_days_in_window)][m, on = "transaction_id"]
    prior_exposure_attach_rates(r)
    setnames(r, c("transaction_id", "transaction_value"), c(contract$id, contract$value))
    radius_rows[[k]] <- prior_exposure_cast_to_schema(r[, schema$names, with = FALSE], schema)
    if (k %% 50L == 0L) message(market, ": chunk ", k, " of ", length(site_rows))
  }
  site <- rbindlist(site_rows)
  setnames(site, "transaction_id", contract$id)
  dir.create(OUT, showWarnings = FALSE)
  write_parquet(site, file.path(OUT, paste0("prior_12m_to_", market, "_site.parquet")))
  write_parquet(rbindlist(radius_rows), file.path(OUT, paste0("prior_12m_to_", market, ".parquet")))
  message(market, ": ", length(ids), " transactions, ", nrow(site), " overflow rows")
}

for (market in c("rental", "sale")) build_market(market)
