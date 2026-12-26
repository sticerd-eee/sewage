# ==============================================================================
# Prior 12-Month Fixed-Window Exposure Cache
# ==============================================================================
#
# Purpose: Build 12-month (365-day) prior spill exposure at both overflow
#          (<= 1000 m) and radius (250, 500, 1000 m) grains for transactions
#          from 2022 onward, following the project's fixed-window exposure rules.
#
# Author: Jacopo Olivieri
# Date: 2026-11-16
#
# Inputs:
#   - data/processed/spills/matched_events/spill_events_matched.parquet
#   - data/processed/spills/matched_events/site_group_crosswalk.parquet
#   - data/processed/transactions/sales.parquet
#   - data/processed/transactions/rentals.parquet
#   - data/processed/analysis_datasets/cross_section/{sales,rentals}/prior_to_{sale,rental}_site_group_pairs
#
# Outputs:
#   - docs/reports/2026-11-16-001-hedonic-fe-specifications/cache/
#     prior_12m_to_{sale,rental}{,_site}.parquet
#
# Usage: Rscript docs/reports/2026-11-16-001-hedonic-fe-specifications/prior_12m_exposure.R
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Run `rv sync` first.", call. = FALSE)
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "data.table",
  "dplyr",
  "here",
  "lubridate"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(arrow)
  library(data.table)
  library(dplyr)
  library(here)
})

for (f in c("spill_aggregation_utils.R", "site_group_utils.R",
            "prior_exposure_utils.R", "fixed_window_exposure_utils.R")) {
  source(here("scripts", "R", "utils", f), local = TRUE)
}


# ==============================================================================
# 1. Configuration
# ==============================================================================

OUT <- here("docs", "reports", "2026-11-16-001-hedonic-fe-specifications", "cache")
RADII <- c(250L, 500L, 1000L)
DATA_START <- as.POSIXct("2021-01-01", tz = "UTC")
WINDOW_DAYS <- 365L
CHUNK <- 20000L
SITE_PAIRS <- c(
  sale = "sales/prior_to_sale_site_group_pairs",
  rental = "rentals/prior_to_rental_site_group_pairs"
)


# ==============================================================================
# 2. Market Exposure Builder
# ==============================================================================

build_market <- function(market, events, crosswalk) {
  contract <- prior_exposure_variant(market, "radius")
  raw <- open_dataset(here("data", "processed", contract$input)) |>
    select(all_of(c(contract$id, contract$value, contract$endpoint))) |>
    collect() |>
    as.data.frame()
  since_start <- prior_exposure_normalize_transactions(raw, contract, DATA_START, contract$input)
  # Restrict to 2022+ transactions so every lookback covers a full 365-day EDM
  # window starting on or after 2021-01-01 (no truncated 2021 windows).
  ledger <- fixed_window_transactions(
    since_start[n_days_in_window >= WINDOW_DAYS], DATA_START, WINDOW_DAYS
  )

  # Every overflow within 1000 m, from the published site-grain partition.
  pairs <- open_dataset(here("data", "processed", "analysis_datasets", "cross_section", SITE_PAIRS[[market]])) |>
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
  n_chunks <- ceiling(length(ids) / CHUNK)
  site_rows <- vector("list", n_chunks)
  radius_rows <- vector("list", n_chunks)
  for (k in seq_len(n_chunks)) {
    chunk <- data.table(transaction_id = ids[((k - 1L) * CHUNK + 1L):min(k * CHUNK, length(ids))])
    led <- ledger[chunk, on = "transaction_id", nomatch = 0L]
    p <- led[, .(transaction_id, transaction_endpoint, window_start, start_year, cutoff_year)][
      pairs[chunk, on = "transaction_id", nomatch = 0L], on = "transaction_id"
    ]
    p <- fixed_window_pair_flags(p, flags)
    p <- fixed_window_pair_measures(p, events)[p, on = .(transaction_id, site_id)]
    # NA-Propagation Convention: any unmonitored or ambiguous overflow-year masks
    # both overflow-level and radius-level exposure aggregates to NA.
    p[, unknown := annual_returns_absent | annual_returns_na | reported_positive_without_matched_events]

    # Overflow grain: store each <= 1000 m pair once (consumers filter distance_m).
    s <- p[, .(
      transaction_id, site_id, distance_m,
      site_missing = annual_returns_absent,
      spill_hrs = fifelse(unknown, NA_real_, spill_hrs),
      spill_count = fifelse(unknown, NA_real_, spill_count)
    )]
    s <- led[, .(transaction_id, n_days_in_window)][s, on = "transaction_id"]
    prior_exposure_attach_rates(s)
    site_rows[[k]] <- s

    # Radius grain: the published fixed-window reduction and NA-propagation mask.
    m <- prior_exposure_reduce_radius(
      p[, .(
        transaction_id, site_id, distance_m,
        site_missing = annual_returns_absent,
        site_unknown_evidence = unknown,
        spill_hrs, spill_count
      )],
      led$transaction_id, RADII
    )
    m[has_unknown_evidence == TRUE, `:=`(spill_hrs = NA_real_, spill_count = NA_real_)]
    r <- led[, .(transaction_id, transaction_value, n_days_in_window)][m, on = "transaction_id"]
    prior_exposure_attach_rates(r)
    setnames(r, c("transaction_id", "transaction_value"), c(contract$id, contract$value))
    radius_rows[[k]] <- prior_exposure_cast_to_schema(r[, schema$names, with = FALSE], schema)
    if (k %% 10L == 0L || k == n_chunks) message(market, ": chunk ", k, " of ", n_chunks)
  }

  site <- rbindlist(site_rows)
  setnames(site, "transaction_id", contract$id)
  dir.create(OUT, showWarnings = FALSE)
  write_parquet(site, file.path(OUT, paste0("prior_12m_to_", market, "_site.parquet")))
  write_parquet(rbindlist(radius_rows), file.path(OUT, paste0("prior_12m_to_", market, ".parquet")))
  message(market, ": ", length(ids), " transactions, ", nrow(site), " overflow rows")
}


# ==============================================================================
# 3. Execution
# ==============================================================================

main <- function() {
  events <- open_dataset(here("data", "processed", "spills",
                              "matched_events", "spill_events_matched.parquet")) |>
    select(site_id, start_time, end_time, year) |>
    filter(year >= 2021L) |>
    collect() |>
    as.data.frame() |>
    as.data.table()
  events[, year := NULL]
  setkey(events, site_id)
  crosswalk <- read_parquet(
    here("data", "processed", "spills", "matched_events", "site_group_crosswalk.parquet"),
    col_select = c("site_id", "year", "annual_status", "matched_event_count")
  )
  for (market in c("rental", "sale")) {
    build_market(market, events, crosswalk)
  }
}

if (sys.nframe() == 0L) main()
