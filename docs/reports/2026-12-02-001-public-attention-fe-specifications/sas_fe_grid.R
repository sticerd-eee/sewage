# ==============================================================================
# Surfers Against Sewage (SAS) Local Attention FE Specification Grid
# ==============================================================================
#
# Purpose: Estimate Near x log(SAS notifications) on the across-property FE
#          grid of the public-attention report, loading only the requested
#          market and the four processed SAS overflow-link tables.
#
# Author: Jacopo Olivieri
# Date: 2026-12-02
#
# Inputs:
#   - data/processed/sas/{site_group_ssrs_link,site_group_bw_status,
#     ssrs_coverage,sas_notifications}.parquet
#   - data/processed/house_price.parquet (or zoopla/zoopla_rentals.parquet)
#   - data/processed/spill_house_lookup.parquet (or zoopla/spill_rental_lookup.parquet)
#   - data/processed/repeated_transactions/repeated_{sales,rentals}.parquet
#
# Outputs:
#   - docs/reports/2026-12-02-001-public-attention-fe-specifications/results/
#     sas_{sales,rentals}{,_250m,_1000m}.json
#
# Usage: Rscript docs/reports/2026-12-02-001-public-attention-fe-specifications/sas_fe_grid.R <sales|rentals> <250|500|1000>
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
  "fixest",
  "here",
  "jsonlite",
  "tidyr"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(data.table)
  library(dplyr)
  library(fixest)
  library(here)
})

source(here("scripts", "R", "utils", "district_utils.R"), local = TRUE)
source(here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here("scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"), local = TRUE)
source(here("docs", "reports", "_fe_grid_utils.R"), local = TRUE)
setDTthreads(1)


# ==============================================================================
# 1. Configuration
# ==============================================================================

REPORT <- here("docs", "reports", "2026-12-02-001-public-attention-fe-specifications")
SAS_DIR <- here("data", "processed", "sas")
AREA_RADIUS <- 2000L
PEAK_QTR_ID <- 7L # 2022 Q3 Google Trends peak
CONTROLS <- c(
  sales = "property_type + old_new + duration",
  rentals = "property_type + bedrooms + bathrooms"
)


# ==============================================================================
# 2. SAS Overflow-Link & Sample Construction
# ==============================================================================

load_sas_overflow_link <- function(sas_dir, end_qtr_id) {
  req_files <- c(
    "site_group_ssrs_link.parquet",
    "site_group_bw_status.parquet",
    "ssrs_coverage.parquet",
    "sas_notifications.parquet"
  )
  missing <- req_files[!file.exists(file.path(sas_dir, req_files))]
  if (length(missing) > 0L) {
    stop("Missing processed SAS files in ", sas_dir, ": ", paste(missing, collapse = ", "),
         call. = FALSE)
  }

  link <- arrow::read_parquet(file.path(sas_dir, "site_group_ssrs_link.parquet"))
  status <- arrow::read_parquet(file.path(sas_dir, "site_group_bw_status.parquet"))
  coverage <- arrow::read_parquet(file.path(sas_dir, "ssrs_coverage.parquet")) |>
    mutate(covered = TRUE)
  locations <- sort(unique(link$location_key))

  counts <- arrow::read_parquet(
    file.path(sas_dir, "sas_notifications.parquet"),
    col_select = c("location_key", "month_id")
  ) |>
    filter(
      .data$location_key %in% locations,
      .data$month_id >= 1L,
      .data$month_id <= 3L * (end_qtr_id - 1L)
    ) |>
    mutate(notif_qtr = (.data$month_id - 1L) %/% 3L + 1L) |>
    count(.data$location_key, .data$notif_qtr, name = "notif_count")

  # Lag cumulative notifications by one quarter (`qtr_id = notif_qtr + 1L`) so
  # each transaction reflects only alerts issued through the preceding quarter.
  cum <- tidyr::expand_grid(location_key = locations, notif_qtr = seq_len(end_qtr_id - 1L)) |>
    left_join(counts, by = c("location_key", "notif_qtr")) |>
    mutate(notif_count = coalesce(.data$notif_count, 0L)) |>
    arrange(.data$location_key, .data$notif_qtr) |>
    mutate(cum_notif = cumsum(.data$notif_count), .by = "location_key") |>
    mutate(
      qtr_id = .data$notif_qtr + 1L,
      year = 2021L + (.data$qtr_id - 1L) %/% 4L
    ) |>
    left_join(coverage, by = c("location_key", "year")) |>
    mutate(covered = coalesce(.data$covered, FALSE)) |>
    select("location_key", "qtr_id", "cum_notif", "covered")

  stopifnot(
    !anyDuplicated(status$site_id),
    all(link$site_id %in% status$site_id[status$bw_status == "linked"])
  )
  list(link = link, status = status, cum = cum)
}

attach_overflow_attention <- function(base, lookup_path, id_col, area_radius, sas) {
  ids <- unique(base$id)
  pairs <- arrow::open_dataset(lookup_path) |>
    select(all_of(c(id_col, "site_id", "distance_m"))) |>
    filter(.data$distance_m <= area_radius) |>
    collect() |>
    rename(id = all_of(id_col)) |>
    filter(.data$id %in% ids) |>
    left_join(sas$status, by = "site_id") |>
    mutate(bw_status = coalesce(.data$bw_status, "unknown"))

  per_id <- pairs |>
    summarise(
      n_linked = sum(.data$bw_status == "linked"),
      n_unknown = sum(.data$bw_status == "unknown"),
      .by = "id"
    )
  # NA-Propagation Convention: require at least one SSRS-linked overflow within
  # 2,000 m and drop properties with any overflow of unknown bathing-water status.
  complete <- per_id$id[per_id$n_linked > 0L & per_id$n_unknown == 0L]

  ssrs_sets <- pairs |>
    filter(.data$bw_status == "linked", .data$id %in% complete) |>
    select("id", "site_id") |>
    inner_join(sas$link, by = "site_id", relationship = "many-to-many") |>
    distinct(.data$id, .data$location_key)

  scored <- base |>
    filter(.data$id %in% complete) |>
    select("id", "qtr_id") |>
    inner_join(ssrs_sets, by = "id", relationship = "one-to-many") |>
    left_join(sas$cum, by = c("location_key", "qtr_id")) |>
    summarise(
      cum_notif = sum(.data$cum_notif),
      all_covered = all(.data$covered),
      .by = c("id", "qtr_id")
    )
  stopifnot(!anyNA(scored$cum_notif))

  # Require full SSRS platform coverage in the transaction year and strictly
  # positive lagged notifications so log(cum_notif) is defined.
  out <- base |>
    inner_join(filter(scored, .data$all_covered, .data$cum_notif > 0), by = c("id", "qtr_id")) |>
    mutate(attention = log(.data$cum_notif))
  stopifnot(!anyDuplicated(out$id))
  out
}

load_sas_sample <- function(market, radius) {
  sales <- market == "sales"
  id_col <- if (sales) "house_id" else "rental_id"
  end_month <- if (sales) 48L else 36L
  tx_path <- if (sales) {
    here("data", "processed", "house_price.parquet")
  } else {
    here("data", "processed", "zoopla", "zoopla_rentals.parquet")
  }
  lookup_path <- if (sales) {
    here("data", "processed", "spill_house_lookup.parquet")
  } else {
    here("data", "processed", "zoopla", "spill_rental_lookup.parquet")
  }

  tx <- (if (sales) load_sales_transactions(tx_path) else load_rental_transactions(tx_path)) |>
    filter(!is.na(.data$month_id), .data$month_id >= 1L, .data$month_id <= end_month)
  lookup <- load_nearest_distance_lookup(lookup_path, id_col, 2000L)
  # allow_adjacent permits the zero-donut 0-1,000 m vs. 1,000-2,000 m comparison band.
  comparison <- validate_comparison_config(
    list(near_min = 0L, near_max = radius, far_min = 1000L, far_max = 2000L),
    allow_adjacent = TRUE
  )

  base <- build_extensive_margin_sample(tx, lookup, id_col, comparison)
  base <- if (sales) {
    base |>
      mutate(log_price = log(.data$price)) |>
      filter(
        !is.na(.data$lsoa), !is.na(.data$month_id),
        !is.na(.data$latitude), !is.na(.data$longitude),
        !is.na(.data$property_type), !is.na(.data$old_new), !is.na(.data$duration),
        is.finite(.data$log_price)
      ) |>
      rename(id = "house_id")
  } else {
    base |>
      mutate(log_price = log(.data$listing_price)) |>
      filter(
        !is.na(.data$lsoa), !is.na(.data$month_id),
        !is.na(.data$latitude), !is.na(.data$longitude),
        !is.na(.data$property_type), !is.na(.data$bedrooms), !is.na(.data$bathrooms),
        is.finite(.data$log_price)
      ) |>
      rename(id = "rental_id")
  }
  # Drop 2021 Q1 (qtr_id == 1): lagged SAS notifications begin in 2021 Q2.
  base <- filter(base, .data$qtr_id >= 2L)

  sas <- load_sas_overflow_link(SAS_DIR, end_qtr_id = (end_month - 1L) %/% 3L + 1L)
  d <- attach_overflow_attention(base, lookup_path, id_col, AREA_RADIUS, sas)
  d <- if (sales) standardise_sales_estimation_data(d) else standardise_rental_estimation_data(d)
  d <- add_district_year(d)
  rm(tx, lookup, base, sas); gc()

  setDT(d)
  d[, `:=`(
    cq = quarter,
    cm = (month_id - 1L) %% 12L + 1L,
    ym = month_id,
    yq = qtr_id,
    trend = (qtr_id - PEAK_QTR_ID) / 4
  )]
  d[, `:=`(near_trend = near_bin * trend, x = near_bin * attention)]
  d[, property := fe_grid_property_ids(d$id, id_col, market)]
  cat(sprintf("%s %dm: %s rows, %s properties\n",
              market, radius, format(nrow(d), big.mark = ","), format(max(d$property), big.mark = ",")))
  d
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

estimate_spec <- function(d, s, market, radius) {
  fs <- fe_grid_fe_str(s$location, s$time, FE_GRID_LOC_TERMS, FE_GRID_TIME_TERMS_ATTENTION)
  # Local attention varies across properties, so time FEs never absorb it.
  rhs <- c(
    "near_bin", "attention", "x",
    if (s$controls) CONTROLS[[market]],
    if (startsWith(s$time, "Linear trend")) "trend",
    if (s$trend) "near_trend"
  )
  fml <- as.formula(paste(
    "log_price ~", paste(rhs, collapse = " + "),
    if (nzchar(fs)) paste("|", fs)
  ))
  m <- feols(fml, d, vcov = spatial_vcov(), demeaned = TRUE, mem.clean = TRUE, notes = FALSE)
  fe_grid_check_converged(m)
  stopifnot("x" %in% names(coef(m)), is.null(m$collin.var))
  coef_val <- unname(coef(m)["x"])
  cbind(
    data.frame(
      panel = if (market == "sales") "Sales" else "Rentals",
      radius = radius,
      s,
      fe = fs,
      n = nobs(m),
      coef = coef_val
    ),
    fe_grid_variation(m, d, "x", d$near_bin == 1L),
    fe_grid_ses(m, "x", coef_val)
  )
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function() {
  args <- commandArgs(trailingOnly = TRUE)
  market <- match.arg(args[1], c("sales", "rentals"))
  radius <- as.integer(match.arg(args[2], c("250", "500", "1000")))
  out_path <- file.path(
    REPORT, "results",
    paste0("sas_", market, if (radius != 500L) paste0("_", radius, "m"), ".json")
  )

  d <- load_sas_sample(market, radius)
  stopifnot(
    !anyNA(d$property), !anyNA(d$near_bin), !anyNA(d$x), !anyNA(d$ym),
    !anyNA(d$msoa), !anyNA(d$lsoa), !anyNA(d$lad), all(is.finite(d$attention))
  )

  specs <- fe_grid_specs(FE_GRID_LOC_TERMS, FE_GRID_TIME_TERMS_ATTENTION, trend = c(TRUE, FALSE))
  rows <- vector("list", nrow(specs))
  for (i in seq_len(nrow(specs))) {
    s <- specs[i]
    rows[[i]] <- estimate_spec(d, s, market, radius)
    cat(sprintf(
      "[%d/%d] sas %s %dm | Near trend %s controls %s | %s | %s: %.5f (%.5f) N=%d\n",
      i, nrow(specs), market, radius, s$trend, s$controls, s$location, s$time,
      rows[[i]]$coef, rows[[i]]$se_conley, rows[[i]]$n
    ))
  }
  dir.create(dirname(out_path), showWarnings = FALSE)
  jsonlite::write_json(rbindlist(rows), out_path, digits = NA, na = "null")
  message("Wrote ", nrow(specs), " specifications to ", out_path)
}

if (sys.nframe() == 0L) main()
