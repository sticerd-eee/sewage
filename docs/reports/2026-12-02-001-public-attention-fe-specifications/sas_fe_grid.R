# ==============================================================================
# Surfers Against Sewage (SAS) Local Attention FE Specification Grid
# ==============================================================================
#
# Purpose: Estimate Near x log(SAS notifications) on the across-property FE
#          grid of the public-attention report.
#
# Author: Jacopo Olivieri
# Date: 2026-12-02
#
# Inputs:
#   - data/processed/sas/{site_group_ssrs_link,site_group_bathing_water_status,
#     ssrs_location_coverage_yearly,sas_notifications,sas_spills}.parquet
#   - data/processed/transactions/{sales,rentals}.parquet
#   - data/processed/proximity/{sales,rentals}_site_group_pairs_within_10km.parquet
#   - data/processed/analysis_datasets/repeat_transactions/{sales,rentals}_repeat_mapping.parquet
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
source(here("scripts", "R", "09_analysis", "05_news", "sas_local_attention_utils.R"), local = TRUE)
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

load_sas_sample <- function(market, radius) {
  sales <- market == "sales"
  id_col <- if (sales) "house_id" else "rental_id"
  end_month <- if (sales) 48L else 36L
  tx_path <- if (sales) {
    here("data", "processed", "transactions", "sales.parquet")
  } else {
    here("data", "processed", "transactions", "rentals.parquet")
  }
  lookup_path <- if (sales) {
    here("data", "processed", "proximity", "sales_site_group_pairs_within_10km.parquet")
  } else {
    here("data", "processed", "proximity", "rentals_site_group_pairs_within_10km.parquet")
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

  sas <- load_sas_overflow_link(SAS_DIR)
  d <- attach_overflow_attention(base, lookup_path, id_col, AREA_RADIUS, sas)$data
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
  # Year effects alone do not span a trend that moves by quarter, so the Near
  # trend brings the common trend with it there.
  rhs <- c(
    "near_bin", "attention", "x",
    if (s$controls) CONTROLS[[market]],
    if (startsWith(s$time, "Linear trend") || (s$trend && s$time %in% YEAR_ONLY_TIME)) "trend",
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
