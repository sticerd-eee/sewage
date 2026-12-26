# ==============================================================================
# Hedonic Fixed-Effects Specification Grid
# ==============================================================================
#
# Purpose: Estimate hedonic regressions of log price on weekly spill exposure
#          across location FE x time controls x property characteristics, with
#          four SE types and identifying-variation diagnostics.
#
# Author: Jacopo Olivieri
# Date: 2026-11-16
#
# Inputs:
#   - data/processed/transactions/sales.parquet
#   - data/processed/transactions/rentals.parquet
#   - data/processed/analysis_datasets/cross_section/{sales,rentals}/prior_to_{sale,rental}
#     (or cache/prior_12m_to_{sale,rental}.parquet for window = "12m")
#   - data/processed/analysis_datasets/repeat_transactions/{sales,rentals}_repeat_mapping.parquet
#
# Outputs:
#   - docs/reports/2026-11-16-001-hedonic-fe-specifications/results/
#     fe_grid{,_500m,_1000m,_12m_<rad>m}.json
#
# Usage: Rscript docs/reports/2026-11-16-001-hedonic-fe-specifications/hedonic_fe_grid.R [250|500|1000|all] [prior|12m]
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
  "forcats",
  "here",
  "jsonlite",
  "rio"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(arrow)
  library(dplyr)
  library(fixest)
  library(here)
})

source(here("scripts", "R", "utils", "district_utils.R"), local = TRUE)
source(here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here("docs", "reports", "_fe_grid_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

REPORT <- here("docs", "reports", "2026-11-16-001-hedonic-fe-specifications")
EXPOSURE_VAR <- "spill_count_weekly_avg"
RADII <- c(250L, 500L, 1000L)
CONTROLS <- c(
  Sales = "property_type + old_new + duration",
  Rentals = "property_type + bedrooms + bathrooms"
)


# ==============================================================================
# 2. Data Loading & Sample Preparation
# ==============================================================================

load_transactions <- function() {
  list(
    sales = rio::import(here("data", "processed", "transactions", "sales.parquet"), trust = TRUE) |>
      select(house_id, price, qtr_id, month_id, lsoa, msoa,
             property_type, old_new, duration, latitude, longitude) |>
      mutate(across(c(property_type, old_new, duration), forcats::as_factor)),
    rentals = rio::import(here("data", "processed", "transactions", "rentals.parquet"), trust = TRUE) |>
      select(rental_id, listing_price, qtr_id, month_id, lsoa, msoa,
             property_type, bedrooms, bathrooms, latitude, longitude) |>
      mutate(property_type = forcats::as_factor(property_type))
  )
}

load_prior <- function(path, id_col, rad) {
  open_dataset(path) |>
    filter(radius == rad, n_spill_sites > 0) |>
    select(all_of(c(id_col, "spill_count_weekly_avg", "spill_hrs_weekly_avg"))) |>
    collect() |>
    as.data.frame()
}

prep_sample <- function(d) {
  d |>
    add_district_year() |>
    mutate(
      trend = (qtr_id - 1L) / 4,
      yq = qtr_id,
      ym = month_id,
      cq = quarter,
      cm = (month_id - 1L) %% 12L + 1L
    )
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

run_panel <- function(d, ctrl, label, rad, specs) {
  rows <- vector("list", nrow(specs))
  for (i in seq_len(nrow(specs))) {
    s <- specs[i]
    if (s$time == "None") {
      message(rad, "m ", label, ", controls=", s$controls, ", location=", s$location)
    }
    fs <- fe_grid_fe_str(s$location, s$time, FE_GRID_LOC_TERMS_LAD, FE_GRID_TIME_TERMS_HEDONIC)
    rhs <- c(EXPOSURE_VAR, if (s$controls) ctrl, if (startsWith(s$time, "Linear trend")) "trend")
    fml <- as.formula(paste(
      "log_price ~", paste(rhs, collapse = " + "),
      if (nzchar(fs)) paste("|", fs)
    ))
    m <- feols(fml, d, vcov = spatial_vcov(), demeaned = TRUE, mem.clean = TRUE, notes = FALSE)
    fe_grid_check_converged(m)
    stopifnot(EXPOSURE_VAR %in% names(coef(m)), is.null(m$collin.var))
    coef_val <- unname(coef(m)[EXPOSURE_VAR])
    rows[[i]] <- cbind(
      data.frame(
        panel = label,
        controls = s$controls,
        location = s$location,
        time = s$time,
        n = nobs(m),
        coef = coef_val
      ),
      fe_grid_ses(m, EXPOSURE_VAR, coef_val),
      fe_grid_variation(m, d, EXPOSURE_VAR, d[[EXPOSURE_VAR]] > 0)
    )
  }
  do.call(rbind, rows)
}

run_radius <- function(rad, window, tx, specs) {
  # Prior 250 m retains its legacy unsuffixed filename (fe_grid.json).
  filename <- if (window == "12m") {
    paste0("fe_grid_12m_", rad, "m.json")
  } else if (rad == 250L) {
    "fe_grid.json"
  } else {
    paste0("fe_grid_", rad, "m.json")
  }
  out_path <- file.path(REPORT, "results", filename)

  if (window == "12m") {
    ps <- load_prior(file.path(REPORT, "cache", "prior_12m_to_sale.parquet"), "house_id", rad)
    pr <- load_prior(file.path(REPORT, "cache", "prior_12m_to_rental.parquet"), "rental_id", rad)
  } else {
    ps <- load_prior(here("data", "processed", "analysis_datasets", "cross_section", "sales", "prior_to_sale"), "house_id", rad)
    pr <- load_prior(here("data", "processed", "analysis_datasets", "cross_section", "rentals", "prior_to_rental"), "rental_id", rad)
  }

  # Require both spill count and hours non-missing to keep a common complete-case
  # sample across the count and duration hedonic tables.
  ds <- ps |>
    inner_join(tx$sales, by = "house_id") |>
    filter(
      !is.na(spill_count_weekly_avg), !is.na(spill_hrs_weekly_avg), !is.na(lsoa),
      !is.na(property_type), !is.na(old_new), !is.na(duration), !is.na(qtr_id)
    ) |>
    mutate(log_price = log(price)) |>
    prep_sample()
  dr <- pr |>
    inner_join(tx$rentals, by = "rental_id") |>
    filter(
      !is.na(spill_count_weekly_avg), !is.na(spill_hrs_weekly_avg), !is.na(lsoa),
      !is.na(property_type), !is.na(bedrooms), !is.na(bathrooms), !is.na(qtr_id)
    ) |>
    mutate(log_price = log(listing_price)) |>
    prep_sample()

  ds$property <- fe_grid_property_ids(ds$house_id, "house_id", "sales")
  dr$property <- fe_grid_property_ids(dr$rental_id, "rental_id", "rentals")

  res <- rbind(
    run_panel(ds, CONTROLS[["Sales"]], "Sales", rad, specs),
    run_panel(dr, CONTROLS[["Rentals"]], "Rentals", rad, specs)
  )
  rownames(res) <- NULL
  jsonlite::write_json(res, out_path, digits = NA, na = "null")
  message("Wrote ", nrow(res), " specifications to ", out_path)
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function() {
  args <- commandArgs(trailingOnly = TRUE)
  rad_arg <- match.arg(c(args, "250")[1], c("250", "500", "1000", "all"))
  window <- match.arg(c(args[-1], "prior")[1], c("prior", "12m"))
  radii <- if (rad_arg == "all") RADII else as.integer(rad_arg)

  specs <- fe_grid_specs(FE_GRID_LOC_TERMS_LAD, FE_GRID_TIME_TERMS_HEDONIC)
  tx <- load_transactions()
  for (rad in radii) {
    run_radius(rad, window, tx, specs)
  }
}

if (sys.nframe() == 0L) main()
