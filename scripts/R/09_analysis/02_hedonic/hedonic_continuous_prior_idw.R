# ==============================================================================
# Cross-Sectional Regression Analysis: Inverse-Distance-Weighted Spill Measures
# ==============================================================================
#
# Purpose: Check whether the hedonic spill estimates hold when nearer overflows
#          count for more.
#
# Author: Jacopo Olivieri
# Date: 2026-09-23
#
# Inputs:
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/cross_section/sales/prior_to_sale/
#   - data/processed/cross_section/rentals/prior_to_rental/
#   - data/processed/cross_section/sales/prior_to_sale_house_site/
#   - data/processed/cross_section/rentals/prior_to_rental_rental_site/
#
# Outputs (one per radius in RADII):
#   - output/tables/hedonic_count_continuous_prior_idw_<RAD>m.tex
#   - output/tables/hedonic_hrs_continuous_prior_idw_<RAD>m.tex
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop(
    "Package `here` is required to run this script. ",
    "Install project dependencies first with `rv sync`.",
    call. = FALSE
  )
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "dplyr",
  "fixest",
  "forcats",
  "here",
  "modelsummary",
  "purrr",
  "rio",
  "tibble"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages(library(dplyr))

source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "utils_exposure_sample.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================
# Radii (m) to run. Each radius writes its own suffixed tables.
RADII <- c(250L, 500L, 1000L)

# Distance (m) at which an overflow has an inverse-distance weight of one.
IDW_REFERENCE_M <- 100L

output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}


# ==============================================================================
# 2. Property Characteristics and Distance-Weighted Exposure
# ==============================================================================

# Sale prices, dates, property characteristics, and locations
sales <- rio::import(
  here::here("data", "processed", "house_price.parquet"),
  trust = TRUE,
  col_select = c(
    "house_id", "price", "property_type", "old_new", "duration", "month_id",
    "longitude", "latitude", "lsoa", "msoa", "easting", "northing"
  )
) |>
  mutate(
    property_type = forcats::as_factor(property_type),
    old_new = forcats::as_factor(old_new),
    duration = forcats::as_factor(duration)
  )

# Asking rents, dates, property characteristics, and locations
rentals <- rio::import(
  here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
  trust = TRUE,
  col_select = c(
    "rental_id", "property_type", "bedrooms", "bathrooms", "listing_price",
    "month_id", "longitude", "latitude", "lsoa", "msoa", "easting", "northing"
  )
) |>
  mutate(
    property_type = forcats::as_factor(property_type)
  )

# Inverse-Distance-Weighted Exposure -------------------------------------------
# See "Inverse-Distance-Weighted Spill Exposure" in CONCEPTS.md. The aggregation
# stays lazy in arrow so the large pair tables are never collected in full, and
# `sum()` keeps NA so that unknown evidence at any overflow carries through.
build_idw_exposure <- function(pair_path, id_col, RAD) {
  arrow::open_dataset(
    here::here("data", "processed", "cross_section", pair_path[1], pair_path[2])
  ) |>
    filter(radius == RAD) |>
    mutate(idw_weight = 1 / (distance_m / IDW_REFERENCE_M)) |>
    group_by(.data[[id_col]]) |>
    summarise(
      spill_count_weekly_avg_idw = sum(idw_weight * spill_count_weekly_avg),
      spill_hrs_weekly_avg_idw   = sum(idw_weight * spill_hrs_weekly_avg)
    ) |>
    collect() |>
    as.data.frame()
}

filter_idw_exposure <- function(rows, market, radius_m) {
  missing_count <- is.na(rows$spill_count_weekly_avg_idw)
  missing_hours <- is.na(rows$spill_hrs_weekly_avg_idw)
  if (any(missing_count != missing_hours)) {
    stop("Weighted spill counts and hours must be missing together.", call. = FALSE)
  }
  log_sample_step(
    market, radius_m, "prior", "weighted count and hours observed",
    nrow(rows), sum(!missing_count)
  )
  rows[!missing_count, , drop = FALSE]
}


# ==============================================================================
# 3. Per-Radius Analysis
# ==============================================================================
run_for_radius <- function(RAD) {

  cat("\n========================== Radius:", RAD, "m ==========================\n")

  # ============================================================================
  # Sales Sample
  # ============================================================================

  # Prepare Sales Data ---------------------------------------------------------
  cat("Preparing sales data...\n")

  # Properties with no overflow within the radius are left out. Exposure is NA
  # when any overflow within it has unknown evidence (see "NA-Propagation
  # Convention" in CONCEPTS.md).
  dat_sales_clean <- build_radius_sample(
    market = "sales",
    radius_m = RAD,
    window = "prior",
    exposure_path = here::here(
      "data", "processed", "cross_section", "sales", "prior_to_sale"
    ),
    transactions = sales,
    exposure_columns = c(
      count = "spill_count_weekly_avg", hours = "spill_hrs_weekly_avg"
    ),
    price_policy = "unchecked",
    spatial_policy = "any_overflow",
    calendar = "month",
    trend = "calendar_year",
    factor_policy = "controls"
  )

  # Attach Distance-Weighted Sales Exposure ------------------------------------
  cat("Building distance-weighted sales exposure...\n")

  idw_sales <- build_idw_exposure(
    c("sales", "prior_to_sale_house_site"), "house_id", RAD
  )

  n_before <- nrow(dat_sales_clean)
  dat_sales_clean <- dat_sales_clean |>
    inner_join(idw_sales, by = "house_id", relationship = "one-to-one")
  log_sample_step(
    "sales", RAD, "prior", "distance-weighted exposure joined",
    n_before, nrow(dat_sales_clean)
  )
  dat_sales_clean <- filter_idw_exposure(dat_sales_clean, "sales", RAD)

  cat("  Sales observations:", nrow(dat_sales_clean), "\n")

  # ============================================================================
  # Rental Sample
  # ============================================================================

  # Prepare Rental Data --------------------------------------------------------
  cat("Preparing rental data...\n")

  dat_rental_clean <- build_radius_sample(
    market = "rentals",
    radius_m = RAD,
    window = "prior",
    exposure_path = here::here(
      "data", "processed", "cross_section", "rentals", "prior_to_rental"
    ),
    transactions = rentals,
    exposure_columns = c(
      count = "spill_count_weekly_avg", hours = "spill_hrs_weekly_avg"
    ),
    price_policy = "unchecked",
    spatial_policy = "any_overflow",
    calendar = "month",
    trend = "calendar_year",
    factor_policy = "controls"
  )

  # Attach Distance-Weighted Rental Exposure -----------------------------------
  cat("Building distance-weighted rental exposure...\n")

  idw_rentals <- build_idw_exposure(
    c("rentals", "prior_to_rental_rental_site"), "rental_id", RAD
  )

  n_before <- nrow(dat_rental_clean)
  dat_rental_clean <- dat_rental_clean |>
    inner_join(idw_rentals, by = "rental_id", relationship = "one-to-one")
  log_sample_step(
    "rentals", RAD, "prior", "distance-weighted exposure joined",
    n_before, nrow(dat_rental_clean)
  )
  dat_rental_clean <- filter_idw_exposure(dat_rental_clean, "rentals", RAD)

  cat("  Rental observations:", nrow(dat_rental_clean), "\n")

  # ============================================================================
  # Estimate Models
  # ============================================================================

  cat("Estimating spill count models...\n")
  panels_count <- estimate_panels(
    "spill_count_weekly_avg_idw", dat_sales_clean, dat_rental_clean, lean = TRUE
  )

  cat("Estimating spill hours models...\n")
  panels_hrs <- estimate_panels(
    "spill_hrs_weekly_avg_idw", dat_sales_clean, dat_rental_clean, lean = TRUE
  )

  # ============================================================================
  # Export Tables: Distance-Weighted Spill Count Weekly Average
  # ============================================================================
  cat("Exporting spill count table...\n")

  coef_labels_count <- c(
    "(Intercept)" = "Constant",
    "spill_count_weekly_avg_idw" = "Spills per week (avg., dist.-weighted)"
  )

  custom_notes_count <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). Properties are excluded where any overflow within the radius has an incomplete spill record over the exposure window, since measured spill exposure would otherwise be understated. The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded across all overflows within ", RAD, "m from January 2021 to the transaction date. Exposure weights each overflow's average weekly spills by the inverse of its straight-line distance in units of 100 m and sums across overflows within the radius; the coefficient is the effect of one additional weekly spill at an overflow 100 m away, and $\\\\beta/d$ at distance $d$ in units of 100 m. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  file_count <- paste0("hedonic_count_continuous_prior_idw_", RAD, "m")
  write_regression_table(
    panels_count,
    coef_map = coef_labels_count,
    title = "Effect of Sewage Spills (Count, Distance-Weighted) on Property Values",
    label = paste0("tbl:", gsub("_", "-", file_count)),
    notes = custom_notes_count,
    path = file.path(output_dir, paste0(file_count, ".tex"))
  )

  # ============================================================================
  # Export Tables: Distance-Weighted Spill Hours Weekly Average
  # ============================================================================
  cat("Exporting spill hours table...\n")

  coef_labels_hrs <- c(
    "(Intercept)" = "Constant",
    "spill_hrs_weekly_avg_idw" = "Spill hours per week (avg., dist.-weighted)"
  )

  custom_notes_hrs <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). Properties are excluded where any overflow within the radius has an incomplete spill record over the exposure window, since measured spill exposure would otherwise be understated. The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average total number of spill hours per week recorded across all overflows within ", RAD, "m from January 2021 to the transaction date. Exposure weights each overflow's average weekly spill hours by the inverse of its straight-line distance in units of 100 m and sums across overflows within the radius; the coefficient is the effect of one additional weekly spill hour at an overflow 100 m away, and $\\\\beta/d$ at distance $d$ in units of 100 m. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  file_hrs <- paste0("hedonic_hrs_continuous_prior_idw_", RAD, "m")
  write_regression_table(
    panels_hrs,
    coef_map = coef_labels_hrs,
    title = "Effect of Sewage Spills (Hours, Distance-Weighted) on Property Values",
    label = paste0("tbl:", gsub("_", "-", file_hrs)),
    notes = custom_notes_hrs,
    path = file.path(output_dir, paste0(file_hrs, ".tex"))
  )

  cat("  Wrote:", paste0(c(file_count, file_hrs), ".tex", collapse = " and "), "\n")

  invisible(NULL)
}


# ==============================================================================
# 4. Run for All Radii
# ==============================================================================
purrr::walk(RADII, run_for_radius)

cat("\nLaTeX tables exported to:", output_dir, "\n")
cat("  Radii:", paste(RADII, collapse = ", "), "m\n")
