# ==============================================================================
# Cross-Sectional Regression Analysis: Weekly Average (Full Period)
# ==============================================================================
#
# Purpose: Estimate the effect of average weekly sewage spills over the full
#          study period on property values.
#
# Author: Jacopo Olivieri
# Date: 2025-01-15
#
# Inputs:
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/cross_section/sales/study_period/
#   - data/processed/cross_section/rentals/study_period/
#
# Outputs:
#   - output/tables/hedonic_count_continuous_full.tex
#   - output/tables/hedonic_hrs_continuous_full.tex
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
  "rio",
  "tibble"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages(library(dplyr))

source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================
RAD <- 1000L


# ==============================================================================
# 2. Setup
# ==============================================================================

# Output Directory Setup -------------------------------------------------------
output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}

# ==============================================================================
# 3. Panel A: Sales
# ==============================================================================

# Load Sales Data --------------------------------------------------------------
cat("Loading sales data...\n")

path_sales <- here::here("data", "processed", "house_price.parquet")

path_cross_section_sales <- here::here(
  "data",
  "processed",
  "cross_section",
  "sales",
  "study_period"
)

sales <- rio::import(path_sales, trust = TRUE) |>
  select(
    -date_of_transfer,
    -quality,
    -paon,
    -saon,
    -street,
    -locality,
    -town_city,
    -district,
    -county,
    -ppd_category,
    -record_status
  ) |>
  mutate(
    property_type = forcats::as_factor(property_type),
    old_new = forcats::as_factor(old_new),
    duration = forcats::as_factor(duration)
  )

# Prepare Sales Data -----------------------------------------------------------
cat("Preparing sales data...\n")

# Exposure is NA when any overflow within the radius has unknown evidence (see
# "NA-Propagation Convention" in CONCEPTS.md).
spill_sales_collapsed <- arrow::open_dataset(path_cross_section_sales) |>
  filter(radius == RAD) |>
  select(
    house_id, spill_count_weekly_avg, spill_hrs_weekly_avg, n_spill_sites,
    spatially_eligible
  ) |>
  collect() |>
  filter(spatially_eligible, n_spill_sites > 0L) |>
  select(house_id, spill_count_weekly_avg, spill_hrs_weekly_avg)

dat_sales_clean <- sales |>
  inner_join(spill_sales_collapsed, by = join_by(house_id)) |>
  mutate(log_price = log(price)) |>
  filter(
    !is.na(spill_count_weekly_avg),
    !is.na(spill_hrs_weekly_avg),
    !is.na(lsoa),
    !is.na(property_type),
    !is.na(old_new),
    !is.na(duration)
  ) |>
  add_district_year() |>
  mutate(
    trend = year + (quarter - 1) / 4,
    property_type = forcats::fct_drop(property_type),
    old_new = forcats::fct_drop(old_new),
    duration = forcats::fct_drop(duration)
  )

cat("  Sales observations:", nrow(dat_sales_clean), "\n")


# ==============================================================================
# 4. Panel B: Rentals
# ==============================================================================

# Load Rental Data -------------------------------------------------------------
cat("Loading rental data...\n")

path_rent <- here::here("data", "processed", "zoopla", "zoopla_rentals.parquet")

path_cross_section_rental <- here::here(
  "data",
  "processed",
  "cross_section",
  "rentals",
  "study_period"
)

rentals <- rio::import(path_rent, trust = TRUE) |>
  select(
    -postcode,
    -listing_created,
    -latest_to_rent,
    -rented,
    -rented_est,
    -address_line_01,
    -address_line_02,
    -address_line_03
  ) |>
  mutate(
    property_type = forcats::as_factor(property_type)
  )

# Prepare Rental Data ----------------------------------------------------------
cat("Preparing rental data...\n")

# Study-period exposure for rentals (2021--2023 window; see
# scripts/R/06_analysis_datasets/cross_section_rental.R).
spill_rental_collapsed <- arrow::open_dataset(path_cross_section_rental) |>
  filter(radius == RAD) |>
  select(
    rental_id, spill_count_weekly_avg, spill_hrs_weekly_avg, n_spill_sites,
    spatially_eligible
  ) |>
  collect() |>
  filter(spatially_eligible, n_spill_sites > 0L) |>
  select(rental_id, spill_count_weekly_avg, spill_hrs_weekly_avg)

dat_rental_clean <- rentals |>
  inner_join(spill_rental_collapsed, by = join_by(rental_id)) |>
  mutate(log_price = log(listing_price)) |>
  filter(
    !is.na(spill_count_weekly_avg),
    !is.na(spill_hrs_weekly_avg),
    !is.na(lsoa),
    !is.na(property_type),
    !is.na(bedrooms),
    !is.na(bathrooms)
  ) |>
  add_district_year() |>
  mutate(
    trend = year + (quarter - 1) / 4,
    property_type = forcats::fct_drop(property_type)
  )

cat("  Rental observations:", nrow(dat_rental_clean), "\n")


# ==============================================================================
# 5. Estimate Models
# ==============================================================================

cat("Estimating spill count models...\n")
panels_count <- estimate_panels(
  "spill_count_weekly_avg", dat_sales_clean, dat_rental_clean, lean = TRUE
)

cat("Estimating spill hours models...\n")
panels_hrs <- estimate_panels(
  "spill_hrs_weekly_avg", dat_sales_clean, dat_rental_clean, lean = TRUE
)


# ==============================================================================
# 6. Export Tables: Spill Count
# ==============================================================================
cat("Exporting spill count table...\n")

# Coefficient labels
coef_labels_count <- c(
  "(Intercept)" = "Constant",
  "spill_count_weekly_avg" = "Spills per week (avg.)"
)

# Notes
custom_notes_count <- paste0(
  "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded across all overflows within ", RAD, "m over the entire study window (2021--2024 for sales, 2021--2023 for rentals). Properties are excluded where any overflow within ", RAD, "m lacks reported annual spill data for part of the window (including overflows that stopped reporting and subsequently left the register), so exposure always covers the complete window. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
)

# Export table
write_regression_table(
  panels_count,
  coef_map = coef_labels_count,
  title = "Effect of Sewage Spills (Count) on Property Values: Full Period",
  label = "tbl:hedonic-count-continuous-full",
  notes = custom_notes_count,
  path = file.path(output_dir, "hedonic_count_continuous_full.tex")
)


# ==============================================================================
# 7. Export Tables: Spill Hours
# ==============================================================================
cat("Exporting spill hours table...\n")

# Coefficient labels
coef_labels_hrs <- c(
  "(Intercept)" = "Constant",
  "spill_hrs_weekly_avg" = "Spill hours per week (avg.)"
)

# Notes
custom_notes_hrs <- paste0(
  "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average total number of spill hours per week recorded across all overflows within ", RAD, "m over the entire study window (2021--2024 for sales, 2021--2023 for rentals). Properties are excluded where any overflow within ", RAD, "m lacks reported annual spill data for part of the window (including overflows that stopped reporting and subsequently left the register), so exposure always covers the complete window. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
)

# Export table
write_regression_table(
  panels_hrs,
  coef_map = coef_labels_hrs,
  title = "Effect of Sewage Spills (Hours) on Property Values: Full Period",
  label = "tbl:hedonic-hrs-continuous-full",
  notes = custom_notes_hrs,
  path = file.path(output_dir, "hedonic_hrs_continuous_full.tex")
)


# ==============================================================================
# 8. Summary
# ==============================================================================
cat("\nLaTeX tables exported to:", output_dir, "\n")
cat("  - hedonic_count_continuous_full.tex\n")
cat("  - hedonic_hrs_continuous_full.tex\n")
