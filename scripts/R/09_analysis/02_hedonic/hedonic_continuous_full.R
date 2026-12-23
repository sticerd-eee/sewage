# ==============================================================================
# Cross-Sectional Regression Analysis: Weekly Average (Full Period)
# ==============================================================================
#
# Purpose: Estimate the effect of sewage spills on property values using
#          continuous weekly average measures (spill count and hours) over
#          the entire study window.
#          Panel A: Sales (log house prices), Panel B: Rentals (log rental
#          prices).
#
# Author: Jacopo Olivieri
# Date: 2025-01-15
# Date Modified: 2026-12-23
#
# Inputs:
#   - data/processed/house_price.parquet - House sales transactions
#   - data/processed/zoopla/zoopla_rentals.parquet - Rental transactions
#   - data/processed/cross_section/sales/study_period/ - Study-period exposure
#   - data/processed/cross_section/rentals/study_period/ - Study-period exposure
#
# Outputs:
#   - output/tables/hedonic_count_continuous_full.tex
#   - output/tables/hedonic_hrs_continuous_full.tex
#
# ==============================================================================


# ==============================================================================
# 1. Configuration
# ==============================================================================
RAD <- 1000L


# ==============================================================================
# 2. Package Management
# ==============================================================================

required_packages <- c(
  "arrow",
  "rio",
  "tidyverse",
  "purrr",
  "here",
  "janitor",
  "modelsummary",
  "sandwich",
  "fixest"
)

install_if_missing <- function(packages) {
  new_packages <- packages[!sapply(packages, requireNamespace, quietly = TRUE)]
  if (length(new_packages) > 0) {
    install.packages(new_packages)
  }
  invisible(sapply(packages, library, character.only = TRUE))
}
install_if_missing(required_packages)

# Shared table formatting helpers
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
source(here::here("scripts", "R", "utils", "district_utils.R"))


# ==============================================================================
# 3. Setup
# ==============================================================================

# Output Directory Setup -------------------------------------------------------
output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}

# ==============================================================================
# Panel A: Sales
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

sales <- import(path_sales, trust = TRUE) |>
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

# Study-period exposure: full-window weekly averages per transaction. Exposure is
# NA when any overflow within the radius has unreported annual data for part of
# the window (has_missing_site), so weekly averages cover the complete window.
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
  left_join(spill_sales_collapsed, by = join_by(house_id)) |>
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
    lsoa = forcats::fct_drop(forcats::as_factor(lsoa)),
    msoa = forcats::fct_drop(forcats::as_factor(msoa)),
    property_type = forcats::fct_drop(property_type),
    old_new = forcats::fct_drop(old_new),
    duration = forcats::fct_drop(duration)
  )

cat("  Sales observations:", nrow(dat_sales_clean), "\n")


# ==============================================================================
# Panel B: Rentals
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

rentals <- import(path_rent, trust = TRUE) |>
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
  left_join(spill_rental_collapsed, by = join_by(rental_id)) |>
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
    lsoa = forcats::fct_drop(forcats::as_factor(lsoa)),
    msoa = forcats::fct_drop(forcats::as_factor(msoa)),
    property_type = forcats::fct_drop(property_type)
  )

cat("  Rental observations:", nrow(dat_rental_clean), "\n")


# ==============================================================================
# Estimate Models
# ==============================================================================

# One model per main-table column, numbered across the two panels
estimate_panels <- function(exposure) {
  estimate <- function(data, controls) {
    purrr::map(
      spec_formulas("log_price", exposure, controls),
      \(formula) fixest::feols(formula, data = data, vcov = spatial_vcov())
    )
  }
  sales <- estimate(dat_sales_clean, "property_type + old_new + duration")
  rentals <- estimate(dat_rental_clean, "property_type + bedrooms + bathrooms")
  columns <- paste0("(", seq_len(2L * length(sales)), ")")
  list(
    "House Sales" = purrr::set_names(sales, head(columns, length(sales))),
    "House Rentals" = purrr::set_names(rentals, tail(columns, length(rentals)))
  )
}

cat("Estimating spill count models...\n")
panels_count <- estimate_panels("spill_count_weekly_avg")

cat("Estimating spill hours models...\n")
panels_hrs <- estimate_panels("spill_hrs_weekly_avg")


# ==============================================================================
# Export Tables: Spill Count
# ==============================================================================
cat("Exporting spill count table...\n")

# Coefficient labels
coef_labels_count <- c(
  "(Intercept)" = "Constant",
  "spill_count_weekly_avg" = "Spills per week (avg.)"
)

# Goodness of fit map
gof_map <- tibble::tribble(
  ~raw           , ~clean          , ~fmt ,
  "nobs"         , "Observations"  ,    0 ,
  "adj.r.squared", "Adj. R-squared",    3
)

# Notes
custom_notes_count <- paste0(
  "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within 1km of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded across all overflows within 1km over the entire study window (2021--2024 for sales, 2021--2023 for rentals). Properties are excluded where any overflow within 1km lacks reported annual spill data for part of the window (including overflows that stopped reporting and subsequently left the register), so exposure always covers the complete window. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
)

# Export table
table_latex_count <- modelsummary::modelsummary(
  panels_count,
  shape = "cbind",
  output = "latex",
  escape = FALSE,
  estimate = "{estimate}{stars}",
  statistic = "({std.error})",
  stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
  fmt = fmt_table,
  coef_map = coef_labels_count,
  gof_map = gof_map,
  add_rows = spec_add_rows(),
  notes = " ",
  title = "Effect of Sewage Spills (Count) on Property Values: Full Period"
)

table_latex_count <- fit_tblr_latex(
  table_latex_count,
  label = "tbl:hedonic-count-continuous-full",
  notes = custom_notes_count
)

output_path_count <- file.path(output_dir, "hedonic_count_continuous_full.tex")
writeLines(table_latex_count, output_path_count)


# ==============================================================================
# Export Tables: Spill Hours
# ==============================================================================
cat("Exporting spill hours table...\n")

# Coefficient labels
coef_labels_hrs <- c(
  "(Intercept)" = "Constant",
  "spill_hrs_weekly_avg" = "Spill hours per week (avg.)"
)

# Notes
custom_notes_hrs <- paste0(
  "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within 1km of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average total number of spill hours per week recorded across all overflows within 1km over the entire study window (2021--2024 for sales, 2021--2023 for rentals). Properties are excluded where any overflow within 1km lacks reported annual spill data for part of the window (including overflows that stopped reporting and subsequently left the register), so exposure always covers the complete window. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
)

# Export table
table_latex_hrs <- modelsummary::modelsummary(
  panels_hrs,
  shape = "cbind",
  output = "latex",
  escape = FALSE,
  estimate = "{estimate}{stars}",
  statistic = "({std.error})",
  stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
  fmt = fmt_table,
  coef_map = coef_labels_hrs,
  gof_map = gof_map,
  add_rows = spec_add_rows(),
  notes = " ",
  title = "Effect of Sewage Spills (Hours) on Property Values: Full Period"
)

table_latex_hrs <- fit_tblr_latex(
  table_latex_hrs,
  label = "tbl:hedonic-hrs-continuous-full",
  notes = custom_notes_hrs
)

output_path_hrs <- file.path(output_dir, "hedonic_hrs_continuous_full.tex")
writeLines(table_latex_hrs, output_path_hrs)


# ==============================================================================
# Summary
# ==============================================================================
cat("\nLaTeX tables exported to:", output_dir, "\n")
cat("  - hedonic_count_continuous_full.tex\n")
cat("  - hedonic_hrs_continuous_full.tex\n")
