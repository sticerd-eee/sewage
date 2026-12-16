# ==============================================================================
# Cross-Sectional Regression Analysis: Daily Average (Full Period)
# ==============================================================================
#
# Purpose: Estimate the effect of sewage spills on property values using
#          continuous weekly average measures calculated over the entire
#          study window (2021-2024 for sales, 2021-2023 for rentals; not
#          just prior to transaction date).
#          Panel A: Sales (log house prices), Panel B: Rentals (log rental
#          prices). Each panel includes OLS, Controls, and Controls with MSOA
#          FE, LSOA FE, LSOA FE + district x year FE, and LSOA FE + district
#          x year FE + calendar-quarter FE.
#
# Author: Jacopo Olivieri
# Date: 2025-01-15
# Date Modified: 2026-08-20 (migrated from general_panel to the study-period
#          cross-sections; asymmetric sales/rentals windows)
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
RAD <- 250L
N_DAYS_SALES <- 1461L    # 2021-2024 (incl. leap year 2024)
N_DAYS_RENTALS <- 1095L  # 2021-2023 (no 2024 rental data)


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

# 3.1 Output Directory ---------------------------------------------------------
output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}

# ==============================================================================
# 4. Panel A: Sales
# ==============================================================================

# 4.1 Load Sales Data ----------------------------------------------------------
cat("Loading sales data...\n")

# House Prices
path_sales <- here::here("data", "processed", "house_price.parquet")

# Study-period exposure: full-window spill totals per property. Exposure is
# NA when any overflow within the radius has unreported annual data for part
# of the window, so continuous measures are complete-window sums.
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

# 4.2 Prepare Sales Data -------------------------------------------------------
cat("Preparing sales data...\n")

spill_sales_collapsed <- arrow::open_dataset(path_cross_section_sales) |>
  filter(radius == RAD) |>
  select(house_id, spill_count, spill_hrs, n_spill_sites, spatially_eligible) |>
  collect() |>
  filter(spatially_eligible, n_spill_sites > 0L) |>
  select(house_id, spill_count, spill_hrs)

dat_sales_clean <- sales |>
  left_join(spill_sales_collapsed, by = join_by(house_id)) |>
  mutate(
    spill_count_weekly_avg = spill_count / N_DAYS_SALES,
    spill_hrs_weekly_avg = spill_hrs / N_DAYS_SALES,
    spill_count_weekly_avg = spill_count_weekly_avg * 7,
    spill_hrs_weekly_avg = spill_hrs_weekly_avg * 7,
    log_price = log(price)
  ) |>
  filter(
    !is.na(spill_count),
    !is.na(spill_hrs),
    !is.na(lsoa),
    !is.na(property_type),
    !is.na(old_new),
    !is.na(duration)
  ) |>
  add_district_year() |>
  mutate(
    lsoa = forcats::fct_drop(forcats::as_factor(lsoa)),
    msoa = forcats::fct_drop(forcats::as_factor(msoa)),
    property_type = forcats::fct_drop(property_type),
    old_new = forcats::fct_drop(old_new),
    duration = forcats::fct_drop(duration)
  )

cat("  Sales observations:", nrow(dat_sales_clean), "\n")

# ==============================================================================
# 5. Panel B: Rentals
# ==============================================================================

# 5.1 Load Rental Data ---------------------------------------------------------
cat("Loading rental data...\n")

# Rental Prices
path_rent <- here::here("data", "processed", "zoopla", "zoopla_rentals.parquet")

# Study-period exposure for rentals (2021--2023 window; see
# scripts/R/06_analysis_datasets/cross_section_rental.R).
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

# 5.2 Prepare Rental Data ------------------------------------------------------
cat("Preparing rental data...\n")

spill_rental_collapsed <- arrow::open_dataset(path_cross_section_rental) |>
  filter(radius == RAD) |>
  select(
    rental_id, spill_count, spill_hrs, n_spill_sites, spatially_eligible
  ) |>
  collect() |>
  filter(spatially_eligible, n_spill_sites > 0L) |>
  select(rental_id, spill_count, spill_hrs)

dat_rental_clean <- rentals |>
  left_join(spill_rental_collapsed, by = join_by(rental_id)) |>
  mutate(
    spill_count_weekly_avg = spill_count / N_DAYS_RENTALS,
    spill_hrs_weekly_avg = spill_hrs / N_DAYS_RENTALS,
    spill_count_weekly_avg = spill_count_weekly_avg * 7,
    spill_hrs_weekly_avg = spill_hrs_weekly_avg * 7,
    log_price = log(listing_price)
  ) |>
  filter(
    !is.na(spill_count),
    !is.na(spill_hrs),
    !is.na(lsoa),
    !is.na(property_type),
    !is.na(bedrooms),
    !is.na(bathrooms)
  ) |>
  add_district_year() |>
  mutate(
    lsoa = forcats::fct_drop(forcats::as_factor(lsoa)),
    msoa = forcats::fct_drop(forcats::as_factor(msoa)),
    property_type = forcats::fct_drop(property_type)
  )

cat("  Rental observations:", nrow(dat_rental_clean), "\n")

# ==============================================================================
# 6. Estimate Models: Spill Count Daily Average
# ==============================================================================
cat("Estimating spill count models...\n")

# Sales Models
model_sales_count_1 <- fixest::feols(
  log_price ~ spill_count_weekly_avg,
  data = dat_sales_clean,
  vcov = spatial_vcov()
)

model_sales_count_1b <- fixest::feols(
  log_price ~ spill_count_weekly_avg + property_type + old_new + duration,
  data = dat_sales_clean,
  vcov = spatial_vcov()
)

model_sales_count_3 <- fixest::feols(
  log_price ~ spill_count_weekly_avg + property_type + old_new + duration | lsoa,
  data = dat_sales_clean,
  vcov = spatial_vcov()
)

model_sales_count_5 <- fixest::feols(
  log_price ~ spill_count_weekly_avg + property_type + old_new + duration | msoa,
  data = dat_sales_clean,
  vcov = spatial_vcov()
)

model_sales_count_6 <- fixest::feols(
  log_price ~ spill_count_weekly_avg + property_type + old_new + duration | lsoa + lad^year,
  data = dat_sales_clean,
  vcov = spatial_vcov()
)

model_sales_count_7 <- fixest::feols(
  log_price ~ spill_count_weekly_avg + property_type + old_new + duration | lsoa + lad^year + quarter,
  data = dat_sales_clean,
  vcov = spatial_vcov()
)

# Rental Models
model_rental_count_1 <- fixest::feols(
  log_price ~ spill_count_weekly_avg,
  data = dat_rental_clean,
  vcov = spatial_vcov()
)

model_rental_count_1b <- fixest::feols(
  log_price ~ spill_count_weekly_avg + property_type + bedrooms + bathrooms,
  data = dat_rental_clean,
  vcov = spatial_vcov()
)

model_rental_count_3 <- fixest::feols(
  log_price ~ spill_count_weekly_avg + property_type + bedrooms + bathrooms | lsoa,
  data = dat_rental_clean,
  vcov = spatial_vcov()
)

model_rental_count_5 <- fixest::feols(
  log_price ~ spill_count_weekly_avg + property_type + bedrooms + bathrooms | msoa,
  data = dat_rental_clean,
  vcov = spatial_vcov()
)

model_rental_count_6 <- fixest::feols(
  log_price ~ spill_count_weekly_avg + property_type + bedrooms + bathrooms | lsoa + lad^year,
  data = dat_rental_clean,
  vcov = spatial_vcov()
)

model_rental_count_7 <- fixest::feols(
  log_price ~ spill_count_weekly_avg + property_type + bedrooms + bathrooms | lsoa + lad^year + quarter,
  data = dat_rental_clean,
  vcov = spatial_vcov()
)

# ==============================================================================
# 7. Estimate Models: Spill Hours Daily Average
# ==============================================================================
cat("Estimating spill hours models...\n")

# Sales Models
model_sales_hrs_1 <- fixest::feols(
  log_price ~ spill_hrs_weekly_avg,
  data = dat_sales_clean,
  vcov = spatial_vcov()
)

model_sales_hrs_1b <- fixest::feols(
  log_price ~ spill_hrs_weekly_avg + property_type + old_new + duration,
  data = dat_sales_clean,
  vcov = spatial_vcov()
)

model_sales_hrs_3 <- fixest::feols(
  log_price ~ spill_hrs_weekly_avg + property_type + old_new + duration | lsoa,
  data = dat_sales_clean,
  vcov = spatial_vcov()
)

model_sales_hrs_5 <- fixest::feols(
  log_price ~ spill_hrs_weekly_avg + property_type + old_new + duration | msoa,
  data = dat_sales_clean,
  vcov = spatial_vcov()
)

model_sales_hrs_6 <- fixest::feols(
  log_price ~ spill_hrs_weekly_avg + property_type + old_new + duration | lsoa + lad^year,
  data = dat_sales_clean,
  vcov = spatial_vcov()
)

model_sales_hrs_7 <- fixest::feols(
  log_price ~ spill_hrs_weekly_avg + property_type + old_new + duration | lsoa + lad^year + quarter,
  data = dat_sales_clean,
  vcov = spatial_vcov()
)

# Rental Models
model_rental_hrs_1 <- fixest::feols(
  log_price ~ spill_hrs_weekly_avg,
  data = dat_rental_clean,
  vcov = spatial_vcov()
)

model_rental_hrs_1b <- fixest::feols(
  log_price ~ spill_hrs_weekly_avg + property_type + bedrooms + bathrooms,
  data = dat_rental_clean,
  vcov = spatial_vcov()
)

model_rental_hrs_3 <- fixest::feols(
  log_price ~ spill_hrs_weekly_avg + property_type + bedrooms + bathrooms | lsoa,
  data = dat_rental_clean,
  vcov = spatial_vcov()
)

model_rental_hrs_5 <- fixest::feols(
  log_price ~ spill_hrs_weekly_avg + property_type + bedrooms + bathrooms | msoa,
  data = dat_rental_clean,
  vcov = spatial_vcov()
)

model_rental_hrs_6 <- fixest::feols(
  log_price ~ spill_hrs_weekly_avg + property_type + bedrooms + bathrooms | lsoa + lad^year,
  data = dat_rental_clean,
  vcov = spatial_vcov()
)

model_rental_hrs_7 <- fixest::feols(
  log_price ~ spill_hrs_weekly_avg + property_type + bedrooms + bathrooms | lsoa + lad^year + quarter,
  data = dat_rental_clean,
  vcov = spatial_vcov()
)

# ==============================================================================
# 8. Export Tables: Spill Count Daily Average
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

# Combined models for joint table
panels_count <- list(
  "House Sales" = list(
    "(1)" = model_sales_count_1,
    "(2)" = model_sales_count_1b,
    "(3)" = model_sales_count_5,
    "(4)" = model_sales_count_3,
    "(5)" = model_sales_count_6,
    "(6)" = model_sales_count_7
  ),
  "House Rentals" = list(
    "(7)" = model_rental_count_1,
    "(8)" = model_rental_count_1b,
    "(9)" = model_rental_count_5,
    "(10)" = model_rental_count_3,
    "(11)" = model_rental_count_6,
    "(12)" = model_rental_count_7
  )
)

# Add rows for fixed effects and controls
add_rows <- tibble::tribble(
  ~term                , ~`(1)` , ~`(2)` , ~`(3)` , ~`(4)` , ~`(5)` , ~`(6)` , ~`(7)` , ~`(8)` , ~`(9)` , ~`(10)`, ~`(11)`, ~`(12)`,
  "Property controls"        , "No"   , "Yes"  , "Yes"  , "Yes"  , "Yes"  , "Yes"  , "No"   , "Yes"  , "Yes"  , "Yes"  , "Yes"  , "Yes"  ,
  "Location FE"              , "No"   , "No"   , "MSOA" , "LSOA" , "LSOA" , "LSOA" , "No"   , "No"   , "MSOA" , "LSOA" , "LSOA" , "LSOA" ,
  "Time FE"                  , "No"   , "No"   , "No"   , "No"   , "No"   , "Calendar quarter", "No"   , "No"   , "No"   , "No"   , "No"   , "Calendar quarter",
  "District $\\times$ year FE", "No"   , "No"   , "No"   , "No"   , "Yes"  , "Yes"  , "No"   , "No"   , "No"   , "No"   , "Yes"  , "Yes"
)
attr(add_rows, "position") <- "coef_end"

# Notes
custom_notes_count <- paste0(
  "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within 250m of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). The dependent variable is the log transaction price for sales (columns 1--6) or log weekly asking rent for rentals (columns 7--12). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded across all overflows within 250m over the entire study window (2021--2024 for sales, 2021--2023 for rentals). Properties are excluded where any overflow within 250m lacks reported annual spill data for part of the window (including overflows that stopped reporting and subsequently left the register), so exposure is always a complete-window average. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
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
  add_rows = add_rows,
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
# 9. Export Tables: Spill Hours Daily Average
# ==============================================================================
cat("Exporting spill hours table...\n")

# Coefficient labels (including controls)
coef_labels_hrs <- c(
  "(Intercept)" = "Constant",
  "spill_hrs_weekly_avg" = "Spill hours per week (avg.)"
)

# Combined models for joint table
panels_hrs <- list(
  "House Sales" = list(
    "(1)" = model_sales_hrs_1,
    "(2)" = model_sales_hrs_1b,
    "(3)" = model_sales_hrs_5,
    "(4)" = model_sales_hrs_3,
    "(5)" = model_sales_hrs_6,
    "(6)" = model_sales_hrs_7
  ),
  "House Rentals" = list(
    "(7)" = model_rental_hrs_1,
    "(8)" = model_rental_hrs_1b,
    "(9)" = model_rental_hrs_5,
    "(10)" = model_rental_hrs_3,
    "(11)" = model_rental_hrs_6,
    "(12)" = model_rental_hrs_7
  )
)

# Notes
custom_notes_hrs <- paste0(
  "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within 250m of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). The dependent variable is the log transaction price for sales (columns 1--6) or log weekly asking rent for rentals (columns 7--12). Spill exposure is measured as the average total number of spill hours per week recorded across all overflows within 250m over the entire study window (2021--2024 for sales, 2021--2023 for rentals). Properties are excluded where any overflow within 250m lacks reported annual spill data for part of the window (including overflows that stopped reporting and subsequently left the register), so exposure is always a complete-window average. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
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
  add_rows = add_rows,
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
# 10. Summary
# ==============================================================================
cat("\nLaTeX tables exported to:", output_dir, "\n")
cat("  - hedonic_count_continuous_full.tex\n")
cat("  - hedonic_hrs_continuous_full.tex\n")
