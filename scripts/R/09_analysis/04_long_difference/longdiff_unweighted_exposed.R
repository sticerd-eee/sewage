# ==============================================================================
# Long Difference Regression Analysis (Exposed Grid Cells Only)
# ==============================================================================
#
# Purpose: Estimate the relationship between changes in property values and
#          changes in sewage spill exposure across 250m x 250m grid cells exposed
#          to spills.
#
# Author: Jacopo Olivieri
# Date: 2026-01-06
#
# Inputs:
#   - data/processed/long_difference/long_diff_grid_house_sales/
#   - data/processed/long_difference/long_diff_grid_rentals/
#
# Outputs:
#   - output/tables/longdiff_unweighted_exposed.tex
#
# ==============================================================================


# ==============================================================================
# 1. Configuration
# ==============================================================================
RAD <- 1000L
YEAR_START <- 2021L
YEAR_END_SALES <- 2024L
YEAR_END_RENTALS <- 2023L
WEEKS_PER_YEAR <- 52


# ==============================================================================
# 2. Package Management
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
  "here",
  "modelsummary",
  "tibble"
)
check_required_packages(REQUIRED_PACKAGES)

# Shared table formatting helpers
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))


# Output Directory Setup -------------------------------------------------------
output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}


# ==============================================================================
# 3. Load Data
# ==============================================================================
cat("Loading grid-level data...\n")

# Sales grid data
dat_sales_grid <- arrow::open_dataset(
  here::here("data", "processed", "long_difference", "long_diff_grid_house_sales")
) |>
  dplyr::filter(radius == RAD) |>
  dplyr::collect()
cat("  Sales grid-cell-year rows:", nrow(dat_sales_grid), "\n")

# Rentals grid data
dat_rental_grid <- arrow::open_dataset(
  here::here("data", "processed", "long_difference", "long_diff_grid_rentals")
) |>
  dplyr::filter(radius == RAD) |>
  dplyr::collect()
cat("  Rental grid-cell-year rows:", nrow(dat_rental_grid), "\n")


# ==============================================================================
# 4. Compute Long Differences: Sales
# ==============================================================================
cat("\nComputing long differences for sales...\n")

# Filter to start and end years
dat_sales_start <- dat_sales_grid |>
  dplyr::filter(year == YEAR_START) |>
  dplyr::select(
    grid_cell_id,
    mean_log_price_start = mean_log_price,
    mean_spill_count_start = mean_spill_count,
    mean_spill_hrs_start = mean_spill_hrs,
    latitude,
    longitude
  )

dat_sales_end <- dat_sales_grid |>
  dplyr::filter(year == YEAR_END_SALES) |>
  dplyr::select(
    grid_cell_id,
    mean_log_price_end = mean_log_price,
    mean_spill_count_end = mean_spill_count,
    mean_spill_hrs_end = mean_spill_hrs
  )

# Join and compute differences
dat_sales_diff <- dat_sales_start |>
  dplyr::inner_join(dat_sales_end, by = "grid_cell_id") |>
  dplyr::mutate(
    delta_log_price = mean_log_price_end - mean_log_price_start,
    delta_spill_count = (mean_spill_count_end - mean_spill_count_start) / WEEKS_PER_YEAR,
    delta_spill_hrs = (mean_spill_hrs_end - mean_spill_hrs_start) / WEEKS_PER_YEAR
  ) |>
  # Keep only cells with prices and known spill exposure in both years
  dplyr::filter(
    !is.na(delta_log_price),
    !is.na(delta_spill_count),
    !is.na(delta_spill_hrs)
  ) |>
  # Restrict to grid cells with a positive spill count in at least one endpoint year
  dplyr::filter(mean_spill_count_start > 0 | mean_spill_count_end > 0)


# ==============================================================================
# 5. Compute Long Differences: Rentals
# ==============================================================================
cat("\nComputing long differences for rentals...\n")

# Filter to start and end years
dat_rental_start <- dat_rental_grid |>
  dplyr::filter(year == YEAR_START) |>
  dplyr::select(
    grid_cell_id,
    mean_log_price_start = mean_log_price,
    mean_spill_count_start = mean_spill_count,
    mean_spill_hrs_start = mean_spill_hrs,
    latitude,
    longitude
  )

dat_rental_end <- dat_rental_grid |>
  dplyr::filter(year == YEAR_END_RENTALS) |>
  dplyr::select(
    grid_cell_id,
    mean_log_price_end = mean_log_price,
    mean_spill_count_end = mean_spill_count,
    mean_spill_hrs_end = mean_spill_hrs
  )

# Join and compute differences
dat_rental_diff <- dat_rental_start |>
  dplyr::inner_join(dat_rental_end, by = "grid_cell_id") |>
  dplyr::mutate(
    delta_log_price = mean_log_price_end - mean_log_price_start,
    delta_spill_count = (mean_spill_count_end - mean_spill_count_start) / WEEKS_PER_YEAR,
    delta_spill_hrs = (mean_spill_hrs_end - mean_spill_hrs_start) / WEEKS_PER_YEAR
  ) |>
  # Keep only cells with prices and known spill exposure in both years
  dplyr::filter(
    !is.na(delta_log_price),
    !is.na(delta_spill_count),
    !is.na(delta_spill_hrs)
  ) |>
  # Restrict to grid cells with a positive spill count in at least one endpoint year
  dplyr::filter(mean_spill_count_start > 0 | mean_spill_count_end > 0)


# ==============================================================================
# 6. Estimate Models
# ==============================================================================
cat("\n")
cat("=" |> rep(60) |> paste(collapse = ""), "\n")
cat("Estimating long difference models (exposed cells only)...\n")
cat("=" |> rep(60) |> paste(collapse = ""), "\n")

# Sales Models
model_sales_count <- fixest::feols(
  delta_log_price ~ delta_spill_count,
  data = dat_sales_diff,
  vcov = spatial_vcov()
)

model_sales_hrs <- fixest::feols(
  delta_log_price ~ delta_spill_hrs,
  data = dat_sales_diff,
  vcov = spatial_vcov()
)

# Rental Models
model_rental_count <- fixest::feols(
  delta_log_price ~ delta_spill_count,
  data = dat_rental_diff,
  vcov = spatial_vcov()
)

model_rental_hrs <- fixest::feols(
  delta_log_price ~ delta_spill_hrs,
  data = dat_rental_diff,
  vcov = spatial_vcov()
)

cat("  Models estimated successfully.\n")


# ==============================================================================
# 7. Export LaTeX Table
# ==============================================================================
cat("\nExporting LaTeX table...\n")

# Coefficient labels
coef_labels <- c(
  "(Intercept)" = "Constant",
  "delta_spill_count" = "$\\Delta$ Spills per week (avg.)",
  "delta_spill_hrs" = "$\\Delta$ Spill hours per week (avg.)"
)

# Goodness of fit map
gof_map <- tibble::tribble(
  ~raw           , ~clean          , ~fmt ,
  "nobs"         , "Observations"  ,    0 ,
  "adj.r.squared", "Adj. R-squared",    3
)

# Combined models for joint table
panels <- list(
  "House Sales" = list(
    "(1)" = model_sales_count,
    "(2)" = model_sales_hrs
  ),
  "House Rentals" = list(
    "(3)" = model_rental_count,
    "(4)" = model_rental_hrs
  )
)

# Notes
custom_notes <- paste0(
  "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents long-difference estimates of the relationship between changes in sewage spill exposure and changes in property values in England over 2021--2024 (sales) / 2021--2023 (rentals). The sample includes all 250m $\\\\times$ 250m grid cells that (i) have at least one property transaction in both endpoint years and (ii) have a positive average spill count from storm overflows within 1km in at least one endpoint year. The dependent variable is the change in mean log transaction price for sales (columns 1--2) or the change in mean log weekly asking rent for rentals (columns 3--4), computed at the grid-cell level. Spill exposure is constructed by summing annual spill counts (12/24 count) or total spill hours across all storm overflows within 1km of each transacted property, averaging these property-level totals within the grid cell, dividing by 52 to express them per week, and then taking the 2024--2021 difference for sales or 2023--2021 difference for rentals. Grid cells are excluded where any storm overflow within 1km of a transacted property has an incomplete spill record in either endpoint year, or stopped reporting and later left the register. No additional covariates are included. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
)

# Export table
table_latex <- modelsummary::modelsummary(
  panels,
  shape = "cbind",
  output = "latex",
  escape = FALSE,
  estimate = "{estimate}{stars}",
  statistic = "({std.error})",
  stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
  fmt = fmt_table,
  coef_map = coef_labels,
  gof_map = gof_map,
  notes = " ",
  title = "Long Difference: Effect of Changes in Sewage Spills on Property Values (Exposed Cells)"
)

table_latex <- fit_tblr_latex(
  table_latex,
  label = "tbl:longdiff-unweighted-exposed",
  notes = custom_notes,
  width = "0.9\\linewidth"
)

# Write to file
output_path <- file.path(output_dir, "longdiff_unweighted_exposed.tex")
writeLines(table_latex, output_path)
