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
#   - data/processed/house_price.parquet - House sales transactions
#   - data/processed/zoopla/zoopla_rentals.parquet - Rental transactions
#   - data/processed/cross_section/sales/prior_to_sale/ - Cross-sectional sales
#   - data/processed/cross_section/rentals/prior_to_rental/ - Cross-sectional rentals
#   - data/processed/cross_section/sales/prior_to_sale_house_site/ - House-site pairs
#   - data/processed/cross_section/rentals/prior_to_rental_rental_site/ - Rental-site pairs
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
source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================
# Radii (m) to run. Each radius writes its own suffixed tables; edit to restrict.
RADII <- c(250L, 500L, 1000L)

# Distance unit for the inverse-distance weight; an overflow at this distance has weight one.
IDW_REFERENCE_M <- 100L

# Goodness of fit map
gof_map <- tibble::tribble(
  ~raw           , ~clean          , ~fmt ,
  "nobs"         , "Observations"  ,    0 ,
  "adj.r.squared", "Adj. R-squared",    3
)

CONTROLS <- list(
  sales = "property_type + old_new + duration",
  rentals = "property_type + bedrooms + bathrooms"
)

output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}


# ==============================================================================
# 2. Data preparation (radius-independent)
# ==============================================================================

# House price data for property characteristics and LSOA
sales <- rio::import(
  here::here("data", "processed", "house_price.parquet"),
  trust = TRUE
) |>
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

# Rental price data for property characteristics and LSOA
rentals <- rio::import(
  here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
  trust = TRUE
) |>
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

# Inverse-distance-weighted exposure -------------------------------------------
# The weight is 1 / (distance_m / IDW_REFERENCE_M): the inverse straight-line
# distance in units of IDW_REFERENCE_M metres (100 m), with no offset and no
# floor. The aggregation stays lazy in arrow so the pair tables (~5.5M sales
# rows at 1000m) are never collected in full, and `sum()` keeps its default
# `na.rm = FALSE` so the NA-propagation convention carries through to the
# weighted measure unchanged.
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


# ==============================================================================
# 3. Table export
# ==============================================================================
write_hedonic_table <- function(panels, coef_labels, title, notes, file) {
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
    add_rows = spec_add_rows(),
    notes = " ",
    title = title
  )

  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0("tbl:", gsub("_", "-", file)),
    notes = notes
  )

  writeLines(table_latex, file.path(output_dir, paste0(file, ".tex")))
}


# ==============================================================================
# 4. Per-radius analysis
# ==============================================================================
run_for_radius <- function(RAD) {

  cat("\n========================== Radius:", RAD, "m ==========================\n")

  # ============================================================================
  # Panel A: Sales
  # ============================================================================

  # Load Sales Data ------------------------------------------------------------
  cat("Loading sales data...\n")

  # Cross-section data with spill metrics (prior to sale)
  ## Filter for houses with at least one spill site within radius
  dat_cs_sales <- arrow::open_dataset(
    here::here("data", "processed", "cross_section", "sales", "prior_to_sale")
  ) |>
    filter(radius == RAD) |>
    filter(n_spill_sites > 0) |>
    collect()

  # Prepare Sales Data ---------------------------------------------------------
  cat("Preparing sales data...\n")

  dat_sales_clean <- dat_cs_sales |>
    select(-any_of("price")) |>
    inner_join(sales, by = "house_id") |>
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

  # Attach Distance-Weighted Sales Exposure ------------------------------------
  cat("Building distance-weighted sales exposure...\n")

  idw_sales <- build_idw_exposure(
    c("sales", "prior_to_sale_house_site"), "house_id", RAD
  )

  dat_sales_clean <- dat_sales_clean |>
    inner_join(idw_sales, by = "house_id", relationship = "one-to-one")

  cat("  Sales observations:", nrow(dat_sales_clean), "\n")

  # ============================================================================
  # Panel B: Rentals
  # ============================================================================

  # Load Rental Data -----------------------------------------------------------
  cat("Loading rental data...\n")

  # Cross-section data with spill metrics (prior to rental)
  dat_cs_rentals <- arrow::open_dataset(
    here::here("data", "processed", "cross_section", "rentals", "prior_to_rental")
  ) |>
    filter(radius == RAD) |>
    filter(n_spill_sites > 0) |>
    collect()

  # Prepare Rental Data --------------------------------------------------------
  cat("Preparing rental data...\n")

  dat_rental_clean <- dat_cs_rentals |>
    select(-any_of("listing_price")) |>
    inner_join(rentals, by = "rental_id") |>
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

  # Attach Distance-Weighted Rental Exposure -----------------------------------
  cat("Building distance-weighted rental exposure...\n")

  idw_rentals <- build_idw_exposure(
    c("rentals", "prior_to_rental_rental_site"), "rental_id", RAD
  )

  dat_rental_clean <- dat_rental_clean |>
    inner_join(idw_rentals, by = "rental_id", relationship = "one-to-one")

  cat("  Rental observations:", nrow(dat_rental_clean), "\n")

  # ============================================================================
  # Estimate Models
  # ============================================================================

  # One model per main-table column, numbered across the two panels
  estimate_panels <- function(exposure) {
    estimate <- function(data, controls) {
      purrr::map(
        spec_formulas("log_price", exposure, controls),
        \(formula) fixest::feols(formula, data = data, vcov = spatial_vcov(), lean = TRUE)
      )
    }
    sales <- estimate(dat_sales_clean, CONTROLS$sales)
    rentals <- estimate(dat_rental_clean, CONTROLS$rentals)
    columns <- paste0("(", seq_len(2L * length(sales)), ")")
    list(
      "House Sales" = purrr::set_names(sales, head(columns, length(sales))),
      "House Rentals" = purrr::set_names(rentals, tail(columns, length(rentals)))
    )
  }

  cat("Estimating spill count models...\n")
  panels_count <- estimate_panels("spill_count_weekly_avg_idw")

  cat("Estimating spill hours models...\n")
  panels_hrs <- estimate_panels("spill_hrs_weekly_avg_idw")

  # ============================================================================
  # Export Tables: Distance-Weighted Spill Count Weekly Average
  # ============================================================================
  cat("Exporting spill count table...\n")

  # Coefficient labels
  coef_labels_count <- c(
    "(Intercept)" = "Constant",
    "spill_count_weekly_avg_idw" = "Spills per week (avg., dist.-weighted)"
  )

  # Notes
  custom_notes_count <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). Properties are excluded where any overflow within the radius has an incomplete spill record over the exposure window, since measured spill exposure would otherwise be understated. The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded across all overflows within ", RAD, "m from January 2021 to the transaction date. Exposure weights each overflow's average weekly spills by the inverse of its straight-line distance in units of 100 m and sums across overflows within the radius; the coefficient is the effect of one additional weekly spill at an overflow 100 m away, and $\\\\beta/d$ at distance $d$ in units of 100 m. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  file_count <- paste0("hedonic_count_continuous_prior_idw_", RAD, "m")
  write_hedonic_table(
    panels_count,
    coef_labels_count,
    title = "Effect of Sewage Spills (Count, Distance-Weighted) on Property Values",
    notes = custom_notes_count,
    file = file_count
  )

  # ============================================================================
  # Export Tables: Distance-Weighted Spill Hours Weekly Average
  # ============================================================================
  cat("Exporting spill hours table...\n")

  # Coefficient labels
  coef_labels_hrs <- c(
    "(Intercept)" = "Constant",
    "spill_hrs_weekly_avg_idw" = "Spill hours per week (avg., dist.-weighted)"
  )

  # Notes
  custom_notes_hrs <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). Properties are excluded where any overflow within the radius has an incomplete spill record over the exposure window, since measured spill exposure would otherwise be understated. The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average total number of spill hours per week recorded across all overflows within ", RAD, "m from January 2021 to the transaction date. Exposure weights each overflow's average weekly spill hours by the inverse of its straight-line distance in units of 100 m and sums across overflows within the radius; the coefficient is the effect of one additional weekly spill hour at an overflow 100 m away, and $\\\\beta/d$ at distance $d$ in units of 100 m. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  file_hrs <- paste0("hedonic_hrs_continuous_prior_idw_", RAD, "m")
  write_hedonic_table(
    panels_hrs,
    coef_labels_hrs,
    title = "Effect of Sewage Spills (Hours, Distance-Weighted) on Property Values",
    notes = custom_notes_hrs,
    file = file_hrs
  )

  cat("  Wrote:", paste0(c(file_count, file_hrs), ".tex", collapse = " and "), "\n")

  invisible(NULL)
}


# ==============================================================================
# 5. Run for all radii
# ==============================================================================
purrr::walk(RADII, run_for_radius)

cat("\nLaTeX tables exported to:", output_dir, "\n")
cat("  Radii:", paste(RADII, collapse = ", "), "m\n")
