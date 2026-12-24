# ==============================================================================
# Repeat Sales & Rentals Regression Analysis (Palmquist 1982 Specification)
# ==============================================================================
#
# Purpose: Estimate how a change in sewage spills near a property affects its
#          price or rent between consecutive transactions.
#
# Reference: Palmquist, R.B. (1982). "Measuring Environmental Effects on
#            Property Values without Hedonic Regressions." Journal of Urban
#            Economics, 11(3), 333-347.
#
# Author: Jacopo Olivieri
# Date: 2025-12-26
#
# Inputs:
#   - data/processed/repeated_transactions/repeated_sales.parquet - Repeat sales
#   - data/processed/repeated_transactions/repeated_rentals.parquet - Repeat rentals
#   - data/processed/house_price.parquet - House sales transactions
#   - data/processed/zoopla/zoopla_rentals.parquet - Rental transactions
#   - data/processed/spill_house_lookup.parquet - House-spill distance lookup
#   - data/processed/zoopla/spill_rental_lookup.parquet - Rental-spill lookup
#   - data/processed/agg_spill_stats/agg_spill_qtr.parquet - Quarterly spills
#   - data/processed/matched_events_annual_data/site_group_crosswalk.parquet -
#       Annual evidence and reporting-gap flags
#
# Outputs:
#   - output/tables/repeat_sales.tex - LaTeX regression table
#
# ==============================================================================


# ==============================================================================
# 1. Configuration
# ==============================================================================
RAD <- 1000L
SPILL_WINDOW <- 4L  # Number of quarters for rolling spill window (set to 2 or 4)
WARMUP_QUARTERS <- SPILL_WINDOW  # Quarters to drop due to rolling window
WINDOW_WEEKS <- 13 * SPILL_WINDOW
DEPRECIATION_RATE <- 0.01  # 1% annual depreciation rate (UK literature)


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
  "data.table",
  "dplyr",
  "fixest",
  "here",
  "modelsummary",
  "rio",
  "tibble"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(data.table)
  library(dplyr)
})

# Shared table formatting helpers
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
source(here::here("scripts", "R", "utils", "site_group_utils.R"))


# ==============================================================================
# 3. Setup
# ==============================================================================
output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}


# ==============================================================================
# 4. Data Preparation
# ==============================================================================

# 4.1 Load repeat sales with transaction details -------------------------------
cat("Loading repeat sales data...\n")

repeat_ids <- rio::import(

  here::here("data", "processed", "repeated_transactions", "repeated_sales.parquet"),
  trust = TRUE
)

house_prices <- rio::import(
  here::here("data", "processed", "house_price.parquet"),
  trust = TRUE
) |>
  select(house_id, price, date_of_transfer, qtr_id, latitude, longitude)

# Join and filter to repeat sales only (repeat_id appears 2+ times)
repeat_sales <- repeat_ids |>
  inner_join(house_prices, by = "house_id") |>
  group_by(repeat_id) |>
  filter(n() > 1) |>
  ungroup()

cat(sprintf("  Found %d transactions from %d repeat-sale properties\n",
            nrow(repeat_sales), n_distinct(repeat_sales$repeat_id)))

# 4.2 Load repeat rentals with transaction details -----------------------------
cat("Loading repeat rentals data...\n")

repeat_rental_ids <- rio::import(
  here::here("data", "processed", "repeated_transactions", "repeated_rentals.parquet"),
  trust = TRUE
)

rental_prices <- rio::import(
  here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
  trust = TRUE
) |>
  select(rental_id, listing_price, rented_est, qtr_id, latitude, longitude)

# Join and filter to repeat rentals only (repeat_id appears 2+ times)
repeat_rentals <- repeat_rental_ids |>
  inner_join(rental_prices, by = "rental_id") |>
  group_by(repeat_id) |>
  filter(n() > 1) |>
  ungroup()

cat(sprintf("  Found %d transactions from %d repeat-rental properties\n",
            nrow(repeat_rentals), n_distinct(repeat_rentals$repeat_id)))

# 4.3 Link to nearby canonical Site Groups (1km) -------------------------------
cat("Loading spill-house lookup...\n")

spill_lookup <- rio::import(
  here::here("data", "processed", "spill_house_lookup.parquet"),
  trust = TRUE
) |>
  filter(distance_m <= RAD) |>
  transmute(house_id, site_group_id = site_id, distance_m) |>
  distinct()

cat(sprintf("  Found %d house-Site Group pairs within %dm\n", nrow(spill_lookup), RAD))

cat("Loading spill-rental lookup...\n")

spill_rental_lookup <- rio::import(
  here::here("data", "processed", "zoopla", "spill_rental_lookup.parquet"),
  trust = TRUE
) |>
  filter(distance_m <= RAD) |>
  transmute(rental_id, site_group_id = site_id, distance_m) |>
  distinct()

cat(sprintf("  Found %d rental-Site Group pairs within %dm\n", nrow(spill_rental_lookup), RAD))

# 4.4 Compute 4-quarter rolling canonical exposure -----------------------------
cat("Computing 4-quarter rolling spill exposure...\n")

gap_site_ids <- load_reporting_gap_site_groups(
  here::here(
    "data", "processed", "matched_events_annual_data",
    "site_group_crosswalk.parquet"
  )
)

cat(sprintf(
  "  Excluding %d Site Groups with an annual_returns_na_then_absent reporting gap\n",
  length(gap_site_ids)
))

agg_spill <- rio::import(
  here::here("data", "processed", "agg_spill_stats", "agg_spill_qtr.parquet"),
  trust = TRUE
) |>
  transmute(
    site_group_id = site_id,
    qtr_id,
    annual_status,
    spill_count_qt,
    spill_hrs_qt
  ) |>
  mutate(
    evidence_complete = !is.na(annual_status) &
      annual_status %in% c("reported_zero", "reported_positive") &
      is.finite(spill_count_qt) & is.finite(spill_hrs_qt),
    spill_count_qt = if_else(evidence_complete, spill_count_qt, NA_real_),
    spill_hrs_qt = if_else(evidence_complete, spill_hrs_qt, NA_real_),
    reporting_gap = site_group_id %in% gap_site_ids,
    spill_count_qt = if_else(reporting_gap, NA_real_, spill_count_qt),
    spill_hrs_qt = if_else(reporting_gap, NA_real_, spill_hrs_qt)
  )

# Convert to data.table for frollsum
agg_spill_dt <- as.data.table(agg_spill)
setorder(agg_spill_dt, site_group_id, qtr_id)

# Compute rolling sum, then lag by 1 (previous quarters)
agg_spill_dt[, `:=`(
  spill_count_roll_raw = frollsum(spill_count_qt, n = SPILL_WINDOW, align = "right"),
  spill_hrs_roll_raw = frollsum(spill_hrs_qt, n = SPILL_WINDOW, align = "right")
), by = site_group_id]

agg_spill_dt[, `:=`(
  spill_count_roll = shift(spill_count_roll_raw, n = 1, type = "lag"),
  spill_hrs_roll = shift(spill_hrs_roll_raw, n = 1, type = "lag")
), by = site_group_id]

# Keep only necessary columns
agg_spill_clean <- agg_spill_dt[, .(
  site_group_id, qtr_id, spill_count_roll, spill_hrs_roll
)]

cat(sprintf("  Computed rolling exposure for %d Site Group-quarter observations\n",
            nrow(agg_spill_clean)))

# 4.5 Join and aggregate to house-transaction level ----------------------------
cat("Building panel dataset...\n")

# Join with the canonical Site Group lookup and rolling exposure
dat_panel <- repeat_sales |>
  inner_join(spill_lookup, by = "house_id", relationship = "many-to-many") |>
  inner_join(agg_spill_clean, by = c("site_group_id", "qtr_id")) |>
  group_by(house_id, repeat_id, date_of_transfer, qtr_id, price, latitude, longitude) |>
  summarise(
    # A missing Site Group-quarter is unknown evidence, not zero exposure.
    spill_count_roll = sum(spill_count_roll),
    spill_hrs_roll = sum(spill_hrs_roll),
    .groups = "drop"
  ) |>
  # Filter out warmup quarters (incomplete rolling window)
  filter(qtr_id > WARMUP_QUARTERS)

cat(sprintf("  Final panel: %d transactions from %d properties\n",
            nrow(dat_panel), n_distinct(dat_panel$repeat_id)))

# 4.6 Build rental panel -------------------------------------------------------
cat("Building rental panel dataset...\n")

# Join with spill lookup and aggregated spills
dat_panel_rental <- repeat_rentals |>
  inner_join(spill_rental_lookup, by = "rental_id", relationship = "many-to-many") |>
  inner_join(agg_spill_clean, by = c("site_group_id", "qtr_id")) |>
  group_by(rental_id, repeat_id, rented_est, qtr_id, listing_price, latitude, longitude) |>
  summarise(
    # A missing Site Group-quarter is unknown evidence, not zero exposure.
    spill_count_roll = sum(spill_count_roll),
    spill_hrs_roll = sum(spill_hrs_roll),
    .groups = "drop"
  ) |>
  # Filter out warmup quarters (incomplete rolling window)
  filter(qtr_id > WARMUP_QUARTERS)

cat(sprintf("  Final rental panel: %d transactions from %d properties\n",
            nrow(dat_panel_rental), n_distinct(dat_panel_rental$repeat_id)))

# ==============================================================================
# 4.7 Build Consecutive Sale Pairs (Palmquist 1982)
# ==============================================================================
cat("\nBuilding consecutive sale pairs...\n")

# Order by property and time, compute consecutive pairs
repeat_pairs <- dat_panel |>
  arrange(repeat_id, date_of_transfer, house_id) |>
  group_by(repeat_id) |>
  mutate(
    # Lagged values from previous sale
    lag_price = lag(price),
    lag_qtr_id = lag(qtr_id),
    lag_spill_count_roll = lag(spill_count_roll),
    lag_spill_hrs_roll = lag(spill_hrs_roll)
  ) |>
  filter(!is.na(lag_price), qtr_id != lag_qtr_id) |>  # Keep only pairs (drops first sale)
  ungroup()

cat(sprintf("  Created %d consecutive sale pairs from %d properties\n",
            nrow(repeat_pairs), n_distinct(repeat_pairs$repeat_id)))

# ==============================================================================
# 4.8 Compute Depreciation-Adjusted Log Price Ratio
# ==============================================================================
# From Palmquist Eq. (4): r = ln(P_t'/P_t) + δ(A_t' - A_t)
# where δ is the depreciation rate and A is age

repeat_pairs <- repeat_pairs |>
  mutate(
    # Time between sales in years
    years_between = (qtr_id - lag_qtr_id) / 4,

    # Log price ratio
    log_price_ratio = log(price) - log(lag_price),

    # Depreciation-adjusted ratio (Palmquist's r)
    r = log_price_ratio + DEPRECIATION_RATE * years_between
  )

# ==============================================================================
# 4.9 Compute First-Differenced Treatment (Change in Spill Exposure)
# ==============================================================================
# From Palmquist Eq. (5): Treatment is N_itt' = (N_t' - N_t)

repeat_pairs <- repeat_pairs |>
  mutate(
    delta_spill_count = (spill_count_roll - lag_spill_count_roll) / WINDOW_WEEKS,
    delta_spill_hrs = (spill_hrs_roll - lag_spill_hrs_roll) / WINDOW_WEEKS
  ) |>
  filter(
    !is.na(r),
    !is.na(delta_spill_count),
    !is.na(delta_spill_hrs),
    !is.na(latitude),
    !is.na(longitude)
  )

# ==============================================================================
# 4.10 Build Consecutive Rental Pairs (Palmquist 1982)
# ==============================================================================
cat("\nBuilding consecutive rental pairs...\n")

# Order by property and time, compute consecutive pairs
repeat_rental_pairs <- dat_panel_rental |>
  arrange(repeat_id, rented_est, rental_id) |>
  group_by(repeat_id) |>
  mutate(
    # Lagged values from previous rental
    lag_price = lag(listing_price),
    lag_qtr_id = lag(qtr_id),
    lag_spill_count_roll = lag(spill_count_roll),
    lag_spill_hrs_roll = lag(spill_hrs_roll)
  ) |>
  filter(!is.na(lag_price), qtr_id != lag_qtr_id) |>  # Keep only pairs (drops first rental)
  ungroup()

cat(sprintf("  Created %d consecutive rental pairs from %d properties\n",
            nrow(repeat_rental_pairs), n_distinct(repeat_rental_pairs$repeat_id)))

# Compute depreciation-adjusted log rent ratio
repeat_rental_pairs <- repeat_rental_pairs |>
  mutate(
    # Time between rentals in years
    years_between = (qtr_id - lag_qtr_id) / 4,

    # Log rent ratio
    log_price_ratio = log(listing_price) - log(lag_price),

    # Depreciation-adjusted ratio (Palmquist's r)
    r = log_price_ratio + DEPRECIATION_RATE * years_between
  )

# Compute first-differenced treatment
repeat_rental_pairs <- repeat_rental_pairs |>
  mutate(
    delta_spill_count = (spill_count_roll - lag_spill_count_roll) / WINDOW_WEEKS,
    delta_spill_hrs = (spill_hrs_roll - lag_spill_hrs_roll) / WINDOW_WEEKS
  ) |>
  filter(
    !is.na(r),
    !is.na(delta_spill_count),
    !is.na(delta_spill_hrs),
    !is.na(latitude),
    !is.na(longitude)
  )

# ==============================================================================
# 5. Regressions (Palmquist 1982 Specification)
# ==============================================================================
cat("\nEstimating Palmquist (1982) regression models...\n")

# ==============================================================================
# Construct BMN Time Dummies (Palmquist 1982, Eq. 5-6)
# ==============================================================================
# Each row has -1 for initial sale quarter, +1 for final sale quarter, 0 elsewhere
# This is the Bailey-Muth-Nourse approach used by Palmquist

# Get all unique quarters and set reference (earliest quarter omitted)
all_qtrs <- sort(unique(c(repeat_pairs$qtr_id, repeat_pairs$lag_qtr_id)))
ref_qtr <- all_qtrs[1]
cat(sprintf("  Reference quarter (omitted): %d\n", ref_qtr))
cat(sprintf("  Total time dummies: %d\n", length(all_qtrs) - 1))

# Create BMN time dummy columns (+1 for final sale, -1 for initial sale)
for (q in all_qtrs[-1]) {
  col_name <- paste0("time_", q)
  repeat_pairs[[col_name]] <- case_when(
    repeat_pairs$qtr_id == q ~ 1L,       # +1 for final sale in this quarter
    repeat_pairs$lag_qtr_id == q ~ -1L,  # -1 for initial sale in this quarter
    TRUE ~ 0L
  )
}

# Build formula with time dummies
time_vars <- paste0("time_", all_qtrs[-1])
time_formula <- paste(time_vars, collapse = " + ")

# Model 1: Spill count with BMN time dummies
# Note: conley() auto-detects lat/lon from columns named latitude/longitude
model_count <- fixest::feols(
  as.formula(paste("r ~ delta_spill_count +", time_formula)),
  data = repeat_pairs,
  vcov = spatial_vcov()
)

# Model 2: Spill hours with BMN time dummies
model_hrs <- fixest::feols(
  as.formula(paste("r ~ delta_spill_hrs +", time_formula)),
  data = repeat_pairs,
  vcov = spatial_vcov()
)

cat("  Sales models estimated successfully\n")

# ==============================================================================
# Construct BMN Time Dummies for Rentals
# ==============================================================================
cat("\nConstructing BMN time dummies for rentals...\n")

# Get all unique quarters for rentals and set reference
all_qtrs_rental <- sort(unique(c(repeat_rental_pairs$qtr_id, repeat_rental_pairs$lag_qtr_id)))
ref_qtr_rental <- all_qtrs_rental[1]
cat(sprintf("  Reference quarter for rentals (omitted): %d\n", ref_qtr_rental))
cat(sprintf("  Total time dummies for rentals: %d\n", length(all_qtrs_rental) - 1))

# Create BMN time dummy columns for rentals
for (q in all_qtrs_rental[-1]) {
  col_name <- paste0("time_", q)
  repeat_rental_pairs[[col_name]] <- case_when(
    repeat_rental_pairs$qtr_id == q ~ 1L,
    repeat_rental_pairs$lag_qtr_id == q ~ -1L,
    TRUE ~ 0L
  )
}

# Build formula with time dummies for rentals
time_vars_rental <- paste0("time_", all_qtrs_rental[-1])
time_formula_rental <- paste(time_vars_rental, collapse = " + ")

# Model 3: Rental spill count with BMN time dummies
model_rent_count <- fixest::feols(
  as.formula(paste("r ~ delta_spill_count +", time_formula_rental)),
  data = repeat_rental_pairs,
  vcov = spatial_vcov()
)

# Model 4: Rental spill hours with BMN time dummies
model_rent_hrs <- fixest::feols(
  as.formula(paste("r ~ delta_spill_hrs +", time_formula_rental)),
  data = repeat_rental_pairs,
  vcov = spatial_vcov()
)

cat("  Rental models estimated successfully\n")

# ==============================================================================
# 6. Export Tables
# ==============================================================================
cat("\nExporting regression table...\n")

# Coefficient labels (dynamic based on SPILL_WINDOW)
coef_labels <- c(
  "delta_spill_count" = sprintf("$\\Delta$ Spills per week (%dQ avg.)", SPILL_WINDOW),
  "delta_spill_hrs" = sprintf("$\\Delta$ Spill hours per week (%dQ avg.)", SPILL_WINDOW)
)

# Goodness of fit map
gof_map <- tibble::tribble(
  ~raw, ~clean, ~fmt,
  "nobs", "Observations", 0,
  "adj.r.squared", "Adj. R-squared", 3
)

# Add rows for fixed effects and parameters
add_rows <- tibble::tribble(
  ~term, ~`(1)`, ~`(2)`, ~`(3)`, ~`(4)`,
  "Time FE (BMN)", "Yes", "Yes", "Yes", "Yes"
)
attr(add_rows, "position") <- "coef_end"

# Notes
custom_notes <- paste0(
  "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents repeat-transaction estimates of the effect of changes in sewage spill exposure on property values, following Palmquist (1982). The sample includes properties within 1km of a storm overflow in England that have at least two transactions during 2022--2024 (sales) / 2022--2023 (rentals). The dependent variable is the depreciation-adjusted change in log transaction price for sales (columns 1--2) or in log weekly asking rent for rentals (columns 3--4) between consecutive transactions, assuming 1\\\\% annual depreciation. Spill exposure is measured as the change in average weekly spill events (12/24 count) or average weekly spill hours recorded across all storm overflows within 1km during the four quarters preceding each transaction. Pairs of transactions are excluded where any storm overflow within 1km of the property has an incomplete spill record in the four quarters before either transaction, or stopped reporting and later left the register. Pairs with both transactions in the same quarter are also excluded. Time fixed effects are implemented using Bailey--Muth--Nourse (BMN) dummies, which take value $+1$ for the final transaction quarter and $-1$ for the initial transaction quarter. All regressions include a constant. No additional covariates are included. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
)

# Structure models into panels
panels <- list(
  "House Sales" = list(
    "(1)" = model_count,
    "(2)" = model_hrs
  ),
  "House Rentals" = list(
    "(3)" = model_rent_count,
    "(4)" = model_rent_hrs
  )
)

# Generate table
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
  add_rows = add_rows,
  notes = " ",
  title = "Effect of Sewage Spills on Property Values: Palmquist (1982) Repeat Transactions"
)

table_latex <- fit_tblr_latex(
  table_latex,
  label = "tbl:repeat-sales",
  notes = custom_notes,
  width = "0.9\\linewidth"
)

# Write to file
output_path <- file.path(output_dir, "repeat_sales.tex")
writeLines(table_latex, output_path)

cat(sprintf("LaTeX table exported to: %s\n", output_path))
cat("\nScript completed successfully.\n")
