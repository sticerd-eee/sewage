# ==============================================================================
# Sewage Data Load
# ==============================================================================
#
# Purpose: Load and assemble panel datasets for sewage spill analysis. Creates
#          general panel (house-level) and within-radius panel (site-level)
#          datasets for both sales and rental transactions.
#
# Author: Jacopo Olivieri
# Date: 2025-10-02
#
# Inputs:
#   - data/processed/transactions/sales.parquet - House sales transactions
#   - data/processed/transactions/rentals.parquet - Rental transactions
#   - data/processed/spills/site_group_spills_quarterly_with_dry_spills.parquet - Quarterly spills
#   - data/processed/spills/site_group_spills_monthly_with_dry_spills.parquet - Monthly spills
#   - data/processed/analysis_datasets/panels/sales_proximity_quarterly/ - General panel (Arrow dataset)
#   - data/processed/analysis_datasets/panels/rentals_proximity_quarterly/ - General panel (Arrow dataset)
#   - data/processed/analysis_datasets/panels/sales_site_group_within_radius/ - Within panel (Arrow dataset)
#   - data/processed/analysis_datasets/panels/rentals_site_group_within_radius/ - Within panel (Arrow dataset)
#
# Outputs:
#   - dat_sales: General panel sales data (in memory)
#   - dat_rent: General panel rental data (in memory)
#   - dat_sales_within: Within-radius panel sales data (in memory)
#   - dat_rent_within: Within-radius panel rental data (in memory)
#
# ==============================================================================


# ==============================================================================
# 1. Package Management
# ==============================================================================

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
check_required_packages(c("arrow", "dplyr", "here", "rio"))
library(dplyr)


# ==============================================================================
# 2. Define Data Paths
# ==============================================================================

## House Prices
path_sales <- here::here("data", "processed", "transactions", "sales.parquet")
path_rent <- here::here("data", "processed", "transactions", "rentals.parquet")

## Sewage Spills

### Aggregated Sewage Spills
path_spill_qtr <- here::here(
  "data",
  "processed",
  "spills",
  "site_group_spills_quarterly_with_dry_spills.parquet"
)
path_spill_mo <- here::here(
  "data",
  "processed",
  "spills",
  "site_group_spills_monthly_with_dry_spills.parquet"
)

### Aggregated Sewage Spill Statistics
path_spill_stats_qtr <- here::here(
  "data",
  "processed",
  "spills",
  "site_group_spills_quarterly_with_thresholds.parquet"
)
path_spill_stats_mo <- here::here(
  "data",
  "processed",
  "spills",
  "site_group_spills_monthly_with_thresholds.parquet"
)

## Panel Data

### General
path_general_panel_rental <- here::here(
  "data",
  "processed",
  "analysis_datasets",
  "panels", "rentals_proximity_quarterly"
)
path_general_panel_sales <- here::here(
  "data",
  "processed",
  "analysis_datasets",
  "panels", "sales_proximity_quarterly"
)

### Within Radius
path_within_panel_rental <- here::here(
  "data",
  "processed",
  "analysis_datasets",
  "panels", "rentals_site_group_within_radius"
)
path_within_panel_sales <- here::here(
  "data",
  "processed",
  "analysis_datasets",
  "panels", "sales_site_group_within_radius"
)


# ==============================================================================
# 3. General Panel Data Load
# ==============================================================================
# Panel unit: house; observation unit: house transaction

## Define radius
rad <- 250L # 500, 1000

# 3.1 General Panel - Sales ------------------------------------------------

## Load sales data
gen_panel_sales <- arrow::open_dataset(path_general_panel_sales) |>
  filter(radius == rad) |>
  collect()
sales <- rio::import(path_sales, trust = TRUE)

## Load sewage spills
spills <- rio::import(path_spill_qtr, trust = TRUE)

## Assemble sales data
dat_sales <- gen_panel_sales |>
  left_join(sales, by = join_by(house_id, qtr_id)) |>
  left_join(spills, by = join_by(site_id, qtr_id))


# 3.2 General Panel - Rental -----------------------------------------------

## Load rent data
gen_panel_rent <- arrow::open_dataset(path_general_panel_rental) |>
  filter(radius == rad) |>
  collect()
rent <- rio::import(path_rent, trust = TRUE)

## Assemble rent data
dat_rent <- gen_panel_rent |>
  left_join(rent, by = join_by(rental_id, qtr_id)) |>
  left_join(spills, by = join_by(site_id, qtr_id))


# ==============================================================================
# 4. Within Panel Data Load
# ==============================================================================
# Panel unit: spill site; observation unit: house transaction

# 4.1 Within Panel - Sales -------------------------------------------------

## Define time period
period <- "quarterly" #monthly

## Load sales data
within_panel_sales <- arrow::open_dataset(path_within_panel_sales) |>
  filter(radius == rad, period_type == period) |>
  select(-month_id) |>
  collect()

## Assemble sales data
dat_sales_within <- within_panel_sales |>
  left_join(sales, by = join_by(house_id, qtr_id)) |> #month_id
  left_join(spills, by = join_by(site_id, qtr_id)) #month_id


# 4.2 Within Panel - Rental ------------------------------------------------

## Load rent data
within_panel_rent <- arrow::open_dataset(path_within_panel_rental) |>
  filter(radius == rad, period_type == period) |>
  select(-month_id) |>
  collect()

## Assemble rent data
dat_rent_within <- within_panel_rent |>
  left_join(rent, by = join_by(rental_id, qtr_id)) |> #month_id
  left_join(spills, by = join_by(site_id, qtr_id)) #month_id
