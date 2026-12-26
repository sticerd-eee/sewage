################################################################################
# Project: Sewage in Our Waters
# Script: Sewage Data Load
# Date: 2025-10-02
# Author: Jacopo Olivieri
################################################################################

################################################################################
# Load Packages
################################################################################

from pyprojroot import here
import pandas as pd
import pyarrow.dataset as ds


################################################################################
# Define Data Paths
################################################################################

## House Prices
path_sales = here("data/processed/transactions/sales.parquet")
path_rent = here("data/processed/transactions/rentals.parquet")

## Sewage Spills

### Aggregated Sewage Spills
path_spill_qtr = here("data/processed/spills/site_group_spills_quarterly_with_dry_spills.parquet")
path_spill_mo = here("data/processed/spills/site_group_spills_monthly_with_dry_spills.parquet")

### Aggregated Sewage Spill Statistics
path_spill_stats_qtr = here(
    "data/processed/spills/site_group_spills_quarterly_with_thresholds.parquet"
)
path_spill_stats_mo = here("data/processed/spills/site_group_spills_monthly_with_thresholds.parquet")

## Panel Data

### General
path_general_panel_rental = here("data/processed/analysis_datasets/panels/rentals_proximity_quarterly")
path_general_panel_sales = here("data/processed/analysis_datasets/panels/sales_proximity_quarterly")

### Within Radius
path_within_panel_rental = here("data/processed/analysis_datasets/panels/rentals_site_group_within_radius")
path_within_panel_sales = here("data/processed/analysis_datasets/panels/sales_site_group_within_radius")


################################################################################
# 1. General Panel Data Load
# (panel unit: house; observation unit: house transaction)
################################################################################

## Define radius
rad = 250  # 500, 1000

# 1.1 General Panel - Sales
################################################################################

## Load sales data
gen_panel_sales = (
    ds.dataset(path_general_panel_sales, format="parquet", partitioning="hive")
    .to_table(filter=ds.field("radius") == rad)
    .to_pandas()
)
sales = pd.read_parquet(path_sales)

## Load sewage spills
spills = pd.read_parquet(path_spill_qtr)

## Assemble sales data
dat_sales = gen_panel_sales.merge(sales, on=["house_id", "qtr_id"], how="left").merge(
    spills, on=["site_id", "qtr_id"], how="left"
)


# 1.2 General Panel - Rental
################################################################################

## Load rent data
gen_panel_rent = (
    ds.dataset(path_general_panel_rental, format="parquet", partitioning="hive")
    .to_table(filter=ds.field("radius") == rad)
    .to_pandas()
)
rent = pd.read_parquet(path_rent)

## Assemble rent data
dat_rent = gen_panel_rent.merge(rent, on=["rental_id", "qtr_id"], how="left").merge(
    spills, on=["site_id", "qtr_id"], how="left"
)


################################################################################
# 2. Within Panel Data Load
# (panel unit: spill site; observation unit: house transaction)
################################################################################

# 2.1 Within Panel - Sales
################################################################################

## Define time period
period = "quarterly"  # monthly

## Load sales data
within_panel_sales = (
    ds.dataset(path_within_panel_sales, format="parquet", partitioning="hive")
    .to_table(filter=(ds.field("radius") == rad) & (ds.field("period_type") == period))
    .to_pandas()
    .drop(columns=["month_id"])  # qtr_id
)

## Assemble sales data
dat_sales_within = within_panel_sales.merge(
    sales, on=["house_id", "qtr_id"], how="left"
).merge(spills, on=["site_id", "qtr_id"], how="left")  # month_id


# 2.2 Within Panel - Rental
################################################################################

## Load rent data
within_panel_rent = (
    ds.dataset(path_within_panel_rental, format="parquet", partitioning="hive")
    .to_table(filter=(ds.field("radius") == rad) & (ds.field("period_type") == period))
    .to_pandas()
    .drop(columns=["month_id"])  # qtr_id
)

## Assemble rent data
dat_rent_within = within_panel_rent.merge(
    rent, on=["rental_id", "qtr_id"], how="left"
).merge(spills, on=["site_id", "qtr_id"], how="left")  # month_id
