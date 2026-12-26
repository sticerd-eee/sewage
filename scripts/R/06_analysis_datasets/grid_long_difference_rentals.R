# ==============================================================================
# Long-Difference Grid Builder (Rentals)
# ==============================================================================
#
# Purpose: Summarise log asking rents and mean spill exposure by
#          250 m grid cell, year, and radius.
#
# Author: Jacopo Olivieri
# Date: 2026-01-05
#
# Inputs:
#   - data/processed/transactions/rentals.parquet
#   - data/processed/proximity/rentals_site_group_pairs_within_10km.parquet
#   - data/processed/spills/site_group_spills_yearly.parquet
#   - data/processed/spills/matched_events/site_group_crosswalk.parquet
#
# Outputs:
#   - data/processed/analysis_datasets/long_difference/rentals_grid_yearly/
#   - output/log/long_difference_grid_rentals.log
#
# ==============================================================================


# ==============================================================================
# 1. Setup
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
  "data.table",
  "dplyr",
  "here",
  "logger",
  "lubridate",
  "rio",
  "sf"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(data.table)
  library(logger)
})

# Precaution for data.table joins on data read from parquet. See
# docs/solutions/logic-errors/arrow-altrep-data-table-join-nondeterminism.md
options(arrow.use_altrep = FALSE)

source(here::here("scripts", "R", "utils", "site_group_utils.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "grid_long_difference_utils.R"), local = TRUE)


# ==============================================================================
# 2. Nearby Overflow Lookup
# ==============================================================================

#' Load the rental-site lookup within a radius
#' @param path Path to the spill lookup parquet dataset
#' @param radius_m Maximum rental-site distance in metres
#' @return data.table with rental_id, site_id, and distance_m
load_spill_lookup <- function(path, radius_m) {
  spill_lookup_dt <- as.data.table(arrow::read_parquet(
    path,
    col_select = c("rental_id", "site_id", "distance_m")
  ))
  spill_lookup_dt[distance_m <= radius_m]
}


# ==============================================================================
# 3. Configuration
# ==============================================================================

CONFIG <- list(
  # Input paths
  transaction_path = here::here("data", "processed", "transactions", "rentals.parquet"),
  spill_lookup_path = here::here("data", "processed", "proximity", "rentals_site_group_pairs_within_10km.parquet"),
  agg_spill_yr_path = here::here("data", "processed", "spills", "site_group_spills_yearly.parquet"),
  site_group_crosswalk_path = here::here(
    "data", "processed", "spills",
    "matched_events", "site_group_crosswalk.parquet"
  ),

  # Output paths
  output_dir = here::here(
    "data", "processed", "analysis_datasets", "long_difference", "rentals_grid_yearly"
  ),
  log_path = here::here("output", "log", "long_difference_grid_rentals.log"),

  # Parameters
  grid_size = 250L,
  radius_thresholds = c(250L, 500L, 1000L),
  # No 2024 Zoopla data are available
  years = 2021L:2023L,

  # Market columns
  id_col = "rental_id",
  date_col = "rented_est",
  price_col = "listing_price",
  # The Zoopla data have no new-build or tenure columns
  has_new_build_and_tenure = FALSE,
  load_spill_lookup = load_spill_lookup,

  # Log labels
  unit_label = "rental",
  record_label = "rental listing",
  transaction_label = "rentals",

  # England bounding box (CRS 27700)
  bbox = list(
    xmin = 82000,
    xmax = 656000,
    ymin = 5000,
    ymax = 658000
  )
)


# ==============================================================================
# 4. Execution
# ==============================================================================

#' Main execution function
#' @return NULL
main <- function() {
  setup_grid_logging(CONFIG$log_path)
  build_grid_long_difference(CONFIG)
}


# Execute when run directly
if (sys.nframe() == 0) {
  main()
}
