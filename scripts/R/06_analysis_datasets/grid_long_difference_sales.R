# ==============================================================================
# Long-Difference Grid Builder (Sales)
# ==============================================================================
#
# Purpose: What are the average sale price and nearby sewage spill exposure in
#          each 250m x 250m grid cell and year?
#
# Author: Jacopo Olivieri
# Date: 2026-01-05
#
# Inputs:
#   - data/processed/house_price.parquet
#   - data/processed/spill_house_lookup.parquet
#   - data/processed/agg_spill_stats/agg_spill_yr.parquet
#   - data/processed/matched_events_annual_data/site_group_crosswalk.parquet
#
# Outputs:
#   - data/processed/long_difference/long_diff_grid_house_sales/
#   - output/log/long_difference_grid.log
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

# Precaution for data.table joins on data read from parquet. It does not protect
# open_dataset() reads. See
# docs/solutions/logic-errors/arrow-altrep-data-table-join-nondeterminism.md
options(arrow.use_altrep = FALSE)

source(here::here("scripts", "R", "utils", "site_group_utils.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "grid_long_difference_utils.R"), local = TRUE)


# ==============================================================================
# 2. Nearby Overflow Lookup
# ==============================================================================

#' Load the house-site lookup within a radius without materialising all rows
#' @param path Path to the spill lookup parquet dataset
#' @param radius_m Maximum house-site distance in metres
#' @param open_dataset_fn Injectable Arrow dataset opener for contract tests
#' @param collect_fn Injectable collector for contract tests
#' @return data.table with house_id, site_id, and distance_m
load_spill_lookup_within_radius <- function(
  path,
  radius_m,
  open_dataset_fn = arrow::open_dataset,
  collect_fn = dplyr::collect
) {
  lookup_query <- open_dataset_fn(path) |>
    dplyr::select(house_id, site_id, distance_m) |>
    dplyr::filter(distance_m <= radius_m)

  # Without as.data.frame(), data.table joins on data collected from
  # open_dataset() can silently drop rows (see the note in Setup).
  collect_fn(lookup_query) |>
    as.data.frame() |>
    as.data.table()
}


# ==============================================================================
# 3. Configuration
# ==============================================================================

CONFIG <- list(
  # Input paths
  transaction_path = here::here("data", "processed", "house_price.parquet"),
  spill_lookup_path = here::here("data", "processed", "spill_house_lookup.parquet"),
  agg_spill_yr_path = here::here("data", "processed", "agg_spill_stats", "agg_spill_yr.parquet"),
  site_group_crosswalk_path = here::here(
    "data", "processed", "matched_events_annual_data",
    "site_group_crosswalk.parquet"
  ),

  # Output paths
  output_dir = here::here(
    "data", "processed", "long_difference", "long_diff_grid_house_sales"
  ),
  log_path = here::here("output", "log", "long_difference_grid.log"),

  # Parameters
  grid_size = 250L,
  radius_thresholds = c(250L, 500L, 1000L),
  years = 2021L:2024L,

  # Market columns
  id_col = "house_id",
  date_col = "date_of_transfer",
  price_col = "price",
  has_new_build_and_tenure = TRUE,
  load_spill_lookup = load_spill_lookup_within_radius,

  # Log labels
  unit_label = "house",
  record_label = "house price",
  transaction_label = "transactions",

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
