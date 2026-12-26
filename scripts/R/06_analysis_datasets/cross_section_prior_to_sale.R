# ==============================================================================
# Prior-to-Sale Radius Exposure Builder
# ==============================================================================
#
# Purpose: Sum spill counts and hours from 1 January 2021 up to each
#          eligible sale. Keep one row per transaction and radius,
#          with zero exposure where there are no nearby Site Groups.
#
#          Set totals to NA if any group lacks an annual return, has missing
#          reported figures, or reports spills without matched events in a
#          year in the window. has_missing_site flags only absent returns.
#
# Author: Jacopo Olivieri
# Date: 2025-12-18
# Date Modified: 2026-08-18
#
# Inputs:
#   - data/processed/transactions/sales.parquet
#   - data/processed/proximity/sales_site_group_pairs_within_10km.parquet
#   - data/processed/spills/matched_events/spill_events_matched.parquet
#   - data/processed/spills/matched_events/site_group_crosswalk.parquet
#
# Outputs:
#   - data/processed/analysis_datasets/cross_section/sales/prior_to_sale/
#   - output/log/cross_section_prior_to_sale.log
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
  "data.table",
  "dplyr",
  "here",
  "logger",
  "lubridate",
  "tibble",
  "tidyr"
)

LOG_FILE <- here::here("output", "log", "cross_section_prior_to_sale.log")

check_required_packages(REQUIRED_PACKAGES)

source(
  here::here("scripts", "R", "utils", "spill_aggregation_utils.R"),
  local = TRUE
)
source(
  here::here("scripts", "R", "utils", "site_group_utils.R"),
  local = TRUE
)
source(
  here::here("scripts", "R", "utils", "dataset_publication_utils.R"),
  local = TRUE
)
source(
  here::here("scripts", "R", "utils", "prior_exposure_utils.R"),
  local = TRUE
)

CONFIG <- list(
  market = "sale",
  grain = "radius",
  processed_dir = here::here("data", "processed"),
  output_path = here::here(
    "data", "processed", "analysis_datasets", "cross_section", "sales", "prior_to_sale"
  ),
  radius_thresholds = c(250, 500, 1000),
  base_year = 2021,
  window_start = as.POSIXct("2021-01-01 00:00:00", tz = "UTC"),
  chunk_size = 100000,
  site_group_crosswalk_path = here::here(
    "data", "processed", "spills",
    "matched_events", "site_group_crosswalk.parquet"
  ),
  log_file = LOG_FILE
)

initialise_logging <- function() {
  setup_logging(log_file = LOG_FILE, console = interactive(), threshold = "DEBUG")
  logger::log_info("Logging to {LOG_FILE}")
  logger::log_info("Script started at {Sys.time()}")
}

load_data <- function() {
  prior_exposure_load_data(CONFIG, CONFIG$market, CONFIG$grain)
}

create_joined_events <- function(house_ids, data) {
  prior_exposure_join_events(house_ids, data)
}

get_house_metadata <- function(house_dt) {
  house_dt[, .(house_id, price, n_days_in_window)]
}

process_chunk <- function(house_ids, data) {
  prior_exposure_process_chunk(house_ids, data)
}

create_prior_to_sale_db <- function(data) {
  prior_exposure_stream(data, CONFIG$output_path)
}

main <- function() {
  initialise_logging()
  data <- load_data()
  create_prior_to_sale_db(data)
  logger::log_info("Script completed successfully: {CONFIG$output_path}")
}

if (sys.nframe() == 0) main()
