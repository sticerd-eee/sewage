# ==============================================================================
# Prior Spill Exposure by Rental Listing, Site Group, and Radius
# ==============================================================================
#
# Purpose: Measure spills from 1 January 2021 up to the estimated rental
#          date (rented_est). Include each listing and Site Group pair
#          once for every radius that contains the group.
#
#          Set counts and hours to NA for absent returns, missing reported
#          figures, or reported spills without matched events.
#
# Author: Alina Zeltikova
# Date: 2026-02-05
# Date Modified: 2026-08-18
#
# Inputs:
#   - data/processed/transactions/rentals.parquet
#   - data/processed/proximity/rentals_site_group_pairs_within_10km.parquet
#   - data/processed/spills/matched_events/spill_events_matched.parquet
#   - data/processed/spills/matched_events/site_group_crosswalk.parquet
#
# Outputs:
#   - data/processed/analysis_datasets/cross_section/rentals/prior_to_rental_site_group_pairs/
#   - output/log/rental_spill_prior_to_rental.log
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

LOG_FILE <- here::here("output", "log", "rental_spill_prior_to_rental.log")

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
  market = "rental",
  grain = "site",
  processed_dir = here::here("data", "processed"),
  output_path = here::here(
    "data", "processed", "analysis_datasets", "cross_section",
    "rentals", "prior_to_rental_site_group_pairs"
  ),
  radius_thresholds = c(250, 500, 1000),
  base_year = 2021,
  window_start = as.POSIXct("2021-01-01 00:00:00", tz = "UTC"),
  chunk_size = 10000,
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

create_joined_events <- function(rental_ids, data) {
  prior_exposure_join_events(rental_ids, data)
}

get_rental_metadata <- function(rental_dt) {
  rental_dt[, .(rental_id, listing_price, n_days_in_window)]
}

process_chunk <- function(rental_ids, data) {
  prior_exposure_process_chunk(rental_ids, data)
}

create_prior_to_rental_db <- function(data) {
  prior_exposure_stream(data, CONFIG$output_path)
}

main <- function() {
  initialise_logging()
  data <- load_data()
  create_prior_to_rental_db(data)
  logger::log_info("Script completed successfully: {CONFIG$output_path}")
}

if (sys.nframe() == 0) main()
