# ==============================================================================
# Rental Spill Measures by Transaction and Site Group
# ==============================================================================
#
# Purpose: Measure spills before the estimated rental date (rented_est)
#          for each Site Group within the largest radius. Store one row
#          per pair with its distance, spill counts, hours, and four flags
#          describing the available evidence.
#
#          A measured zero can reflect either no spills or missing records.
#          Keep the flags alongside the unmasked counts and hours so the
#          two cases can be distinguished. The radius and pair builders
#          compute the same measures in memory for each chunk and use
#          the flags to decide when to report missing exposure.
#
# Author: Jacopo Olivieri
# Date: 2026-08-18
#
# Inputs:
#   - data/processed/transactions/rentals.parquet
#   - data/processed/proximity/rentals_site_group_pairs_within_10km.parquet
#   - data/processed/spills/matched_events/spill_events_matched.parquet
#   - data/processed/spills/matched_events/site_group_crosswalk.parquet
#
# Outputs:
#   - data/processed/analysis_datasets/rental_site_spills/
#   - output/log/rental_site_spills.log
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

LOG_FILE <- here::here("output", "log", "rental_site_spills.log")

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
  grain = "measurement",
  processed_dir = here::here("data", "processed"),
  output_path = here::here(
    "data", "processed", "analysis_datasets", "rental_site_spills"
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
  prior_exposure_load_data(
    CONFIG, CONFIG$market, CONFIG$grain,
    prior_exposure_measurement_contract(CONFIG$market)
  )
}

build_measurement_table <- function(data) {
  prior_exposure_stream(
    data, CONFIG$output_path,
    profile = prior_exposure_measurement_stream_profile()
  )
}

main <- function() {
  initialise_logging()
  data <- load_data()
  build_measurement_table(data)
  logger::log_info("Script completed successfully: {CONFIG$output_path}")
}

if (sys.nframe() == 0) main()
