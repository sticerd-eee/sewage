# ==============================================================================
# Twelve-Month Prior-to-Sale Exposure Builder
# ==============================================================================
#
# Purpose: Measure exposure over the last 365 days before each sale.
#          Report pairs and totals only for radii with a Site Group.
#
# Author: Jacopo Olivieri
# Date: 2026-11-19
#
# Inputs:
#   - data/processed/transactions/sales.parquet
#   - data/processed/proximity/sales_site_group_pairs_within_10km.parquet
#   - data/processed/spills/matched_events/spill_events_matched.parquet
#   - data/processed/spills/matched_events/site_group_crosswalk.parquet
#
# Outputs:
#   - data/processed/analysis_datasets/cross_section/sales/prior_12_months_to_sale/
#   - data/processed/analysis_datasets/cross_section/sales/prior_12_months_to_sale_site_group_pairs/
#   - output/log/cross_section_prior_12m_to_sale.log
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

LOG_FILE <- here::here("output", "log", "cross_section_prior_12m_to_sale.log")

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
source(
  here::here("scripts", "R", "utils", "fixed_window_exposure_utils.R"),
  local = TRUE
)

CONFIG <- list(
  market = "sale",
  processed_dir = here::here("data", "processed"),
  output_path = here::here(
    "data", "processed", "analysis_datasets", "cross_section", "sales", "prior_12_months_to_sale"
  ),
  site_output_path = here::here(
    "data", "processed", "analysis_datasets", "cross_section",
    "sales", "prior_12_months_to_sale_site_group_pairs"
  ),
  radius_thresholds = c(250, 500, 1000),
  base_year = 2021,
  # Truncate the window at 1 January 2021 and require at least 30 complete days.
  window_start = as.POSIXct("2021-01-01 00:00:00", tz = "UTC"),
  window_days = 365L,
  chunk_size = 50000,
  site_group_crosswalk_path = here::here(
    "data", "processed", "spills",
    "matched_events", "site_group_crosswalk.parquet"
  ),
  log_file = LOG_FILE
)

main <- function() {
  setup_logging(log_file = LOG_FILE, console = interactive(), threshold = "DEBUG")
  logger::log_info("Logging to {LOG_FILE}")
  logger::log_info("Script started at {Sys.time()}")
  build_fixed_window_exposure(CONFIG)
  logger::log_info("Script completed successfully: {CONFIG$output_path}")
}

if (sys.nframe() == 0) main()
