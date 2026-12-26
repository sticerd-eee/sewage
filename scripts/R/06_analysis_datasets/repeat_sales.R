# ==============================================================================
# Repeat Sales Mapping
# ==============================================================================
#
# Purpose: Group sales at the same address over 1995–2024.
#          Identify repeats and separate same-day conflicts for review.
#
# Author: Jacopo Olivieri
# Date: 2026-08-14
# Date Modified: 2026-09-20
#
# Inputs:
#   - data/processed/transactions/sales_long_run.parquet (1995–2024)
#
# Outputs:
#   - data/processed/analysis_datasets/repeat_transactions/sales_repeat_mapping.parquet
#   - data/processed/analysis_datasets/repeat_transactions/sales_repeat_large_groups.parquet
#   - data/processed/analysis_datasets/repeat_transactions/sales_repeat_price_ratios.parquet
#   - data/processed/analysis_datasets/repeat_transactions/sales_repeat_same_day.parquet
#   - output/log/repeat_sales.log
#
# Notes:
#   - repeat_count describes the full 1995–2024 window.
#   - Window-restricted consumers must regroup after filtering.
#   - `main(repeat_sales_config(input_path = <candidate>, publish = FALSE))`
#     stages a candidate mapping from a candidate history without touching the
#     canonical files; scripts/R/testing/verify_sales_profile_extension.R
#     compares and promotes the sales artifact set as one unit.
#   - Sales sharing an address and a date are data errors: every conflicting row
#     is excluded from the mapping and routed to the same-day review.
#   - Checks run before publication. The mapping and three review files then
#     replace their predecessors one by one without backups. A failure during
#     publication can leave files from different runs.
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop(
    "Package `here` is required to run this script. ",
    "Install project dependencies first with `rv sync`.",
    call. = FALSE
  )
}

source(
  here::here("scripts", "R", "utils", "script_setup.R"),
  local = TRUE
)

REQUIRED_PACKAGES <- c(
  "arrow",
  "data.table",
  "digest",
  "here",
  "logger",
  "lubridate",
  "tidyselect"
)

LOG_FILE <- here::here("output", "log", "repeat_sales.log")

check_required_packages(REQUIRED_PACKAGES)

source(
  here::here("scripts", "R", "utils", "hash_utils.R"),
  local = TRUE
)
source(
  here::here("scripts", "R", "utils", "repeat_transactions_utils.R"),
  local = TRUE
)

repeat_sales_config <- function(
  output_dir = here::here("data", "processed", "analysis_datasets", "repeat_transactions"),
  input_path = here::here("data", "processed", "transactions", "sales_long_run.parquet"),
  publish = TRUE
) {
  list(
    id_col = "house_id",
    date_col = "date_of_transfer",
    price_col = "price",
    postcode_col = "postcode",
    address_cols = c("postcode", "paon", "saon", "street"),
    primary_address_col = "paon",
    property_type_col = "property_type",
    duplicate_check_cols = character(),
    input_path = input_path,
    log_file = LOG_FILE,
    output_path = file.path(output_dir, "sales_repeat_mapping_candidate.parquet"),
    previous_manifest_path = file.path(output_dir, "sales_repeat_mapping.parquet"),
    large_group_review_path = file.path(output_dir, "sales_repeat_large_groups_candidate.parquet"),
    price_ratio_review_path = file.path(output_dir, "sales_repeat_price_ratios_candidate.parquet"),
    same_day_review_path = file.path(output_dir, "sales_repeat_same_day_candidate.parquet"),
    market = "sales",
    publish = publish,
    year_min = 1995L,
    year_max = 2024L,
    # Check address completeness and repeat frequency separately.
    # Coverage measures the share of sales with a complete address key.
    # Repeat share uses the sales retained in the mapping after same-day
    # conflicts are excluded. It counts sales at addresses with more than
    # one sale over the full history.

    # Both thresholds apply to the full history before any study-window filter.
    key_coverage_floor = 0.99,
    repeat_share_floor = 0.35,
    large_group_size = 12L,
    extreme_annualized_price_ratio = 4
  )
}

main <- function(config = repeat_sales_config(), data = NULL) {
  setup_logging(config$log_file, console = interactive(), threshold = "INFO")
  logger::log_info("Building repeat-sales mapping from the long-run superset.")
  run_repeat_transactions(config, data = data)
}

if (sys.nframe() == 0L) main()
