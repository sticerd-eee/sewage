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

#' Set up logging configuration
#' @return NULL
setup_logging <- function() {
  log_path <- here::here("output", "log", "long_difference_grid.log")
  dir.create(dirname(log_path), recursive = TRUE, showWarnings = FALSE)

  log_appender(appender_file(log_path))
  log_layout(layout_glue_colors)
  log_threshold(INFO)
  log_info("Script started at {Sys.time()}")
}


# ==============================================================================
# 2. Configuration
# ==============================================================================

CONFIG <- list(
  # Input paths
  house_price_path = here::here("data", "processed", "house_price.parquet"),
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

  # Parameters
  grid_size = 250L,
  radius_thresholds = c(250L, 500L, 1000L),
  years = 2021L:2024L,

  # England bounding box (CRS 27700)
  bbox = list(
    xmin = 82000,
    xmax = 656000,
    ymin = 5000,
    ymax = 658000
  )
)


# ==============================================================================
# 3. Data Loading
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

#' Load all required datasets
#' @return List containing house_dt, spill_lookup_dt, agg_spill_dt
load_data <- function() {
  log_info("Loading datasets")

  # Load house price data
  house_dt <- as.data.table(rio::import(CONFIG$house_price_path, trust = TRUE))
  log_info("Loaded {nrow(house_dt)} house price records")

  # Load spill lookup (filter to radius)
  spill_lookup_dt <- load_spill_lookup_within_radius(
    CONFIG$spill_lookup_path,
    max(CONFIG$radius_thresholds)
  )
  log_info("Loaded {nrow(spill_lookup_dt)} house-site pairs within {max(CONFIG$radius_thresholds)}m")

  # Load the Site Groups with a reporting gap
  gap_site_ids <- load_reporting_gap_site_groups(CONFIG$site_group_crosswalk_path)
  log_info("Excluding {length(gap_site_ids)} Site Groups with annual_returns_na_then_absent")

  # Load annual spill statistics, with unknown evidence set to NA (see
  # NA-Propagation Convention in CONCEPTS.md).
  agg_spill_dt <- as.data.table(rio::import(CONFIG$agg_spill_yr_path, trust = TRUE))
  agg_spill_dt <- agg_spill_dt[, .(
    site_id, year, annual_status, spill_count_yr, spill_hrs_yr
  )]
  evidence_complete <- !is.na(agg_spill_dt$annual_status) &
    agg_spill_dt$annual_status %in% c("reported_zero", "reported_positive") &
    is.finite(agg_spill_dt$spill_count_yr) & is.finite(agg_spill_dt$spill_hrs_yr)
  reporting_gap <- !is.na(agg_spill_dt$site_id) & agg_spill_dt$site_id %in% gap_site_ids
  invalid_evidence <- !evidence_complete | reporting_gap
  agg_spill_dt[invalid_evidence, `:=`(
    spill_count_yr = NA_real_,
    spill_hrs_yr = NA_real_
  )]
  log_info("Masked {sum(invalid_evidence)} annual Site Group rows as unknown evidence")
  log_info("Loaded {nrow(agg_spill_dt)} site-year spill records")

  list(
    house_dt = house_dt,
    spill_lookup_dt = spill_lookup_dt,
    agg_spill_dt = agg_spill_dt
  )
}


# ==============================================================================
# 4. Data Processing
# ==============================================================================

#' Prepare house data: filter years
#' @param house_dt data.table of house prices
#' @return data.table with prepared house data
prepare_house_data <- function(house_dt) {
  log_info("Preparing house data")

  # Filter to relevant years
  house_dt[, year := lubridate::year(date_of_transfer)]
  house_dt <- house_dt[year %in% CONFIG$years]
  log_info("Filtered to {nrow(house_dt)} transactions in years {paste(CONFIG$years, collapse = ', ')}")

  house_dt
}

#' Assign houses to grid cells, add log price, and apply England's bounding box
#' @param house_dt data.table with easting, northing, and price
#' @return data.table with grid cell assignments and log price
assign_grid_cells <- function(house_dt) {
  log_info("Assigning grid cells")

  # Compute grid cell SW corner
  house_dt[, cell_easting := floor(easting / CONFIG$grid_size) * CONFIG$grid_size]
  house_dt[, cell_northing := floor(northing / CONFIG$grid_size) * CONFIG$grid_size]

  # Create grid cell ID
  house_dt[, grid_cell_id := paste0("E", cell_easting, "_N", cell_northing)]

  # Compute log price
  house_dt[, log_price := log(price)]

  # Filter to England bounding box
  n_before <- nrow(house_dt)
  house_dt <- house_dt[
    easting >= CONFIG$bbox$xmin & easting <= CONFIG$bbox$xmax &
      northing >= CONFIG$bbox$ymin & northing <= CONFIG$bbox$ymax
  ]
  n_after <- nrow(house_dt)

  if (n_before > n_after) {
    log_info("Filtered {n_before - n_after} transactions outside England bbox")
  }

  log_info("Assigned {nrow(house_dt)} transactions to {uniqueN(house_dt$grid_cell_id)} grid cells")

  house_dt
}

#' Compute house-level spill exposure by calendar year
#' @param house_dt data.table with house data
#' @param spill_lookup_dt data.table with house-site pairs
#' @param agg_spill_dt data.table with annual spill stats
#' @return data.table with house-year spill exposure
compute_house_spill_exposure <- function(house_dt, spill_lookup_dt, agg_spill_dt) {
  log_info("Computing house-level spill exposure")

  # Get unique house-year combinations
  house_years <- unique(house_dt[, .(house_id, year)])
  house_years[, has_nearby_site := house_id %in% spill_lookup_dt$house_id]

  # Houses WITH nearby sites: compute spill exposure
  house_near <- house_years[has_nearby_site == TRUE]

  if (nrow(house_near) > 0) {
    # Join to spill lookup
    house_near <- merge(
      house_near,
      spill_lookup_dt,
      by = "house_id",
      allow.cartesian = TRUE
    )

    # Join to annual spill stats
    house_near <- merge(
      house_near,
      agg_spill_dt,
      by = c("site_id", "year"),
      all.x = TRUE
    )

    # Sum across Site Groups, without na.rm so that unknown evidence stays NA.
    house_spill_near <- house_near[, .(
      spill_count = sum(spill_count_yr),
      spill_hrs = sum(spill_hrs_yr),
      n_sites = uniqueN(site_id),
      min_distance = min(distance_m, na.rm = TRUE)
    ), by = .(house_id, year)]

    log_info("Computed spill exposure for {nrow(house_spill_near)} house-year pairs with nearby sites")
  } else {
    house_spill_near <- data.table(
      house_id = character(),
      year = integer(),
      spill_count = numeric(),
      spill_hrs = numeric(),
      n_sites = integer(),
      min_distance = numeric()
    )
  }

  # Houses WITHOUT nearby sites: spill exposure is NA
  house_far <- house_years[has_nearby_site == FALSE, .(house_id, year)]
  if (nrow(house_far) > 0) {
    house_far[, `:=`(
      spill_count = NA_real_,
      spill_hrs = NA_real_,
      n_sites = 0L,
      min_distance = NA_real_
    )]
    log_info("Set NA spill exposure for {nrow(house_far)} house-year pairs without nearby sites")
  }

  # Combine
  house_spill <- rbindlist(list(house_spill_near, house_far), use.names = TRUE)

  house_spill
}

#' Aggregate house-level data to grid-cell x year
#' @param house_dt data.table with house data and grid assignments
#' @param house_spill_dt data.table with house-year spill exposure
#' @return data.table aggregated by grid_cell_id and year
aggregate_to_grid_year <- function(house_dt, house_spill_dt) {
  log_info("Aggregating to grid-cell x year")

  # Join spill exposure to house data
  house_dt <- merge(
    house_dt,
    house_spill_dt,
    by = c("house_id", "year"),
    all.x = TRUE
  )

  # Aggregate by grid cell and year
  cell_year <- house_dt[, .(
    # Price measures
    mean_log_price = mean(log_price, na.rm = TRUE),
    median_log_price = median(log_price, na.rm = TRUE),
    sd_log_price = sd(log_price, na.rm = TRUE),

    # Mean spill exposure, counting transactions with no nearby site as zero
    mean_spill_count = mean(ifelse(n_sites == 0, 0, spill_count)),
    mean_spill_hrs = mean(ifelse(n_sites == 0, 0, spill_hrs)),

    # Transaction counts
    n_transactions = .N,
    n_exposed_transactions = sum(n_sites > 0, na.rm = TRUE),

    # Composition controls
    pct_detached = mean(property_type == "D", na.rm = TRUE),
    pct_semi = mean(property_type == "S", na.rm = TRUE),
    pct_terraced = mean(property_type == "T", na.rm = TRUE),
    pct_flat = mean(property_type == "F", na.rm = TRUE),
    pct_new_build = mean(old_new == "Y", na.rm = TRUE),
    pct_freehold = mean(duration == "F", na.rm = TRUE),

    # Grid cell coordinates (for centroid calculation)
    cell_easting = first(cell_easting),
    cell_northing = first(cell_northing)
  ), by = .(grid_cell_id, year)]

  log_info("Created {nrow(cell_year)} grid-cell x year observations")

  cell_year
}

#' Finalize dataset: add centroids, order columns and rows
#' @param cell_year data.table aggregated by radius, grid_cell_id, and year
#' @return data.table with finalized dataset
finalize_dataset <- function(cell_year) {
  log_info("Finalizing dataset")

  # Add fixed centroids (SW corner + half grid size)
  cell_year[, centroid_easting := cell_easting + CONFIG$grid_size / 2]
  cell_year[, centroid_northing := cell_northing + CONFIG$grid_size / 2]
  centroids <- sf::sf_project(
    from = "EPSG:27700", to = "EPSG:4326",
    pts = as.matrix(cell_year[, .(centroid_easting, centroid_northing)])
  )
  cell_year[, `:=`(longitude = centroids[, 1], latitude = centroids[, 2])]

  # Reorder columns
  setcolorder(cell_year, c(
    "radius", "grid_cell_id", "year",
    "centroid_easting", "centroid_northing", "longitude", "latitude",
    "mean_log_price", "median_log_price", "sd_log_price",
    "mean_spill_count", "mean_spill_hrs",
    "n_transactions", "n_exposed_transactions",
    "pct_detached", "pct_semi", "pct_terraced", "pct_flat",
    "pct_new_build", "pct_freehold",
    "cell_easting", "cell_northing"
  ))

  # Sort by radius, grid cell, and year
  setorder(cell_year, radius, grid_cell_id, year)

  log_info("Finalized dataset with {nrow(cell_year)} rows and {ncol(cell_year)} columns")

  cell_year
}


# ==============================================================================
# 5. Export
# ==============================================================================

#' Export dataset to parquet, partitioned by radius
#' @param dt data.table to export
#' @return NULL
export_data <- function(dt) {
  log_info("Exporting dataset")

  dir.create(CONFIG$output_dir, recursive = TRUE, showWarnings = FALSE)

  arrow::write_dataset(
    dataset = dt,
    path = CONFIG$output_dir,
    partitioning = "radius",
    format = "parquet",
    existing_data_behavior = "overwrite"
  )
  log_info("Exported {nrow(dt)} rows to {CONFIG$output_dir}")
}


# ==============================================================================
# 6. Execution
# ==============================================================================

#' Main execution function
#' @return NULL
main <- function() {
  setup_logging()

  tryCatch(
    {
      # Load data
      data <- load_data()

      # Prepare house data
      house_dt <- prepare_house_data(data$house_dt)

      # Assign grid cells
      house_dt <- assign_grid_cells(house_dt)

      # Compute spill exposure and aggregate to grid-cell x year by radius
      cell_year_dt <- rbindlist(lapply(CONFIG$radius_thresholds, function(radius_value) {
        log_info("Processing radius {radius_value}m")
        house_spill_dt <- compute_house_spill_exposure(
          house_dt,
          data$spill_lookup_dt[distance_m <= radius_value],
          data$agg_spill_dt
        )
        aggregate_to_grid_year(house_dt, house_spill_dt)[, radius := radius_value]
      }))

      # Finalize dataset
      cell_year_dt <- finalize_dataset(cell_year_dt)

      # Export data
      export_data(cell_year_dt)

      log_info("Script completed successfully at {Sys.time()}")
    },
    error = function(e) {
      log_error("Fatal error: {e$message}")
      stop(e)
    }
  )
}


# Execute when run directly
if (sys.nframe() == 0) {
  main()
}
