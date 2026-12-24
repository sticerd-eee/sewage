# ==============================================================================
# Long-Difference Grid Builder (Rentals)
# ==============================================================================
#
# Purpose: What are the average asking rent and nearby sewage spill exposure in
#          each 250m x 250m grid cell and year?
#
# Author: Jacopo Olivieri
# Date: 2026-01-05
#
# Inputs:
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/zoopla/spill_rental_lookup.parquet
#   - data/processed/agg_spill_stats/agg_spill_yr.parquet
#   - data/processed/matched_events_annual_data/site_group_crosswalk.parquet
#
# Outputs:
#   - data/processed/long_difference/long_diff_grid_rentals/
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

#' Set up logging configuration
#' @return NULL
setup_logging <- function() {
  log_path <- here::here("output", "log", "long_difference_grid_rentals.log")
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
  rental_data_path = here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
  spill_lookup_path = here::here("data", "processed", "zoopla", "spill_rental_lookup.parquet"),
  agg_spill_yr_path = here::here("data", "processed", "agg_spill_stats", "agg_spill_yr.parquet"),
  site_group_crosswalk_path = here::here(
    "data", "processed", "matched_events_annual_data",
    "site_group_crosswalk.parquet"
  ),


  # Output paths
  output_dir = here::here(
    "data", "processed", "long_difference", "long_diff_grid_rentals"
  ),

  # Parameters
  grid_size = 250L,
  radius_thresholds = c(250L, 500L, 1000L),
  # No 2024 Zoopla data are available
  years = 2021L:2023L,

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

#' Load all required datasets
#' @return List containing rental_dt, spill_lookup_dt, agg_spill_dt
load_data <- function() {
  log_info("Loading datasets")

  # Load rental listing data
  rental_dt <- as.data.table(rio::import(CONFIG$rental_data_path, trust = TRUE))
  log_info("Loaded {nrow(rental_dt)} rental listing records")

  # Load spill lookup (filter to radius)
  spill_lookup_dt <- as.data.table(arrow::read_parquet(CONFIG$spill_lookup_path))
  spill_lookup_dt <- spill_lookup_dt[
    distance_m <= max(CONFIG$radius_thresholds),
    .(rental_id, site_id, distance_m)
  ]
  log_info("Loaded {nrow(spill_lookup_dt)} rental-site pairs within {max(CONFIG$radius_thresholds)}m")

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
    rental_dt = rental_dt,
    spill_lookup_dt = spill_lookup_dt,
    agg_spill_dt = agg_spill_dt
  )
}


# ==============================================================================
# 4. Data Processing
# ==============================================================================

#' Prepare rental data: filter years
#' @param rental_dt data.table of rentals
#' @return data.table with prepared rental data
prepare_rental_data <- function(rental_dt) {
  log_info("Preparing rental data")

  # Filter to relevant years
  rental_dt[, year := lubridate::year(rented_est)]
  rental_dt <- rental_dt[year %in% CONFIG$years]
  log_info("Filtered to {nrow(rental_dt)} rentals in years {paste(CONFIG$years, collapse = ', ')}")

  rental_dt
}

#' Assign rentals to grid cells, add log price, and apply England's bounding box
#' @param rental_dt data.table with easting, northing, and listing_price
#' @return data.table with grid cell assignments and log price
assign_grid_cells <- function(rental_dt) {
  log_info("Assigning grid cells")

  # Compute grid cell SW corner
  rental_dt[, cell_easting := floor(easting / CONFIG$grid_size) * CONFIG$grid_size]
  rental_dt[, cell_northing := floor(northing / CONFIG$grid_size) * CONFIG$grid_size]

  # Create grid cell ID
  rental_dt[, grid_cell_id := paste0("E", cell_easting, "_N", cell_northing)]

  # Compute log price
  rental_dt[, log_price := log(listing_price)]

  # Filter to England bounding box
  n_before <- nrow(rental_dt)
  rental_dt <- rental_dt[
    easting >= CONFIG$bbox$xmin & easting <= CONFIG$bbox$xmax &
      northing >= CONFIG$bbox$ymin & northing <= CONFIG$bbox$ymax
  ]
  n_after <- nrow(rental_dt)

  if (n_before > n_after) {
    log_info("Filtered {n_before - n_after} rentals outside England bbox")
  }

  log_info("Assigned {nrow(rental_dt)} rentals to {uniqueN(rental_dt$grid_cell_id)} grid cells")

  rental_dt
}

#' Compute rental-level spill exposure by calendar year
#' @param rental_dt data.table with rental data
#' @param spill_lookup_dt data.table with rental-site pairs
#' @param agg_spill_dt data.table with annual spill stats
#' @return data.table with rental-year spill exposure
compute_rental_spill_exposure <- function(rental_dt, spill_lookup_dt, agg_spill_dt) {
  log_info("Computing rental-level spill exposure")

  # Get unique rental-year combinations
  rental_years <- unique(rental_dt[, .(rental_id, year)])
  rental_years[, has_nearby_site := rental_id %in% spill_lookup_dt$rental_id]

  # Rentals WITH nearby sites: compute spill exposure
  rental_near <- rental_years[has_nearby_site == TRUE]

  if (nrow(rental_near) > 0) {
    # Join to spill lookup
    rental_near <- merge(
      rental_near,
      spill_lookup_dt,
      by = "rental_id",
      allow.cartesian = TRUE
    )

    # Join to annual spill stats
    rental_near <- merge(
      rental_near,
      agg_spill_dt,
      by = c("site_id", "year"),
      all.x = TRUE
    )

    # Sum across Site Groups, without na.rm so that unknown evidence stays NA.
    rental_spill_near <- rental_near[, .(
      spill_count = sum(spill_count_yr),
      spill_hrs = sum(spill_hrs_yr),
      n_sites = uniqueN(site_id),
      min_distance = min(distance_m, na.rm = TRUE)
    ), by = .(rental_id, year)]

    log_info("Computed spill exposure for {nrow(rental_spill_near)} rental-year pairs with nearby sites")
  } else {
    rental_spill_near <- data.table(
      rental_id = character(),
      year = integer(),
      spill_count = numeric(),
      spill_hrs = numeric(),
      n_sites = integer(),
      min_distance = numeric()
    )
  }

  # Rentals WITHOUT nearby sites: spill exposure is NA
  rental_far <- rental_years[has_nearby_site == FALSE, .(rental_id, year)]
  if (nrow(rental_far) > 0) {
    rental_far[, `:=`(
      spill_count = NA_real_,
      spill_hrs = NA_real_,
      n_sites = 0L,
      min_distance = NA_real_
    )]
    log_info("Set NA spill exposure for {nrow(rental_far)} rental-year pairs without nearby sites")
  }

  # Combine
  rental_spill <- rbindlist(list(rental_spill_near, rental_far), use.names = TRUE)

  rental_spill
}

#' Aggregate rental-level data to grid-cell x year
#' @param rental_dt data.table with rental data and grid assignments
#' @param rental_spill_dt data.table with rental-year spill exposure
#' @return data.table aggregated by grid_cell_id and year
aggregate_to_grid_year <- function(rental_dt, rental_spill_dt) {
  log_info("Aggregating to grid-cell x year")

  # Join spill exposure to rental data
  rental_dt <- merge(
    rental_dt,
    rental_spill_dt,
    by = c("rental_id", "year"),
    all.x = TRUE
  )

  # Aggregate by grid cell and year
  cell_year <- rental_dt[, .(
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
    pct_new_build = NA_real_,
    pct_freehold = NA_real_,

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

      # Prepare rental data
      rental_dt <- prepare_rental_data(data$rental_dt)

      # Assign grid cells
      rental_dt <- assign_grid_cells(rental_dt)

      # Compute spill exposure and aggregate to grid-cell x year by radius
      cell_year_dt <- rbindlist(lapply(CONFIG$radius_thresholds, function(radius_value) {
        log_info("Processing radius {radius_value}m")
        rental_spill_dt <- compute_rental_spill_exposure(
          rental_dt,
          data$spill_lookup_dt[distance_m <= radius_value],
          data$agg_spill_dt
        )
        aggregate_to_grid_year(rental_dt, rental_spill_dt)[, radius := radius_value]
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
