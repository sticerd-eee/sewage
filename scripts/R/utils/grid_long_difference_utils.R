############################################################
# Long-Difference Grid Utilities
# Project: Sewage
############################################################

# Expects site_group_utils.R to be sourced first, with data.table and logger
# attached.

#' Set up logging configuration
#' @param log_path Path to the log file
#' @return NULL
setup_grid_logging <- function(log_path) {
  dir.create(dirname(log_path), recursive = TRUE, showWarnings = FALSE)

  log_appender(appender_file(log_path))
  log_layout(layout_glue_colors)
  log_threshold(INFO)
  log_info("Script started at {Sys.time()}")
}

#' Load all required datasets
#' @param config Builder configuration
#' @return List containing transaction_dt, spill_lookup_dt, agg_spill_dt
load_grid_inputs <- function(config) {
  log_info("Loading datasets")

  transaction_cols <- c(
    config$id_col, config$date_col, config$price_col,
    "property_type", "easting", "northing",
    if (config$has_new_build_and_tenure) c("old_new", "duration")
  )
  transaction_dt <- as.data.table(rio::import(
    config$transaction_path,
    trust = TRUE,
    col_select = transaction_cols
  ))
  log_info("Loaded {nrow(transaction_dt)} {config$record_label} records")

  spill_lookup_dt <- config$load_spill_lookup(
    config$spill_lookup_path,
    max(config$radius_thresholds)
  )
  log_info("Loaded {nrow(spill_lookup_dt)} {config$unit_label}-site pairs within {max(config$radius_thresholds)}m")

  gap_site_ids <- load_reporting_gap_site_groups(config$site_group_crosswalk_path)
  log_info("Excluding {length(gap_site_ids)} Site Groups with annual_returns_na_then_absent")

  # Unknown evidence is set to NA (see NA-Propagation Convention in
  # CONCEPTS.md). A Site Group with a reporting gap is unknown in every year.
  agg_spill_dt <- as.data.table(rio::import(
    config$agg_spill_yr_path,
    trust = TRUE,
    col_select = c(
      "site_id", "year", "annual_status", "spill_count_yr", "spill_hrs_yr"
    )
  ))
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
    transaction_dt = transaction_dt,
    spill_lookup_dt = spill_lookup_dt,
    agg_spill_dt = agg_spill_dt
  )
}

#' Keep the transactions in the study years and add a year column
#' @param transaction_dt data.table of transactions
#' @param config Builder configuration
#' @return data.table with prepared transaction data
prepare_grid_transactions <- function(transaction_dt, config) {
  log_info("Preparing {config$unit_label} data")

  transaction_dt[, year := lubridate::year(transaction_dt[[config$date_col]])]
  transaction_dt <- transaction_dt[year %in% config$years]
  log_info("Filtered to {nrow(transaction_dt)} {config$transaction_label} in years {paste(config$years, collapse = ', ')}")

  transaction_dt
}

#' Assign transactions to grid cells, add log price, and apply England's bounding box
#' @param transaction_dt data.table with easting, northing, and the price column
#' @param config Builder configuration
#' @return data.table with grid cell assignments and log price
assign_grid_cells <- function(transaction_dt, config) {
  log_info("Assigning grid cells")

  # Compute grid cell SW corner
  transaction_dt[, cell_easting := floor(easting / config$grid_size) * config$grid_size]
  transaction_dt[, cell_northing := floor(northing / config$grid_size) * config$grid_size]

  transaction_dt[, grid_cell_id := paste0("E", cell_easting, "_N", cell_northing)]

  transaction_dt[, log_price := log(transaction_dt[[config$price_col]])]

  # Filter to England bounding box
  n_before <- nrow(transaction_dt)
  transaction_dt <- transaction_dt[
    easting >= config$bbox$xmin & easting <= config$bbox$xmax &
      northing >= config$bbox$ymin & northing <= config$bbox$ymax
  ]
  n_after <- nrow(transaction_dt)

  if (n_before > n_after) {
    log_info("Filtered {n_before - n_after} {config$transaction_label} outside England bbox")
  }

  log_info("Assigned {nrow(transaction_dt)} {config$transaction_label} to {uniqueN(transaction_dt$grid_cell_id)} grid cells")

  transaction_dt
}

#' Compute transaction-level spill exposure by calendar year
#' @param transaction_dt data.table with transaction data
#' @param spill_lookup_dt data.table with transaction-site pairs
#' @param agg_spill_dt data.table with annual spill stats
#' @param config Builder configuration
#' @return data.table with transaction-year spill exposure
compute_transaction_spill_exposure <- function(transaction_dt, spill_lookup_dt,
                                               agg_spill_dt, config) {
  log_info("Computing {config$unit_label}-level spill exposure")

  id_col <- config$id_col
  key_cols <- c(id_col, "year")

  # Get unique transaction-year combinations
  transaction_years <- unique(transaction_dt[, ..key_cols])
  transaction_years[
    , has_nearby_site := transaction_years[[id_col]] %in% spill_lookup_dt[[id_col]]
  ]

  # Transactions WITH nearby sites: compute spill exposure
  transaction_near <- transaction_years[has_nearby_site == TRUE]

  if (nrow(transaction_near) > 0) {
    transaction_near <- merge(
      transaction_near,
      spill_lookup_dt,
      by = id_col,
      allow.cartesian = TRUE
    )

    transaction_near <- merge(
      transaction_near,
      agg_spill_dt,
      by = c("site_id", "year"),
      all.x = TRUE
    )

    # Sum across Site Groups, without na.rm so that unknown evidence stays NA.
    spill_near <- transaction_near[, .(
      spill_count = sum(spill_count_yr),
      spill_hrs = sum(spill_hrs_yr),
      n_sites = uniqueN(site_id),
      min_distance = min(distance_m, na.rm = TRUE)
    ), by = key_cols]

    log_info("Computed spill exposure for {nrow(spill_near)} {config$unit_label}-year pairs with nearby sites")
  } else {
    spill_near <- data.table(
      transaction_id = character(),
      year = integer(),
      spill_count = numeric(),
      spill_hrs = numeric(),
      n_sites = integer(),
      min_distance = numeric()
    )
    setnames(spill_near, "transaction_id", id_col)
  }

  # Transactions WITHOUT nearby sites: spill exposure is NA here and counted as
  # zero in the grid-cell mean
  spill_far <- transaction_years[has_nearby_site == FALSE, ..key_cols]
  if (nrow(spill_far) > 0) {
    spill_far[, `:=`(
      spill_count = NA_real_,
      spill_hrs = NA_real_,
      n_sites = 0L,
      min_distance = NA_real_
    )]
    log_info("Set NA spill exposure for {nrow(spill_far)} {config$unit_label}-year pairs without nearby sites")
  }

  rbindlist(list(spill_near, spill_far), use.names = TRUE)
}

#' Aggregate transaction-level data to grid-cell x year
#' @param transaction_dt data.table with transaction data and grid assignments
#' @param transaction_spill_dt data.table with transaction-year spill exposure
#' @param config Builder configuration
#' @return data.table aggregated by grid_cell_id and year
aggregate_to_grid_year <- function(transaction_dt, transaction_spill_dt, config) {
  log_info("Aggregating to grid-cell x year")

  transaction_dt <- merge(
    transaction_dt,
    transaction_spill_dt,
    by = c(config$id_col, "year"),
    all.x = TRUE
  )

  has_new_build_and_tenure <- config$has_new_build_and_tenure
  cell_year <- transaction_dt[, .(
    # Price measures
    mean_log_price = mean(log_price, na.rm = TRUE),
    median_log_price = median(log_price, na.rm = TRUE),
    sd_log_price = sd(log_price, na.rm = TRUE),

    # Mean spill exposure, counting transactions with no nearby site as zero.
    # One transaction with unknown evidence makes the cell NA.
    mean_spill_count = mean(ifelse(n_sites == 0, 0, spill_count)),
    mean_spill_hrs = mean(ifelse(n_sites == 0, 0, spill_hrs)),

    # Transaction counts, where exposed means at least one nearby Site Group
    n_transactions = .N,
    n_exposed_transactions = sum(n_sites > 0, na.rm = TRUE),

    # Composition controls
    pct_detached = mean(property_type == "D", na.rm = TRUE),
    pct_semi = mean(property_type == "S", na.rm = TRUE),
    pct_terraced = mean(property_type == "T", na.rm = TRUE),
    pct_flat = mean(property_type == "F", na.rm = TRUE),
    pct_new_build = if (has_new_build_and_tenure) mean(old_new == "Y", na.rm = TRUE) else NA_real_,
    pct_freehold = if (has_new_build_and_tenure) mean(duration == "F", na.rm = TRUE) else NA_real_,

    # Grid cell coordinates (for centroid calculation)
    cell_easting = first(cell_easting),
    cell_northing = first(cell_northing)
  ), by = .(grid_cell_id, year)]

  log_info("Created {nrow(cell_year)} grid-cell x year observations")

  cell_year
}

#' Finalize dataset: add centroids, order columns and rows
#' @param cell_year data.table aggregated by radius, grid_cell_id, and year
#' @param config Builder configuration
#' @return data.table with finalized dataset
finalize_grid_dataset <- function(cell_year, config) {
  log_info("Finalizing dataset")

  # Add cell centroids (SW corner + half grid size). The regressions use their
  # longitude and latitude for spatial standard errors.
  cell_year[, centroid_easting := cell_easting + config$grid_size / 2]
  cell_year[, centroid_northing := cell_northing + config$grid_size / 2]
  centroids <- sf::sf_project(
    from = "EPSG:27700", to = "EPSG:4326",
    pts = as.matrix(cell_year[, .(centroid_easting, centroid_northing)])
  )
  cell_year[, `:=`(longitude = centroids[, 1], latitude = centroids[, 2])]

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

  setorder(cell_year, radius, grid_cell_id, year)

  log_info("Finalized dataset with {nrow(cell_year)} rows and {ncol(cell_year)} columns")

  cell_year
}

#' Export dataset to parquet, partitioned by radius
#' @param dt data.table to export
#' @param config Builder configuration
#' @return NULL
export_grid_dataset <- function(dt, config) {
  log_info("Exporting dataset")

  dir.create(config$output_dir, recursive = TRUE, showWarnings = FALSE)

  arrow::write_dataset(
    dataset = dt,
    path = config$output_dir,
    partitioning = "radius",
    format = "parquet",
    existing_data_behavior = "overwrite"
  )
  log_info("Exported {nrow(dt)} rows to {config$output_dir}")
}

#' Build and export one market's long-difference grid dataset
#' @param config Builder configuration
#' @return NULL
build_grid_long_difference <- function(config) {
  tryCatch(
    {
      data <- load_grid_inputs(config)

      transaction_dt <- prepare_grid_transactions(data$transaction_dt, config)

      transaction_dt <- assign_grid_cells(transaction_dt, config)

      # Compute spill exposure and aggregate to grid-cell x year by radius
      cell_year_dt <- rbindlist(lapply(config$radius_thresholds, function(radius_value) {
        log_info("Processing radius {radius_value}m")
        transaction_spill_dt <- compute_transaction_spill_exposure(
          transaction_dt,
          data$spill_lookup_dt[distance_m <= radius_value],
          data$agg_spill_dt,
          config
        )
        aggregate_to_grid_year(
          transaction_dt, transaction_spill_dt, config
        )[, radius := radius_value]
      }))

      cell_year_dt <- finalize_grid_dataset(cell_year_dt, config)

      export_grid_dataset(cell_year_dt, config)

      log_info("Script completed successfully at {Sys.time()}")
    },
    error = function(e) {
      log_error("Fatal error: {e$message}")
      stop(e)
    }
  )
}
