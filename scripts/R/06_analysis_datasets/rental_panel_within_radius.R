############################################################
# Monthly and Quarterly Rental Panels Within Each Radius
# Project: Sewage
# Date: 21/03/2025
# Author: Jacopo Olivieri
############################################################

#' Keep every listing and Site Group pair within each radius. A transaction
#' can therefore appear once for each nearby group.
#'
#' Complete the monthly and quarterly panels across the Site Groups and
#' dates observed at that radius. Empty periods have missing transaction
#' IDs and distances. Partition the output by radius and period type.

source(here::here(
  "scripts", "R", "utils", "duckdb_refresh_utils.R"
))

# Setup Functions
############################################################

#' Initialize the R environment with required packages and settings
#' @return NULL
initialise_environment <- function() {
  # Package management is handled by rv

  # Define required packages
  required_packages <- c(
    "rio", "tidyverse", "purrr", "here", "logger", "glue", "fs",
    "lubridate", "DBI", "duckdb", "dbplyr", "arrow", "dtplyr"
  )

  # Install and load packages
  invisible(sapply(required_packages, function(pkg) {
    if (!requireNamespace(pkg, quietly = TRUE)) {
      install.packages(pkg)
    }
    library(pkg, character.only = TRUE)
  }))
}

#' Set up logging configuration
#' @return NULL
setup_logging <- function() {
  log_path <- here::here("output", "log", "20_rental_panel_within_radius.log")
  dir.create(dirname(log_path), recursive = TRUE, showWarnings = FALSE)

  logger::log_appender(logger::appender_file(log_path))
  logger::log_layout(logger::layout_glue_colors)
  logger::log_threshold(logger::DEBUG)
  logger::log_info("Script started at {Sys.time()}")
}

# Configuration
############################################################

CONFIG <- list(
  processed_dir = here::here("data", "processed"),
  db_path = here::here("data", "scratch", "duckdb.duckdb"),
  radius_thresholds = c(250, 500, 1000, 2000),
  output_dir = here::here("data", "processed", "analysis_datasets", "panels", "rentals_site_group_within_radius"),
  base_year = 2021
)

# Database Functions
############################################################

#' Connect to the DuckDB database
#' @return DuckDB connection object
connect_to_db <- function() {
  logger::log_info("Connecting to DuckDB at {CONFIG$db_path}")

  tryCatch(
    {
      dir.create(dirname(CONFIG$db_path), recursive = TRUE, showWarnings = FALSE)
      con <- DBI::dbConnect(duckdb::duckdb(), dbdir = CONFIG$db_path)
      configure_duckdb_temp_directory(con, CONFIG$db_path)
      dbExecute(con, "PRAGMA memory_limit='14GB'")
      dbExecute(con, "PRAGMA max_memory='13GB'")
      dbExecute(con, "PRAGMA max_temp_directory_size='500GiB'")
      logger::log_info("Database connection established")
      return(con)
    },
    error = function(e) {
      logger::log_error("Failed to connect to database: {e$message}")
      stop(glue::glue("Database connection failed: {e$message}"))
    }
  )
}

#' Refresh rental datasets in DuckDB from current parquet inputs
#' @param con DuckDB connection
#' @return NULL
load_data_to_db <- function(con) {
  logger::log_info("Refreshing rental listing data from parquet")
  refresh_duckdb_parquet_view(
    con,
    "rental_data",
    file.path(CONFIG$processed_dir, "transactions", "rentals.parquet")
  )

  logger::log_info("Refreshing rental spill lookup data from parquet")
  refresh_duckdb_parquet_view(
    con,
    "rental_spill_lookup",
    file.path(CONFIG$processed_dir, "proximity", "rentals_site_group_pairs_within_10km.parquet")
  )
}

#' Prepare base rental and lookup tables with necessary columns
#' @param con DuckDB connection
#' @return A list containing prepared lazy database tables
prepare_tables <- function(con) {
  log_info("Preparing base tables")

  rental_tbl <- tbl(con, "rental_data") %>%
    select(rental_id, listing_price, rented_est) %>%
    mutate(rented_est = sql("CAST(rented_est AS TIMESTAMP)")) %>%
    mutate(
      year = year(rented_est),
      month = month(rented_est),
      quarter = quarter(rented_est),
      rental_date_mo = sql("DATE_TRUNC('month', rented_est)"),
      rental_date_qtr = sql("DATE_TRUNC('quarter', rented_est)")
    )

  spill_lookup_tbl <- tbl(con, "rental_spill_lookup") %>%
    select(rental_id, site_id, distance_m)

  return(list(
    rental_tbl = rental_tbl,
    spill_lookup_tbl = spill_lookup_tbl
  ))
}

#' Build monthly and quarterly panels for one radius.
#' Keep all qualifying pairs and fill gaps in the observed Site Group calendar.
#' @param prepared_tables List containing prepared lazy tables (`rental_tbl`, `spill_lookup_tbl`).
#' @param radius_m Numeric radius threshold in meters for this run.
#' @param con DuckDB connection.
#' @return A lazy dplyr table with both period types for one radius.
create_rental_panel_for_radius <- function(prepared_tables, radius_m, con) {
  log_info("Processing radius: {radius_m}m")

  rental_tbl <- prepared_tables$rental_tbl
  spill_lookup_tbl <- prepared_tables$spill_lookup_tbl
  base_year <- CONFIG$base_year

  # 1. Join all qualifying Site Group pairs to the listings.
  log_info("Filtering sites within {radius_m}m radius")
  rentals_in_radius_tbl <- spill_lookup_tbl %>%
    filter(distance_m <= .env$radius_m) %>%
    inner_join(rental_tbl, by = "rental_id") %>%
    select(
      site_id, rental_id,
      rental_date_mo, rental_date_qtr,
      month, quarter,
      listing_price, distance_m
    )

  # 2. Complete the panel across observed months.
  log_info("Building monthly panel for radius {radius_m}m")
  monthly <- rentals_in_radius_tbl %>%
    select(site_id, rental_date_mo, rental_id, listing_price, distance_m) %>%
    rename(date = rental_date_mo, price = listing_price) %>%
    # complete panel data
    complete(site_id, date) %>%
    # add metadata
    mutate(
      period_type = "monthly",
      month_id = (lubridate::year(date) - base_year) * 12 + lubridate::month(date),
      radius = as.integer(radius_m)
    )

  # 3. Complete the panel across observed quarters.
  log_info("Building quarterly panel for radius {radius_m}m")
  quarterly <- rentals_in_radius_tbl %>%
    select(site_id, rental_date_qtr, rental_id, listing_price, distance_m) %>%
    rename(date = rental_date_qtr, price = listing_price) %>%
    # complete panel data
    complete(site_id, date) %>%
    mutate(
      period_type = "quarterly",
      qtr_id = (lubridate::year(date) - base_year) * 4 + lubridate::quarter(date),
      radius = as.integer(radius_m)
    )

  # 4. Combine, order variables, and sort
  panel <- union_all(monthly, quarterly) %>%
    # order columns and sort
    select(
      # identifiers
      site_id, rental_id,
      # date ids
      month_id, qtr_id,
      # metadata
      distance_m, radius, period_type,
    ) %>%
    arrange(site_id, month_id, qtr_id)

  # 5. Clean up intermediate data for the radius
  rm(rentals_in_radius_tbl, monthly, quarterly)
  gc(full = TRUE)

  # 6. Return both frequencies for this radius.
  return(panel)
}

#' Export the combined panels as Parquet partitions by radius and period type.
#' Rows with a missing rental_id mark periods with no listings in range.
#' @param duckdb_panels List of duckdb_tbl objects with panel data.
#' @return NULL
export_rental_panel <- function(duckdb_panels) {
  log_info("Exporting rental panel data to partitioned parquet")

  # Create output directory if it doesn't exist
  log_info("Setting up output directory: {CONFIG$output_dir}")
  dir.create(CONFIG$output_dir, recursive = TRUE, showWarnings = FALSE)

  # Process each radius separately to manage memory better
  for (radius_name in names(duckdb_panels)) {
    radius_value <- as.integer(radius_name)
    log_info("Processing radius {radius_value}m for export")

    # Get the dplyr table for this radius
    radius_tbl <- duckdb_panels[[radius_name]]

    # Convert to Arrow table directly from duckdb
    log_info("Converting radius {radius_value}m data to Arrow format")
    arrow_tbl <- radius_tbl %>%
      arrow::to_arrow()

    # Write this radius data to disk with partitioning
    log_info("Writing radius {radius_value}m data to disk")
    arrow::write_dataset(
      dataset = arrow_tbl,
      path = CONFIG$output_dir,
      partitioning = c("radius", "period_type"),
      format = "parquet",
      existing_data_behavior = "overwrite"
    )

    # Clean up
    rm(arrow_tbl, radius_tbl)
    gc(full = TRUE)
    log_info("Completed export for radius {radius_value}m")
  }

  log_info("Export complete for all radii. Data written to {CONFIG$output_dir}")
}

# Main Execution
############################################################

#' Main execution function
#' @param refresh_db Retained for compatibility; inputs refresh on every run
#' @return NULL
main <- function(refresh_db = TRUE) {
  tryCatch({
    # Setup
    initialise_environment()
    setup_logging()

    # Connect to duckdb
    con <- connect_to_db()
    on.exit(
      {
        log_info("Disconnecting from database")
        dbDisconnect(con, shutdown = TRUE)
      },
      add = TRUE
    ) # Ensure disconnection even on error

    # Load data. Parquet-backed relations refresh on every run.
    load_data_to_db(con)

    # Prepare data tables (lazy references)
    prepared_tables <- prepare_tables(con)

    # Process data for each radius
    all_radius_results <- list()
    log_info(
      "Starting rental panel creation across radii:
      {paste(CONFIG$radius_thresholds, collapse=', ')}m"
    )
    for (rad in CONFIG$radius_thresholds) {
      radius_results <- create_rental_panel_for_radius(
        prepared_tables = prepared_tables,
        radius_m = rad,
        con = con
      )

      all_radius_results[[as.character(rad)]] <- radius_results

      Sys.sleep(1)
      gc(full = TRUE)
    }
    log_info("Finished processing all radii.")

    # Export data
    export_rental_panel(all_radius_results)
    log_info("Rental-level panel creation completed successfully")
  }, error = function(e) {
    # Log fatal errors
    log_error("Fatal error during script execution: {conditionMessage(e)}")
    log_error("Traceback: {paste(capture.output(traceback()), collapse = '\n')}")
    stop(e)
  }, finally = {
    log_info("Script finished at {Sys.time()}")
  })
}

# Execute main function if script is run directly
if (sys.nframe() == 0) {
  main(refresh_db = FALSE)
}
