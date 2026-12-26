# ==============================================================================
# Individual EDM Raw File Converter (2021-2024)
# ==============================================================================
#
# Purpose: Read one EDM file per company and year for 2021–2024.
#          Handle company-specific workbook sheets and CSV formats,
#          then write each table to Parquet.
#
# Author: Jacopo Olivieri
# Date: 2024-12-05
# Date Modified: 2026-03-10
#
# Inputs:
#   - data/raw/edm/events_and_annual_returns/{year}_{water_company}_edm.xlsx
#   - data/raw/edm/events_and_annual_returns/{year}_{water_company}_edm.xlsb
#   - data/raw/edm/events_and_annual_returns/{year}_{water_company}_edm.csv
#
# Outputs:
#   - data/processed/spills/spill_events_by_company_year/{year}_{water_company}.parquet
#   - output/log/02_convert_individ_raw_data_to_rdata.log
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
  "dplyr",
  "fs",
  "glue",
  "janitor",
  "logger",
  "purrr",
  "readxlsb",
  "rio",
  "tibble"
)

LOG_FILE <- here::here(
  "output", "log",
  "02_convert_individ_raw_data_to_rdata.log"
)

check_required_packages(REQUIRED_PACKAGES)

# Setup Functions
############################################################

#' Attach the packages used unqualified in this script
#' @return NULL
initialise_environment <- function() {
  invisible(lapply(REQUIRED_PACKAGES, function(pkg) {
    library(pkg, character.only = TRUE)
  }))
}

#' Initialise logging for this script
#' @return NULL
initialise_logging <- function() {
  setup_logging(log_file = LOG_FILE, console = interactive(), threshold = "INFO")
  logger::log_info("Logging to {LOG_FILE}")
  logger::log_info("Script started at {Sys.time()}")
}

# Configuration
############################################################

CONFIG <- list(
  years = 2021:2024,
  input_dir = here::here("data", "raw", "edm", "events_and_annual_returns"),
  output_dir = here::here("data", "processed"),
  water_company_names = c(
    "Anglian Water",
    "Welsh Water",
    "Northumbrian Water",
    "Severn Trent Water",
    "South West Water",
    "Southern Water",
    "Thames Water",
    "United Utilities",
    "Wessex Water",
    "Yorkshire Water"
  )
)

# Data Processing Functions
############################################################

#' Load data for a specific year for all water companies
#' @param year Integer representing the year to process
#' @return List of tibbles containing the raw data for each water company
#' @throws An error if a company and year match zero or multiple files
load_data <- function(year) {
  # Validate input
  if (!year %in% CONFIG$years) {
    err_msg <- glue::glue("Invalid year: {year}")
    logger::log_error(err_msg)
    stop(err_msg)
  }

  logger::log_info("Processing data for year: {year}")

  # Convert water company name to filename format
  company_filenames <- make_clean_names(CONFIG$water_company_names)

  # Find matching file using regex
  patterns <- glue::glue("{year}_{company_filenames}_edm\\.\\w+$")
  matched_files <- purrr::map(
    patterns,
    ~ fs::dir_ls(CONFIG$input_dir,
      regexp = .x
    )
  )

  # Extract file path and handle errors
  file_paths <- map2(matched_files, CONFIG$water_company_names, ~ {
    files_found <- .x
    company <- .y

    if (length(files_found) == 0) {
      err_msg <- glue("No data file found for {company} in {year}.")
      logger::log_error(err_msg)
      stop(err_msg)
    } else if (length(files_found) > 1) {
      err_msg <- glue("Multiple files found for {company} in {year}: {paste(files_found, collapse = ', ')}.")
      logger::log_error(err_msg)
      stop(err_msg)
    }

    # Return the single file path
    files_found[[1]]
  }) %>%
    set_names(CONFIG$water_company_names)

  # Import data based on file format
  import_data <- function(file_path) {
    logger::log_info("Loading file: {file_path}")
    # For united utilities in 2021-2022 (only files in xlsb format)
    if (grepl("\\.xlsb$", file_path)) {
      sheet_names <- c("Jan to April", "May to August", "September to December")
      purrr::map(sheet_names, function(sheet_name) {
        readxlsb::read_xlsb(file_path, ,
          sheet = sheet_name,
          col_names = TRUE
        )
      }) %>%
        bind_rows() %>%
        as_tibble() %>%
        filter(!is.na(.[[1]]))
      # For all other files (xlsx and csv format)
    } else {
      # For south west water in 2021 (data in second sheet)
      if (grepl("2021_south_west_water", file_path)) {
        rio::import(file_path, sheet = "2021 StartStop data", setclass = "tbl")
      } else {
        # For all other files
        rio::import(file_path, setclass = "tbl")
      }
    }
  }

  # Return a list of data frames for all water companies for a given year
  logger::log_info("Processing {length(file_paths)} company files for {year}")

  purrr::map(file_paths, import_data)
}


#' Export processed data to Parquet format
#' @param data List of data frames by company and year to export
#' @return NULL
#' @throws error if export fails
export_to_parquet <- function(data) {
  tryCatch(
    {
      output_dir <- file.path(CONFIG$output_dir, "spills", "spill_events_by_company_year")
      fs::dir_create(output_dir)

      logger::log_info("Exporting data to Parquet format")

      for (year in names(data)) {
        year_data <- data[[year]]
        for (company in names(year_data)) {
          company_data <- year_data[[company]]
          company_clean_name <- janitor::make_clean_names(company)

          parquet_file <- file.path(
            output_dir,
            glue::glue("{year}_{company_clean_name}.parquet")
          )

          arrow::write_parquet(company_data, parquet_file)

          file_size_kb <- round(fs::file_info(parquet_file)$size / 1024, 2)
          logger::log_info("Exported {company} data for {year} to {parquet_file} ({file_size_kb} KB)")
        }

        logger::log_info("Completed export for year {year}")
      }
    },
    error = function(e) {
      logger::log_error("Error exporting data: {e$message}")
      stop(glue::glue("Failed to export data: {e$message}"))
    }
  )
}

# Main Execution
############################################################

#' Main pipeline orchestration function
#' @return NULL
main <- function() {
  start_time <- Sys.time()

  tryCatch(
    {
      # Initialize environment and logging
      initialise_environment()
      initialise_logging()

      logger::log_info("===== Starting Raw Data Conversion to Parquet (Sequential Mode) =====")

      # Process all years
      logger::log_info("Processing data for years: {paste(CONFIG$years, collapse=', ')}")

      edm_data <- purrr::map(
        CONFIG$years,
        load_data
      ) %>%
        set_names(CONFIG$years)

      # Export the data
      export_to_parquet(edm_data)

      logger::log_info("Processing completed successfully")
    },
    error = function(e) {
      logger::log_error("Fatal error in main execution: {e$message}")
      stop(glue::glue("Script execution failed: {e$message}"))
    },
    finally = {
      end_time <- Sys.time()
      duration <- end_time - start_time
      formatted_duration <- format(duration)
      logger::log_info(
        "===== Data Conversion Finished in {formatted_duration} ====="
      )
      logger::log_info("Script finished at {Sys.time()}")
    }
  )
}

# Execute main function if script is run directly
if (sys.nframe() == 0) {
  main()
}
