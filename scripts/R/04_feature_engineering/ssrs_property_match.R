# ==============================================================================
# Property to SSRS Location Lookup Producer
# ==============================================================================
#
# Purpose: Match sales and rental listings to Safer Seas and Rivers Service
#          (SSRS) locations within 5 km. Write a separate lookup for each market.
#
# Author: Thoriq Akbar
# Date: 2026-11-09
# Date Modified: 2026-12-23
#
# Inputs:
#   - data/processed/sas/sas_locations.parquet
#   - data/processed/sas/sas_spills.parquet
#   - data/processed/transactions/sales.parquet
#   - data/processed/transactions/rentals.parquet
#
# Outputs:
#   - data/processed/sas/sales_ssrs_location_pairs_within_5km.parquet
#   - data/processed/sas/rentals_ssrs_location_pairs_within_5km.parquet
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
  "here",
  "sf"
)

check_required_packages(REQUIRED_PACKAGES)


# Configuration
############################################################

SAS_DIR <- here::here("data", "processed", "sas")

CONFIG <- list(
  # Wide enough for every SSRS radius used downstream
  radius_m = 5000,
  locations_path = file.path(SAS_DIR, "sas_locations.parquet"),
  spills_path = file.path(SAS_DIR, "sas_spills.parquet"),
  markets = list(
    sales = list(
      input_path = here::here("data", "processed", "transactions", "sales.parquet"),
      id_col = "house_id",
      output_path = file.path(SAS_DIR, "sales_ssrs_location_pairs_within_5km.parquet")
    ),
    rentals = list(
      input_path = here::here("data", "processed", "transactions", "rentals.parquet"),
      id_col = "rental_id",
      output_path = file.path(SAS_DIR, "rentals_ssrs_location_pairs_within_5km.parquet")
    )
  )
)


# Setup Functions
############################################################

initialise_environment <- function() {
  invisible(lapply(c("dplyr", "sf"), function(pkg) {
    suppressPackageStartupMessages(library(pkg, character.only = TRUE))
  }))
}


# SSRS Locations
############################################################

# SSRS locations as points. in_feed marks those in the SAS spill extract.
load_ssrs_locations <- function() {
  spills <- arrow::read_parquet(CONFIG$spills_path, col_select = "location_key")
  locations <- arrow::read_parquet(CONFIG$locations_path) |>
    mutate(in_feed = .data$location_key %in% spills$location_key)
  cat(sprintf(
    "  SSRS locations: %d (%d in the spill extract, %d of them in England)\n",
    nrow(locations), sum(locations$in_feed),
    sum(locations$in_feed & locations$country == "England")
  ))

  locations |>
    sf::st_as_sf(coords = c("lon", "lat"), crs = 4326) |>
    sf::st_transform(27700) |>
    select("location_key", "country", "in_feed")
}


# Matching
############################################################

# Pairs of unique property coordinates and SSRS locations within the radius.
match_coordinates <- function(coords, locations) {
  points <- sf::st_as_sf(coords, coords = c("easting", "northing"), crs = 27700)
  hits <- sf::st_is_within_distance(points, locations, dist = CONFIG$radius_m)
  point_idx <- rep(seq_along(hits), lengths(hits))
  loc_idx <- unlist(hits)
  loc_xy <- sf::st_coordinates(locations)

  coords[point_idx, ] |>
    mutate(
      location_key = locations$location_key[loc_idx],
      distance_m = sqrt((.data$easting - loc_xy[loc_idx, "X"])^2 +
                          (.data$northing - loc_xy[loc_idx, "Y"])^2)
    )
}

# Keep only matched properties, with one row per property and SSRS location.
build_market_lookup <- function(market, locations) {
  properties <- arrow::read_parquet(
    market$input_path, col_select = c(market$id_col, "easting", "northing")
  )
  stopifnot(!anyDuplicated(properties[[market$id_col]]))

  coords <- properties |>
    filter(!is.na(.data$easting), !is.na(.data$northing)) |>
    distinct(.data$easting, .data$northing)
  cat(sprintf(
    "  %s: %s properties, %s unique coordinates (%s without coordinates)\n",
    market$id_col,
    format(nrow(properties), big.mark = ","),
    format(nrow(coords), big.mark = ","),
    format(sum(is.na(properties$easting) | is.na(properties$northing)), big.mark = ",")
  ))

  pairs <- match_coordinates(coords, locations)

  lookup <- properties |>
    inner_join(pairs, by = c("easting", "northing"), relationship = "many-to-many") |>
    left_join(sf::st_drop_geometry(locations), by = "location_key") |>
    select(all_of(market$id_col), "location_key", "distance_m", "country", "in_feed") |>
    arrange(.data[[market$id_col]], .data$distance_m)

  cat(sprintf(
    "    Pairs within %.0f m: %s, properties with >= 1 SSRS location: %s\n",
    CONFIG$radius_m,
    format(nrow(lookup), big.mark = ","),
    format(n_distinct(lookup[[market$id_col]]), big.mark = ",")
  ))

  dir.create(dirname(market$output_path), recursive = TRUE, showWarnings = FALSE)
  arrow::write_parquet(lookup, market$output_path)
  cat(sprintf("    Wrote: %s\n", market$output_path))

  invisible(lookup)
}


# Main Workflow
############################################################

main <- function() {
  initialise_environment()

  cat("Loading SSRS locations...\n")
  locations <- load_ssrs_locations()

  for (name in names(CONFIG$markets)) {
    cat(sprintf("\nMatching %s to SSRS locations...\n", name))
    build_market_lookup(CONFIG$markets[[name]], locations)
  }

  cat("\nScript completed successfully.\n")
  invisible(NULL)
}

if (sys.nframe() == 0) {
  main()
}
