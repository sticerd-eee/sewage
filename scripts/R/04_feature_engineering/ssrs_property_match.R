# ==============================================================================
# Property to SSRS Location Lookup Producer
# ==============================================================================
#
# Purpose: Match house sales and rental listings to every Safer Seas and Rivers
#          Service (SSRS) location within `radius_m`, and write one lookup per
#          market.
#
# Author: Thoriq Akbar
# Date: 2026-11-09
# Date Modified: 2026-12-07
#
# Inputs:
#   - data/processed/sas/sas_locations.parquet
#   - data/processed/sas/sas_spills.parquet
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#
# Outputs:
#   - data/processed/sas/ssrs_house_lookup.parquet
#   - data/processed/sas/ssrs_rental_lookup.parquet
#     One row per property-location pair within the radius.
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
  "sf",
  "tibble"
)

check_required_packages(REQUIRED_PACKAGES)


# Configuration
############################################################
SAS_DIR <- here::here("data", "processed", "sas")

CONFIG <- list(
  # Largest SSRS radius used by the analysis
  radius_m = 5000,
  chunk_size = 20000L,
  locations_path = file.path(SAS_DIR, "sas_locations.parquet"),
  spills_path = file.path(SAS_DIR, "sas_spills.parquet"),
  markets = list(
    sales = list(
      input_path = here::here("data", "processed", "house_price.parquet"),
      id_col = "house_id",
      output_path = file.path(SAS_DIR, "ssrs_house_lookup.parquet")
    ),
    rentals = list(
      input_path = here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
      id_col = "rental_id",
      output_path = file.path(SAS_DIR, "ssrs_rental_lookup.parquet")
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

#' Load SSRS locations with their reporting company and feed status
#'
#' `company` is the company reporting most spills at the location. `in_feed`
#' marks locations that appear in the SAS spill extract.
#'
#' @return sf point layer in EPSG:27700.
load_ssrs_locations <- function() {
  spill_company <- arrow::read_parquet(
    CONFIG$spills_path, col_select = c("location_key", "location_company")
  ) |>
    count(.data$location_key, .data$location_company) |>
    slice_max(.data$n, by = "location_key", with_ties = FALSE) |>
    select("location_key", company = "location_company")

  locations <- arrow::read_parquet(CONFIG$locations_path) |>
    left_join(spill_company, by = "location_key") |>
    mutate(
      in_feed = !is.na(.data$company),
      # Register company for locations that never appear in the extract
      company = dplyr::coalesce(.data$company, .data$water_company_register)
    )

  stopifnot(
    !anyDuplicated(locations$location_key),
    all(is.finite(locations$lat)),
    all(is.finite(locations$lon))
  )
  cat(sprintf(
    "  SSRS locations: %d (%d in the spill extract, %d of them in England)\n",
    nrow(locations), sum(locations$in_feed),
    sum(locations$in_feed & locations$country == "England")
  ))

  locations |>
    sf::st_as_sf(coords = c("lon", "lat"), crs = 4326) |>
    sf::st_transform(27700) |>
    select("location_key", "country", "company", "in_feed")
}


# Matching
############################################################

#' Pairs of coordinates and SSRS locations within the radius
#'
#' @param coords Tibble of unique `easting`, `northing`.
#' @param locations sf layer from `load_ssrs_locations()`.
#' @return Tibble with easting, northing, location_key, distance_m.
match_coordinates <- function(coords, locations) {
  chunks <- split(coords, ceiling(seq_len(nrow(coords)) / CONFIG$chunk_size))
  loc_xy <- sf::st_coordinates(locations)

  chunk_pairs <- lapply(chunks, function(chunk) {
    pts <- sf::st_as_sf(chunk, coords = c("easting", "northing"), crs = 27700, remove = FALSE)
    hits <- sf::st_is_within_distance(pts, locations, dist = CONFIG$radius_m)
    n_hits <- lengths(hits)
    if (sum(n_hits) == 0L) {
      return(NULL)
    }

    point_idx <- rep(seq_along(hits), n_hits)
    loc_idx <- unlist(hits, use.names = FALSE)
    tibble::tibble(
      easting = chunk$easting[point_idx],
      northing = chunk$northing[point_idx],
      location_key = locations$location_key[loc_idx],
      distance_m = sqrt(
        (chunk$easting[point_idx] - loc_xy[loc_idx, "X"])^2 +
          (chunk$northing[point_idx] - loc_xy[loc_idx, "Y"])^2
      )
    )
  })

  bind_rows(chunk_pairs)
}

#' Build and write the lookup for one market
#'
#' @param market One entry of `CONFIG$markets`.
#' @param locations sf layer from `load_ssrs_locations()`.
#' @return The lookup, invisibly.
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
    select(all_of(market$id_col), "location_key", "distance_m", "country", "company", "in_feed") |>
    arrange(.data[[market$id_col]], .data$distance_m)

  stopifnot(
    all(lookup$distance_m <= CONFIG$radius_m),
    !anyDuplicated(lookup[c(market$id_col, "location_key")])
  )
  cat(sprintf(
    "    Pairs within %.0f m: %s, properties with >= 1 SSRS location: %s\n",
    CONFIG$radius_m,
    format(nrow(lookup), big.mark = ","),
    format(dplyr::n_distinct(lookup[[market$id_col]]), big.mark = ",")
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
