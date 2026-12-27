# ==============================================================================
# Model Location Characteristics
# ==============================================================================
#
# Purpose: What are the district, housing stock, and physical geography of each
#          Model Location?
#
# Author: Jacopo Olivieri
# Date: 2026-12-23
#
# Inputs:
#   - data/processed/model_estimation/PW_centroids_MSOA_2011_tidy.csv
#   - data/raw/model_estimation/SAM_MSOA_DEC_2011_EW.csv
#   - data/raw/census/accommodation_type_2011/ks401ew_msoa_2011.csv
#   - data/raw/shapefiles/UK_Nations/CTRY_DEC_2024_UK_BGC.shp
#   - data/raw/rivers/oprvrs_essh_gb/data/WatercourseLink.shp
#   - data/raw/rivers/digimap_download_ceh_integrated_hydrological/ihdtm-2016_6024334/14jan16_HGHT_0_000_000_700_1300.asc
#
# Outputs:
#   - data/processed/model_estimation/msoa_characteristics.csv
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

REQUIRED_PACKAGES <- c("data.table", "dplyr", "here", "sf", "terra")
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages(library(dplyr))

# Configuration
############################################################

CONFIG <- list(
  centres_path = here::here(
    "data", "processed", "model_estimation", "PW_centroids_MSOA_2011_tidy.csv"
  ),
  districts_path = here::here("data", "raw", "model_estimation", "SAM_MSOA_DEC_2011_EW.csv"),
  housing_path = here::here(
    "data", "raw", "census", "accommodation_type_2011", "ks401ew_msoa_2011.csv"
  ),
  countries_path = here::here(
    "data", "raw", "shapefiles", "UK_Nations", "CTRY_DEC_2024_UK_BGC.shp"
  ),
  rivers_path = here::here(
    "data", "raw", "rivers", "oprvrs_essh_gb", "data", "WatercourseLink.shp"
  ),
  elevation_path = here::here(
    "data", "raw", "rivers", "digimap_download_ceh_integrated_hydrological",
    "ihdtm-2016_6024334", "14jan16_HGHT_0_000_000_700_1300.asc"
  ),
  output_dir = here::here("data", "processed", "model_estimation")
)

# Distance to rivers and the coast, and elevation
############################################################

build_geography <- function() {
  centres <- data.table::fread(
    CONFIG$centres_path,
    select = c("place", "easting", "northing"),
    col.names = c("msoa11cd", "centre_easting", "centre_northing"),
    data.table = FALSE
  )
  points <- sf::st_as_sf(centres, coords = c("centre_easting", "centre_northing"), crs = 27700)

  rivers <- sf::st_read(CONFIG$rivers_path, quiet = TRUE) |>
    filter(form %in% c("inlandRiver", "tidalRiver"), name1 != "" | name2 != "")
  nearest_river <- rivers[sf::st_nearest_feature(points, rivers), ]

  coast <- sf::st_read(CONFIG$countries_path, quiet = TRUE) |>
    filter(CTRY24NM %in% c("England", "Scotland", "Wales")) |>
    sf::st_union() |>
    sf::st_boundary()

  # The elevation grid stores tenths of a metre and codes sea near the shore as
  # -1000. A centre on a sea cell takes the mean of the land cells within 500 m.
  elevation <- terra::rast(CONFIG$elevation_path)
  height <- terra::extract(elevation, sf::st_coordinates(points))[, 1]
  for (i in which(height <= -1000)) {
    window <- terra::values(terra::crop(elevation, terra::ext(
      centres$centre_easting[i] - 500, centres$centre_easting[i] + 500,
      centres$centre_northing[i] - 500, centres$centre_northing[i] + 500
    )))
    height[i] <- mean(window[window > -1000], na.rm = TRUE)
  }

  centres |>
    mutate(
      dist_river_m = as.numeric(sf::st_distance(points, nearest_river, by_element = TRUE)),
      dist_coast_m = as.numeric(sf::st_distance(points, coast)[, 1]),
      elevation_m = height / 10
    )
}

# Housing stock
############################################################

read_housing_shares <- function() {
  # Cell 4 is all household spaces, and detached homes (cell 7) are left out.
  data.table::fread(CONFIG$housing_path, data.table = FALSE) |>
    summarise(
      share_semi = OBS_VALUE[CELL == 8] / OBS_VALUE[CELL == 4],
      share_terraced = OBS_VALUE[CELL == 9] / OBS_VALUE[CELL == 4],
      share_flat = sum(OBS_VALUE[CELL %in% 10:12]) / OBS_VALUE[CELL == 4],
      share_other = OBS_VALUE[CELL == 13] / OBS_VALUE[CELL == 4],
      .by = GEOGRAPHY_CODE
    ) |>
    rename(msoa11cd = GEOGRAPHY_CODE)
}

# Main
############################################################

main <- function(args = commandArgs(trailingOnly = TRUE)) {
  output_dir <- if (length(args)) args[1] else CONFIG$output_dir
  districts <- data.table::fread(
    CONFIG$districts_path,
    select = c("MSOA11CD", "LAD11CD", "AREALHECT"),
    col.names = c("msoa11cd", "lad11cd", "area_hectares"),
    data.table = FALSE
  )

  characteristics <- build_geography() |>
    left_join(districts, by = "msoa11cd") |>
    left_join(read_housing_shares(), by = "msoa11cd") |>
    relocate(lad11cd, area_hectares, .after = msoa11cd) |>
    arrange(msoa11cd)

  stopifnot(!anyNA(characteristics$lad11cd))

  output_path <- file.path(output_dir, "msoa_characteristics.csv")
  dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)
  data.table::fwrite(characteristics, output_path)
  message("Wrote ", nrow(characteristics), " Model Locations to ", output_path)
}

if (sys.nframe() == 0L) main()
