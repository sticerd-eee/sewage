# ==============================================================================
# Model-Location Spill Exposure
# ==============================================================================
#
# Purpose: How exposed are the residents of each Model Location to storm
#          overflow spills?
#
# Author: Jacopo Olivieri
# Date: 2026-12-22
#
# Inputs:
#   - data/processed/spills/site_group_spills_yearly.parquet
#   - data/processed/spills/matched_events/site_group_crosswalk.parquet
#   - data/processed/sites/unique_spill_sites.parquet
#   - data/processed/model_estimation/PW_centroids_MSOA_2011_tidy.csv
#   - data/raw/geography/uk_postcodes/2602_uk_postcodes.csv
#   - data/raw/census/postcode_estimates_2021/pcd_p001.csv
#   - data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp
#
# Outputs:
#   - data/processed/model_estimation/msoa_spill_exposure.csv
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
source(here::here("scripts", "R", "utils", "site_group_utils.R"), local = TRUE)

REQUIRED_PACKAGES <- c("arrow", "data.table", "dplyr", "here", "sf")
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(data.table)
  library(dplyr)
})

# Configuration
############################################################

YEARS <- 2021:2024
RADII_M <- c(250, 500, 1000)
AREA_MARGIN_M <- 250
N_NEIGHBOURS <- 5

CONFIG <- list(
  annual_spills_path = here::here(
    "data", "processed", "spills", "site_group_spills_yearly.parquet"
  ),
  crosswalk_path = here::here(
    "data", "processed", "spills", "matched_events", "site_group_crosswalk.parquet"
  ),
  spill_sites_path = here::here("data", "processed", "sites", "unique_spill_sites.parquet"),
  model_locations_path = here::here(
    "data", "processed", "model_estimation", "PW_centroids_MSOA_2011_tidy.csv"
  ),
  postcodes_path = here::here("data", "raw", "geography", "uk_postcodes", "2602_uk_postcodes.csv"),
  residents_path = here::here("data", "raw", "census", "postcode_estimates_2021", "pcd_p001.csv"),
  boundaries_path = here::here(
    "data", "raw", "shapefiles", "MSOA_shapefile_2011", "MSOA_2011_EW_BGC_V3.shp"
  ),
  output_dir = here::here("data", "processed", "model_estimation")
)

# Average weekly spills of each Site Group
############################################################

# The sum is zero for an empty set and missing only when every value is missing.
sum_known <- function(x) {
  if (length(x) > 0 && all(is.na(x))) NA_real_ else sum(x, na.rm = TRUE)
}

weekly_average <- function(value, days) {
  known <- !is.na(value)
  if (!any(known)) return(NA_real_)
  7 * sum(value[known]) / sum(days[known])
}

impute_from_neighbours <- function(sites) {
  known <- which(!is.na(sites$count_weekly))
  imputed <- sites$count_weekly
  for (i in which(is.na(sites$count_weekly))) {
    distance <- sqrt(
      (sites$easting[known] - sites$easting[i])^2 + (sites$northing[known] - sites$northing[i])^2
    )
    nearest <- known[order(distance)[seq_len(N_NEIGHBOURS)]]
    imputed[i] <- mean(sites$count_weekly[nearest])
  }
  imputed
}

build_site_values <- function() {
  # A Site Group is closed only once every member site has closed.
  closures <- arrow::read_parquet(CONFIG$spill_sites_path) |>
    as.data.frame() |>
    summarise(closure_year = max(no_longer_operational_year), .by = site_id)

  locations <- read_site_group_projection(CONFIG$crosswalk_path, years = YEARS) |>
    filter(!is.na(easting)) |>
    select(site_id, easting, northing)

  annual <- arrow::read_parquet(CONFIG$annual_spills_path) |>
    as.data.frame() |>
    filter(year %in% YEARS) |>
    left_join(closures, by = "site_id") |>
    mutate(
      last_positive_year = max(c(-Inf, year[annual_status == "reported_positive"])),
      .by = site_id
    ) |>
    mutate(
      known_event = annual_status %in% c("reported_zero", "reported_positive") &
        !is.na(spill_count_yr),
      returns_only = annual_status == "reported_positive" & is.na(spill_count_yr),
      closed = year >= closure_year & year > last_positive_year,
      count = case_when(
        known_event ~ spill_count_yr,
        returns_only ~ spill_count_ea_crosswalk,
        closed ~ 0
      ),
      hours = case_when(
        known_event ~ spill_hrs_yr,
        returns_only ~ spill_hrs_ea_crosswalk,
        closed ~ 0
      ),
      days = if_else(year %% 4 == 0, 366, 365)
    )

  sites <- annual |>
    summarise(
      count_weekly = weekly_average(count, days),
      hours_weekly = weekly_average(hours, days),
      # The low variant counts unknown years as zero if any year is known. The
      # strict variant needs a complete event-based record in every year.
      count_weekly_low = 7 * sum_known(count) / sum(days),
      count_weekly_strict = if (all(known_event)) count_weekly else NA_real_,
      .by = site_id
    ) |>
    inner_join(locations, by = "site_id") |>
    arrange(site_id)

  sites$count_weekly_neighbour <- impute_from_neighbours(sites)
  as.data.table(sites)
}

# Model-Location Spill Exposure
############################################################

read_postcodes <- function(model_locations) {
  residents <- fread(
    CONFIG$residents_path,
    col.names = c("postcode", "sex_code", "sex", "residents")
  )[, .(residents = as.numeric(sum(residents))), by = .(postcode_key = gsub(" ", "", postcode))]

  postcodes <- fread(
    CONFIG$postcodes_path,
    select = c("pcds", "dointr", "doterm", "usrtypind", "east1m", "north1m", "gridind", "msoa11cd")
  )
  # User type 0 is a small user, and grid indicator 9 means no grid reference.
  postcodes <- postcodes[
    msoa11cd %in% model_locations & usrtypind == 0 & gridind != 9 &
      dointr <= max(YEARS) * 100 + 12 &
      (is.na(doterm) | doterm >= min(YEARS) * 100 + 1)
  ]
  postcodes[, `:=`(
    postcode_key = gsub(" ", "", pcds),
    easting = east1m,
    northing = north1m
  )]
  postcodes <- merge(postcodes, residents, by = "postcode_key", all.x = TRUE)
  postcodes[is.na(residents), residents := 0]
  postcodes[, .(postcode_id = .I, msoa11cd, easting, northing, residents)]
}

pair_postcodes_with_sites <- function(postcodes, sites) {
  cell_m <- max(RADII_M)
  site_cells <- sites[, .(
    site_id,
    site_easting = easting,
    site_northing = northing,
    cell_x = floor(easting / cell_m),
    cell_y = floor(northing / cell_m)
  )]
  offsets <- CJ(dx = -1:1, dy = -1:1)
  rbindlist(lapply(seq_len(nrow(offsets)), function(k) {
    shifted <- postcodes[, .(
      postcode_id, msoa11cd, residents, easting, northing,
      cell_x = floor(easting / cell_m) + offsets$dx[k],
      cell_y = floor(northing / cell_m) + offsets$dy[k]
    )]
    pairs <- merge(shifted, site_cells, by = c("cell_x", "cell_y"), allow.cartesian = TRUE)
    pairs[, distance_m := sqrt((easting - site_easting)^2 + (northing - site_northing)^2)]
    pairs[distance_m <= cell_m, .(postcode_id, msoa11cd, residents, site_id, distance_m)]
  }))
}

# The result is the weighted mean across a Model Location's postcodes of the
# summed Site Group values in range, and zero where no Site Group is in range.
# With `total_fun = sum`, one missing value in range makes it missing.
location_exposure <- function(pairs, totals, value, weight = "residents", total_fun = sum_known) {
  by_location <- pairs[
    get(weight) > 0,
    .(total = total_fun(get(weight) * get(value))),
    by = msoa11cd
  ]
  out <- by_location[totals, on = "msoa11cd"]
  out[!msoa11cd %in% by_location$msoa11cd, total := 0]
  out$total / totals[[weight]]
}

# The `overflow_count` columns are average numbers of Site Groups, not of spills.
build_postcode_measures <- function(postcodes, sites) {
  pairs <- merge(pair_postcodes_with_sites(postcodes, sites), sites, by = "site_id")
  pairs[, `:=`(equal = 1, one = 1)]
  totals <- postcodes[, .(residents = sum(residents), equal = .N), by = msoa11cd]
  out <- totals[, .(msoa11cd, n_postcodes = equal, residents_2021 = residents)]

  for (radius in RADII_M) {
    in_range <- pairs[distance_m <= radius]
    out[[paste0("exposure_count_", radius)]] <- location_exposure(in_range, totals, "count_weekly")
    out[[paste0("exposure_hours_", radius)]] <- location_exposure(in_range, totals, "hours_weekly")
    out[[paste0("overflow_count_", radius)]] <- location_exposure(in_range, totals, "one")
  }

  out$exposure_count_1000_equal <- location_exposure(pairs, totals, "count_weekly", "equal")
  out$overflow_count_1000_equal <- location_exposure(pairs, totals, "one", "equal")
  out$exposure_count_1000_low <- location_exposure(pairs, totals, "count_weekly_low")
  out$exposure_count_1000_neighbour <- location_exposure(pairs, totals, "count_weekly_neighbour")
  out$exposure_count_1000_strict <- location_exposure(
    pairs, totals, "count_weekly_strict",
    total_fun = sum
  )

  near_spilling <- unique(pairs[count_weekly > 0, .(msoa11cd, postcode_id, residents)])[
    , .(residents_near_spilling = sum(residents)),
    by = msoa11cd
  ]
  evidence <- pairs[residents > 0, .(
    site_groups_1000 = uniqueN(site_id),
    site_groups_never_known_1000 = uniqueN(site_id[is.na(count_weekly)])
  ), by = msoa11cd]
  out <- merge(out, near_spilling, by = "msoa11cd", all.x = TRUE)
  out <- merge(out, evidence, by = "msoa11cd", all.x = TRUE)
  setnafill(
    out,
    fill = 0,
    cols = c("residents_near_spilling", "site_groups_1000", "site_groups_never_known_1000")
  )
  out[, share_homes_near_spilling_1000 := residents_near_spilling / residents_2021]
  out[, residents_near_spilling := NULL]
  out
}

# Area Spill Density
############################################################

build_area_measures <- function(boundaries, sites) {
  site_points <- sf::st_as_sf(sites, coords = c("easting", "northing"), crs = 27700)
  english <- boundaries[startsWith(boundaries$MSOA11CD, "E"), ]
  welsh <- sf::st_union(boundaries[startsWith(boundaries$MSOA11CD, "W"), ])
  footprints <- sf::st_buffer(english, AREA_MARGIN_M)

  inside <- sf::st_intersects(footprints, site_points)
  tibble(
    msoa11cd = english$MSOA11CD,
    area_footprint_km2 = as.numeric(sf::st_area(footprints)) / 1e6,
    near_wales_1km = lengths(sf::st_intersects(english, sf::st_buffer(welsh, 1000))) > 0,
    area_site_groups = lengths(inside),
    area_spill_total = vapply(inside, \(i) sum_known(sites$count_weekly[i]), numeric(1)),
    area_spill_density = area_spill_total / area_footprint_km2
  )
}

# Main
############################################################

main <- function(args = commandArgs(trailingOnly = TRUE)) {
  output_dir <- if (length(args)) args[1] else CONFIG$output_dir
  model_locations <- fread(CONFIG$model_locations_path, select = "place")$place

  sites <- build_site_values()
  postcodes <- read_postcodes(model_locations)
  boundaries <- sf::st_make_valid(sf::st_read(CONFIG$boundaries_path, quiet = TRUE))

  exposure <- tibble(msoa11cd = sort(model_locations)) |>
    left_join(build_postcode_measures(postcodes, sites), by = "msoa11cd") |>
    left_join(build_area_measures(boundaries, sites), by = "msoa11cd") |>
    relocate(near_wales_1km, .after = msoa11cd)

  output_path <- file.path(output_dir, "msoa_spill_exposure.csv")
  dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)
  fwrite(exposure, output_path)
  message("Wrote ", nrow(exposure), " Model Locations to ", output_path)
}

if (sys.nframe() == 0L) main()
