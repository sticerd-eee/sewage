# ==============================================================================
# SSRS Location to Site Group Link
# ==============================================================================
#
# Purpose: Link Site Groups to Safer Seas and Rivers Service (SSRS) locations
#          and identify years of coverage for English locations in the spill extract.
#
# Author: Thoriq Akbar
# Date: 2026-11-16
# Date Modified: 2026-12-24
#
# Inputs:
#   - data/processed/sas/sas_locations.parquet
#   - data/processed/sas/sas_spills.parquet
#   - data/processed/sas/sas_location_summary_yearly.parquet
#   - data/processed/spills/annual_returns.parquet
#   - data/processed/sites/annual_return_lookup.parquet
#   - data/processed/sites/unique_spill_sites.parquet
#   - data/processed/spills/matched_events/site_group_crosswalk.parquet
#
# Outputs:
#   - data/processed/sas/ssrs_bathing_water_crosswalk.csv (name pairs, for review)
#   - data/processed/sas/site_group_ssrs_link.parquet
#   - data/processed/sas/site_group_bathing_water_status.parquet
#   - data/processed/sas/ssrs_location_coverage_yearly.parquet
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
  "purrr",
  "readr",
  "sf",
  "tibble",
  "tidyr"
)

check_required_packages(REQUIRED_PACKAGES)


# Configuration
############################################################

SAS_DIR <- here::here("data", "processed", "sas")

CONFIG <- list(
  years = 2021:2024,
  # Values that are not bathing-water names, as in build_site_group_characteristics.R
  not_designated = c("", "0", "no", "not applicable"),
  unknown_values = c("tbc", "to be confirmed", "unknown"),
  # Accept a name pair only if a Site Group from the same company names
  # that bathing water and has a recorded position within this distance.
  plausible_m = 10000,
  # For an accepted name, link each Site Group with a position this close
  # to the SSRS location. This step does not repeat the company check.
  max_link_m = 50000,
  # Spelling variants that the exact and loose matches miss, paired by hand
  manual_pairs = tibble::tribble(
    ~bw_name,                                              ~location_name,
    "Lowestoft North",                                     "Lowestoft (North of Claremont Pier)",
    "PAIGNTON (PAIGNTON SANDS)",                           "Paignton Sands",
    "Paignton Paignton Sands",                             "Paignton Sands",
    "Millerground Landing",                                "Windermere (Millerground Landing)",
    "Rayrigg Meadow",                                      "Windermere (Rayrigg Meadow)",
    "Saltburn Pier",                                       "Saltburn",
    "SOUTHSEA",                                            "Southsea East",
    "Indirectly via Scalby Beck to Scarborough North Bay", "Scarborough North Bay"
  ),
  # Input file paths
  locations_path = file.path(SAS_DIR, "sas_locations.parquet"),
  spills_path = file.path(SAS_DIR, "sas_spills.parquet"),
  location_year_path = file.path(SAS_DIR, "sas_location_summary_yearly.parquet"),
  edm_path = here::here("data", "processed", "spills", "annual_returns.parquet"),
  lookup_path = here::here("data", "processed", "sites", "annual_return_lookup.parquet"),
  unique_sites_path = here::here("data", "processed", "sites", "unique_spill_sites.parquet"),
  crosswalk_path = here::here(
    "data", "processed", "spills", "matched_events", "site_group_crosswalk.parquet"
  ),
  # Output file paths
  out_crosswalk_csv = file.path(SAS_DIR, "ssrs_bathing_water_crosswalk.csv"),
  out_link = file.path(SAS_DIR, "site_group_ssrs_link.parquet"),
  out_status = file.path(SAS_DIR, "site_group_bathing_water_status.parquet"),
  out_coverage = file.path(SAS_DIR, "ssrs_location_coverage_yearly.parquet")
)


# Setup Functions
############################################################

initialise_environment <- function() {
  invisible(lapply(c("dplyr", "tidyr"), function(pkg) {
    suppressPackageStartupMessages(library(pkg, character.only = TRUE))
  }))
}


# Name Normalisation
############################################################

# Exact match key: lower-case letters and digits, with "&" read as "and".
norm_strict <- function(x) {
  gsub("[^a-z0-9]", "", tolower(gsub("&", " and ", x)))
}

# Loose match key: also drops generic words ("Par Sands Beach" vs "PAR SANDS").
# Bracketed text is kept, because it often names a different beach ("Paignton
# (Preston Sands)").
norm_loose <- function(x) {
  x <- tolower(x)
  x <- gsub("&", " and ", x)
  x <- gsub("\\b(beach|sands|the|main|central|bathing water)\\b", " ", x)
  gsub("[^a-z0-9]", "", x)
}

# Compass words in a name, sorted ("Druridge Bay South" gives "south").
compass_words <- function(x) {
  x <- tolower(x)
  words <- regmatches(x, gregexpr("\\b(north|south|east|west)\\b", x))
  vapply(words, function(w) paste(sort(unique(w)), collapse = ","), character(1))
}

# Split one EDM bathing-water entry into candidate names, because one overflow
# can list several. The full string is kept too, because some single names
# contain a comma ("Wharfe at Cromwheel, Ilkley").
split_bathing_water <- function(x) {
  parts <- strsplit(x, "\\s*(/|;|,|\\n|\\b(?i:and)\\b)\\s*", perl = TRUE)[[1]]
  out <- unique(trimws(c(x, parts)))
  out[nchar(out) >= 3]
}


# Bathing-Water Names by Site Group
############################################################

# Annual Return EDM rows in the study years with their Site Group, mapped
# through each row's year-specific site ID.
load_edm_site_groups <- function() {
  lookup <- arrow::read_parquet(CONFIG$lookup_path)
  membership <- arrow::read_parquet(
    CONFIG$unique_sites_path, col_select = c("site_id", "site_id_canonical")
  )

  year_cols <- paste0("site_id_", CONFIG$years)
  edm <- arrow::read_parquet(
    CONFIG$edm_path,
    col_select = c("year", "water_company", "bathing_water", all_of(year_cols))
  ) |>
    filter(.data$year %in% CONFIG$years)

  canonical <- purrr::map_dfr(CONFIG$years, function(y) {
    col <- paste0("site_id_", y)
    edm |>
      filter(.data$year == y) |>
      transmute(.data$year, .data$water_company, .data$bathing_water,
                year_site_id = .data[[col]]) |>
      left_join(
        lookup |>
          transmute(site_id_canonical = as.integer(.data$site_id),
                    year_site_id = .data[[col]]) |>
          filter(!is.na(.data$year_site_id)),
        by = "year_site_id", relationship = "many-to-one"
      )
  })

  rows <- canonical |>
    left_join(membership, by = "site_id_canonical", relationship = "many-to-one")
  cat(sprintf(
    "  EDM rows %d-%d: %s, mapped to a Site Group: %.1f%%\n",
    min(CONFIG$years), max(CONFIG$years), format(nrow(rows), big.mark = ","),
    100 * mean(!is.na(rows$site_id))
  ))

  rows |>
    filter(!is.na(.data$site_id)) |>
    # trimws() keeps non-breaking spaces
    mutate(bathing_water = trimws(gsub("\u00a0", " ", .data$bathing_water, fixed = TRUE))) |>
    mutate(
      bw_class = case_when(
        tolower(coalesce(.data$bathing_water, "")) %in% CONFIG$not_designated ~ "not_designated",
        tolower(.data$bathing_water) %in% CONFIG$unknown_values ~ "unknown",
        TRUE ~ "named"
      )
    ) |>
    select("site_id", "year", "water_company", "bathing_water", "bw_class")
}

# One row per bathing-water name, Site Group, and water company.
split_named_waters <- function(edm_rows) {
  edm_rows |>
    filter(.data$bw_class == "named") |>
    distinct(.data$site_id, .data$water_company, .data$bathing_water) |>
    mutate(bw_name = purrr::map(.data$bathing_water, split_bathing_water)) |>
    tidyr::unnest("bw_name") |>
    distinct(.data$bw_name, .data$site_id, .data$water_company)
}

add_site_group_coordinates <- function(named_waters) {
  # Keep all recorded positions because a Site Group can span several outlets.
  group_xy <- arrow::read_parquet(CONFIG$crosswalk_path,
                                  col_select = c("site_id", "easting", "northing")) |>
    filter(!is.na(.data$easting)) |>
    distinct()
  inner_join(named_waters, group_xy, by = "site_id", relationship = "many-to-many")
}


# SSRS Locations and Name Crosswalk
############################################################

# English SSRS locations that appear in the SAS spill extract, with the company
# reporting most spills at each.
load_feed_locations <- function() {
  feed <- arrow::read_parquet(CONFIG$spills_path,
                              col_select = c("location_key", "location_company")) |>
    distinct(.data$location_key, company = .data$location_company)

  locations <- arrow::read_parquet(CONFIG$locations_path) |>
    filter(.data$country == "England") |>
    inner_join(feed, by = "location_key")

  xy <- sf::st_as_sf(locations, coords = c("lon", "lat"), crs = 4326) |>
    sf::st_transform(27700) |>
    sf::st_coordinates()
  locations |>
    mutate(easting = xy[, 1], northing = xy[, 2]) |>
    select("location_key", "location_name", "company", "easting", "northing")
}

# Match SSRS location names to EDM bathing-water names: exact key first, then
# the loose key for names without an exact match (compass words must agree),
# then the manual pairs. A pair is accepted only if the company agrees and an
# overflow of that bathing water is within plausible_m, which rejects namesakes
# ("St Marys Bay" in Kent and Devon).
match_bathing_water_names <- function(locations, bw_groups) {
  bw_names <- distinct(bw_groups, .data$bw_name) |>
    mutate(k_strict = norm_strict(.data$bw_name), k_loose = norm_loose(.data$bw_name),
           compass = compass_words(.data$bw_name))
  ssrs <- locations |>
    mutate(k_strict = norm_strict(.data$location_name), k_loose = norm_loose(.data$location_name),
           compass = compass_words(.data$location_name))

  exact <- inner_join(ssrs, select(bw_names, "bw_name", "k_strict"), by = "k_strict",
                      relationship = "many-to-many") |>
    mutate(match_type = "exact")
  # Fallback only: otherwise "Herne Bay" and "Herne Bay Central" would match
  # each other's SSRS location
  loose <- inner_join(ssrs, select(bw_names, "bw_name", "k_loose", bw_compass = "compass"),
                      by = "k_loose", relationship = "many-to-many") |>
    filter(.data$k_loose != "", .data$compass == .data$bw_compass,
           !.data$bw_name %in% exact$bw_name) |>
    mutate(match_type = "loose")
  manual <- CONFIG$manual_pairs |>
    filter(.data$bw_name %in% bw_names$bw_name) |>
    inner_join(ssrs, by = "location_name") |>
    mutate(match_type = "manual")

  pairs <- bind_rows(exact, loose, manual) |>
    select("location_key", "location_name", "company", "easting", "northing",
           "bw_name", "match_type")

  # Test the name against the closest recorded position for the same company.
  checked <- pairs |>
    inner_join(
      select(bw_groups, "bw_name", "water_company", sg_e = "easting", sg_n = "northing"),
      by = "bw_name", relationship = "many-to-many"
    ) |>
    mutate(
      # Bristol Water only supplies water. Wessex Water runs the sewers there
      same_company = .data$water_company ==
        if_else(.data$company == "Bristol Water", "Wessex Water", .data$company),
      d = sqrt((.data$sg_e - .data$easting)^2 + (.data$sg_n - .data$northing)^2)
    ) |>
    summarise(
      min_dist_same_company_m = min(.data$d[.data$same_company], Inf),
      companies = paste(sort(unique(.data$water_company)), collapse = "; "),
      .by = c("location_key", "location_name", "company", "bw_name", "match_type")
    ) |>
    mutate(
      accepted = .data$min_dist_same_company_m <= CONFIG$plausible_m,
      min_dist_same_company_m = round(na_if(.data$min_dist_same_company_m, Inf))
    )

  unmatched <- locations |>
    anti_join(checked, by = "location_key") |>
    transmute(.data$location_key, .data$location_name, .data$company,
              match_type = "none", accepted = FALSE)

  bind_rows(checked, unmatched) |>
    arrange(.data$location_name, .data$bw_name)
}


# Site Group Status and Link
############################################################

# Classify Site Groups by bathing-water status and list their SSRS locations.
# One named year is enough, as in the Ever-Observed Bathing-Water Association
# (CONCEPTS.md). Statuses, in order:
#   linked: names a bathing water with an SSRS location within max_link_m
#   no_ssrs: names bathing waters, but none with an SSRS location that close
#   unknown: names none, and a row is TBC or a year has no row
#   not_designated: blank, "0", "no", or "not applicable" in every year
build_site_group_link <- function(edm_rows, bw_groups, locations, crosswalk_pairs) {
  accepted <- filter(crosswalk_pairs, .data$accepted) |>
    distinct(.data$bw_name, .data$location_key)

  link <- bw_groups |>
    inner_join(accepted, by = "bw_name", relationship = "many-to-many") |>
    inner_join(
      select(locations, "location_key", loc_e = "easting", loc_n = "northing"),
      by = "location_key"
    ) |>
    summarise(
      min_dist_m = min(sqrt((.data$easting - .data$loc_e)^2 + (.data$northing - .data$loc_n)^2)),
      .by = c("site_id", "location_key")
    ) |>
    filter(.data$min_dist_m <= CONFIG$max_link_m) |>
    select("site_id", "location_key")

  status <- edm_rows |>
    summarise(
      any_named = any(.data$bw_class == "named"),
      any_unknown = any(.data$bw_class == "unknown") |
        n_distinct(.data$year) < length(CONFIG$years),
      .by = "site_id"
    ) |>
    mutate(bw_status = case_when(
      .data$site_id %in% link$site_id ~ "linked",
      .data$any_named ~ "no_ssrs",
      .data$any_unknown ~ "unknown",
      TRUE ~ "not_designated"
    )) |>
    select("site_id", "bw_status")

  # Site Groups with no EDM row in the study years are unknown
  all_groups <- arrow::read_parquet(CONFIG$crosswalk_path, col_select = "site_id") |>
    distinct()
  status <- all_groups |>
    left_join(status, by = "site_id") |>
    mutate(bw_status = coalesce(.data$bw_status, "unknown"))

  stopifnot(!anyDuplicated(status$site_id), all(link$site_id %in% status$site_id))
  list(link = link, status = status)
}


# SSRS Coverage by Year
############################################################

# For English SSRS locations in the spill extract, a year is covered if the
# annual summary includes it or a spill occurred there. A summary row can
# record zero spills. Outside coverage, the notification count is unknown.
build_coverage <- function(locations) {
  bind_rows(
    arrow::read_parquet(CONFIG$location_year_path, col_select = c("location_key", "year")),
    arrow::read_parquet(CONFIG$spills_path, col_select = c("location_key", "year"))
  ) |>
    filter(.data$location_key %in% locations$location_key, .data$year %in% CONFIG$years) |>
    distinct() |>
    arrange(.data$location_key, .data$year)
}


# Main Workflow
############################################################

main <- function() {
  initialise_environment()

  cat("Loading EDM rows and Site Groups...\n")
  edm_rows <- load_edm_site_groups()
  named_waters <- split_named_waters(edm_rows)

  cat("Matching SSRS locations to bathing-water names...\n")
  locations <- load_feed_locations()
  bw_groups <- add_site_group_coordinates(named_waters)
  crosswalk_pairs <- match_bathing_water_names(locations, bw_groups)
  cat(sprintf("  SSRS feed locations (England): %d, matched to a bathing water: %d\n",
              nrow(locations),
              n_distinct(crosswalk_pairs$location_key[crosswalk_pairs$accepted])))

  cat("Linking Site Groups to SSRS locations...\n")
  linked <- build_site_group_link(edm_rows, bw_groups, locations, crosswalk_pairs)
  print(count(linked$status, .data$bw_status))

  cat("Building SSRS coverage by year...\n")
  coverage <- build_coverage(locations)

  dir.create(SAS_DIR, recursive = TRUE, showWarnings = FALSE)
  readr::write_csv(crosswalk_pairs, CONFIG$out_crosswalk_csv, na = "")
  arrow::write_parquet(linked$link, CONFIG$out_link)
  arrow::write_parquet(linked$status, CONFIG$out_status)
  arrow::write_parquet(coverage, CONFIG$out_coverage)
  cat(sprintf("Wrote outputs to %s\n", SAS_DIR))

  cat("\nScript completed successfully.\n")
  invisible(NULL)
}

if (sys.nframe() == 0) {
  main()
}
