# ==============================================================================
# SSRS Location to Site Group Link (via EDM bathing-water names)
# ==============================================================================
#
# Purpose: Link Site Groups to Safer Seas and Rivers Service (SSRS) locations
#          through the bathing-water names in the Annual Return EDM, and build
#          the SSRS location-year coverage mask.
#
# Author: Thoriq Akbar
# Date: 2026-11-16
# Date Modified: 2026-12-07
#
# Inputs:
#   - data/processed/sas/sas_locations.parquet
#   - data/processed/sas/sas_spills.parquet
#   - data/raw/sas/alerts_since_2019_annual_summary.xlsx
#   - data/processed/annual_return_edm.parquet
#   - data/processed/annual_return_lookup.parquet
#   - data/processed/matched_events_annual_data/site_group_crosswalk.parquet
#
# Outputs:
#   - data/processed/sas/ssrs_bathing_water_crosswalk.csv (name pairs, for review)
#   - data/processed/sas/site_group_ssrs_link.parquet
#   - data/processed/sas/site_group_bw_status.parquet
#   - data/processed/sas/ssrs_coverage.parquet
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
  "readxl",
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
  # A name pair is accepted only if an overflow of that bathing water and
  # company lies within this distance of the SSRS location
  plausible_m = 10000,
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
  annual_summary_path = here::here(
    "data", "raw", "sas", "alerts_since_2019_annual_summary.xlsx"
  ),
  edm_path = here::here("data", "processed", "annual_return_edm.parquet"),
  lookup_path = here::here("data", "processed", "annual_return_lookup.parquet"),
  crosswalk_path = here::here(
    "data", "processed", "matched_events_annual_data", "site_group_crosswalk.parquet"
  ),
  # Output file paths
  out_crosswalk_csv = file.path(SAS_DIR, "ssrs_bathing_water_crosswalk.csv"),
  out_link = file.path(SAS_DIR, "site_group_ssrs_link.parquet"),
  out_status = file.path(SAS_DIR, "site_group_bw_status.parquet"),
  out_coverage = file.path(SAS_DIR, "ssrs_coverage.parquet")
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

#' Lower case, '&' -> 'and', drop everything but letters and digits
norm_strict <- function(x) {
  gsub("[^a-z0-9]", "", tolower(gsub("&", " and ", x)))
}

#' Also drop generic words ("Par Sands Beach" vs "PAR SANDS"). Bracketed text is
#' kept, because it often names a different beach ("Paignton (Preston Sands)").
norm_loose <- function(x) {
  x <- tolower(x)
  x <- gsub("&", " and ", x)
  x <- gsub("\\b(beach|sands|the|main|central|bathing water)\\b", " ", x)
  gsub("[^a-z0-9]", "", x)
}

#' Compass words in a name, sorted ("Druridge Bay South" -> "south")
compass_words <- function(x) {
  x <- tolower(x)
  words <- regmatches(x, gregexpr("\\b(north|south|east|west)\\b", x))
  vapply(words, function(w) paste(sort(unique(w)), collapse = ","), character(1))
}

#' Split one EDM bathing_water entry into candidate names
#'
#' One overflow can list several bathing waters. The full string is kept too,
#' because some single names contain a comma ("Wharfe at Cromwheel, Ilkley").
split_bathing_water <- function(x) {
  parts <- strsplit(x, "\\s*(/|;|,|\\n|\\b(?i:and)\\b)\\s*", perl = TRUE)[[1]]
  out <- unique(trimws(c(x, parts)))
  out[nchar(out) >= 3]
}


# EDM Rows to Site Groups
############################################################

#' Annual Return EDM rows (study years) with their Site Group
#'
#' Maps each row's year-specific site ID to its Site Group.
#'
#' @return Tibble: site_id (Site Group), year, water_company, bathing_water.
load_edm_site_groups <- function() {
  builder <- new.env(parent = globalenv())
  source(
    here::here("scripts", "R", "03_data_enrichment", "create_unique_spill_sites.R"),
    local = builder
  )
  lookup <- arrow::read_parquet(CONFIG$lookup_path)
  crosswalk <- arrow::read_parquet(CONFIG$crosswalk_path)
  membership <- builder$build_canonical_membership(crosswalk, lookup) |>
    select("site_id", "site_id_canonical")

  year_cols <- paste0("site_id_", CONFIG$years)
  edm <- arrow::read_parquet(
    CONFIG$edm_path,
    col_select = c("year", "water_company", "bathing_water", all_of(year_cols))
  ) |>
    filter(.data$year %in% CONFIG$years)

  # Map each EDM row's own-year site ID to the canonical site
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
    # Non-breaking spaces ("St Annes ") survive trimws()
    mutate(bathing_water = trimws(gsub("\u00a0", " ", .data$bathing_water, fixed = TRUE))) |>
    select("site_id", "year", "water_company", "bathing_water")
}


# SSRS Locations and Name Crosswalk
############################################################

#' English SSRS locations that appear in the SAS spill extract
#'
#' @return Tibble with location_key, location_name, company, easting, northing.
load_feed_locations <- function() {
  feed <- arrow::read_parquet(CONFIG$spills_path,
                              col_select = c("location_key", "location_company")) |>
    count(.data$location_key, .data$location_company) |>
    slice_max(.data$n, by = "location_key", with_ties = FALSE) |>
    select("location_key", company = "location_company")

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

#' Match SSRS location names to EDM bathing-water names
#'
#' Exact key first, then the loose key for names without an exact match (compass
#' words must agree), plus `CONFIG$manual_pairs`. A pair is accepted only if the
#' company agrees and an overflow of that bathing water is within `plausible_m`,
#' which rejects namesakes ("St Marys Bay" in Kent and Devon).
#'
#' @param locations Tibble from `load_feed_locations()`.
#' @param bw_groups Tibble: bw_name, site_id, water_company, easting, northing.
#' @return Tibble of candidate pairs with `accepted`.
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
  # Still subject to the company and distance check below
  manual <- CONFIG$manual_pairs |>
    filter(.data$bw_name %in% bw_names$bw_name) |>
    inner_join(ssrs, by = "location_name") |>
    mutate(match_type = "manual")

  pairs <- bind_rows(exact, loose, manual) |>
    select("location_key", "location_name", "company", "easting", "northing",
           "bw_name", "match_type")

  # Nearest same-company Site Group of each bathing water, from the SSRS point
  checked <- pairs |>
    inner_join(
      select(bw_groups, "bw_name", "water_company", sg_e = "easting", sg_n = "northing"),
      by = "bw_name", relationship = "many-to-many"
    ) |>
    mutate(
      # Bristol Water only supplies water, the sewers there are Wessex Water's
      same_company = .data$water_company ==
        dplyr::if_else(.data$company == "Bristol Water", "Wessex Water", .data$company),
      d = sqrt((.data$sg_e - .data$easting)^2 + (.data$sg_n - .data$northing)^2)
    ) |>
    summarise(
      min_dist_same_company_m = suppressWarnings(min(.data$d[.data$same_company])),
      companies = paste(sort(unique(.data$water_company)), collapse = "; "),
      .by = c("location_key", "location_name", "company", "bw_name", "match_type")
    ) |>
    mutate(
      accepted = is.finite(.data$min_dist_same_company_m) &
        .data$min_dist_same_company_m <= CONFIG$plausible_m,
      min_dist_same_company_m = round(dplyr::if_else(
        is.finite(.data$min_dist_same_company_m), .data$min_dist_same_company_m, NA_real_
      ))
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

#' Classify Site Groups and list their SSRS locations
#'
#' Status over the 2021-2024 EDM rows, as the Ever-Observed Designated-Water
#' Indicator (CONCEPTS.md), in this order:
#'   linked: names a bathing water with an SSRS location
#'   no_ssrs: names only bathing waters without an SSRS location
#'   unknown: names none, and a row is TBC or a year has no row
#'   not_designated: blank, "0" or "Not Applicable" in every year
#'
#' @return List with `link` (site_id, location_key) and `status`.
build_site_group_link <- function(edm_rows, crosswalk_pairs) {
  accepted <- filter(crosswalk_pairs, .data$accepted) |>
    distinct(.data$bw_name, .data$location_key)

  rows <- edm_rows |>
    mutate(
      bw = trimws(.data$bathing_water),
      bw_class = dplyr::case_when(
        tolower(dplyr::coalesce(.data$bw, "")) %in% CONFIG$not_designated ~ "not_designated",
        tolower(.data$bw) %in% CONFIG$unknown_values ~ "unknown",
        TRUE ~ "named"
      )
    )

  link <- rows |>
    filter(.data$bw_class == "named") |>
    distinct(.data$site_id, .data$bw) |>
    mutate(bw_name = purrr::map(.data$bw, split_bathing_water)) |>
    tidyr::unnest("bw_name") |>
    inner_join(accepted, by = "bw_name", relationship = "many-to-many") |>
    distinct(.data$site_id, .data$location_key)

  status <- rows |>
    summarise(
      any_named = any(.data$bw_class == "named"),
      any_unknown = any(.data$bw_class == "unknown") |
        dplyr::n_distinct(.data$year) < length(CONFIG$years),
      .by = "site_id"
    ) |>
    mutate(bw_status = dplyr::case_when(
      .data$site_id %in% link$site_id ~ "linked",
      .data$any_named ~ "no_ssrs",
      .data$any_unknown ~ "unknown",
      TRUE ~ "not_designated"
    )) |>
    select("site_id", "bw_status")

  # Site Groups with no EDM row in the study years
  all_groups <- arrow::read_parquet(CONFIG$crosswalk_path, col_select = "site_id") |>
    distinct()
  status <- all_groups |>
    left_join(status, by = "site_id") |>
    mutate(bw_status = dplyr::coalesce(.data$bw_status, "unknown"))

  stopifnot(!anyDuplicated(status$site_id), all(link$site_id %in% status$site_id))
  list(link = link, status = status)
}


# SSRS Coverage Mask
############################################################

#' SSRS location-years on the platform
#'
#' Covered if the SAS annual summary has a row that year (rows exist even with
#' zero spills) or the spill extract has a spill there. Outside coverage,
#' notifications are unknown, not zero.
#'
#' @param locations Feed locations to cover (from `load_feed_locations()`).
#' @return Tibble: location_key, year.
build_coverage <- function(locations) {
  annual <- readxl::read_excel(CONFIG$annual_summary_path, sheet = "Alerts Per Location") |>
    transmute(k = norm_strict(.data$Column1), year = as.integer(.data$year)) |>
    distinct()
  from_summary <- locations |>
    transmute(.data$location_key, k = norm_strict(.data$location_name)) |>
    inner_join(annual, by = "k", relationship = "many-to-many") |>
    select("location_key", "year")

  from_spills <- arrow::read_parquet(CONFIG$spills_path,
                                     col_select = c("location_key", "spill_start")) |>
    filter(.data$location_key %in% locations$location_key) |>
    transmute(.data$location_key, year = as.integer(format(.data$spill_start, "%Y"))) |>
    filter(!is.na(.data$year))

  coverage <- bind_rows(from_summary, from_spills) |>
    distinct() |>
    filter(.data$year >= min(CONFIG$years), .data$year <= max(CONFIG$years)) |>
    arrange(.data$location_key, .data$year)

  cat(sprintf("  Feed locations found in the annual summary: %d of %d\n",
              n_distinct(from_summary$location_key), nrow(locations)))
  cat("  Covered feed locations by year:\n")
  print(count(coverage, .data$year))
  coverage
}


# Main Workflow
############################################################
main <- function() {
  initialise_environment()

  cat("Loading EDM rows and Site Groups...\n")
  edm_rows <- load_edm_site_groups()

  # All coordinates of each Site Group, because members can sit far apart
  group_xy <- arrow::read_parquet(CONFIG$crosswalk_path,
                                  col_select = c("site_id", "easting", "northing")) |>
    filter(!is.na(.data$easting)) |>
    distinct()
  bw_groups <- edm_rows |>
    filter(!is.na(.data$bathing_water),
           !tolower(trimws(.data$bathing_water)) %in%
             c(CONFIG$not_designated, CONFIG$unknown_values)) |>
    distinct(.data$site_id, .data$water_company, .data$bathing_water) |>
    mutate(bw_name = purrr::map(.data$bathing_water, split_bathing_water)) |>
    tidyr::unnest("bw_name") |>
    distinct(.data$bw_name, .data$site_id, .data$water_company) |>
    inner_join(group_xy, by = "site_id", relationship = "many-to-many")

  cat("Matching SSRS locations to bathing-water names...\n")
  locations <- load_feed_locations()
  crosswalk_pairs <- match_bathing_water_names(locations, bw_groups)
  n_linked_locations <- n_distinct(crosswalk_pairs$location_key[crosswalk_pairs$accepted])
  cat(sprintf("  SSRS feed locations (England): %d, matched to a bathing water: %d (%.0f%%)\n",
              nrow(locations), n_linked_locations, 100 * n_linked_locations / nrow(locations)))
  print(count(distinct(crosswalk_pairs, .data$location_key, .data$match_type, .data$accepted),
              .data$match_type, .data$accepted))

  cat("Linking Site Groups to SSRS locations...\n")
  linked <- build_site_group_link(edm_rows, crosswalk_pairs)
  cat("  Site Groups by bathing-water status:\n")
  print(count(linked$status, .data$bw_status))
  cat(sprintf("  Site Group -> SSRS pairs: %d (%d Site Groups, %d SSRS locations)\n",
              nrow(linked$link), n_distinct(linked$link$site_id),
              n_distinct(linked$link$location_key)))

  cat("Building SSRS coverage mask...\n")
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
