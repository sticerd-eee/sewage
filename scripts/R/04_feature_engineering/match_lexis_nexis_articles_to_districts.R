# ==============================================================================
# LexisNexis Article Districts
# ==============================================================================
#
# Purpose: Match each LexisNexis article's accepted English event locations to
#          May 2025 local authority districts and write an article-district
#          table with the supporting mention evidence.
#
# Author: Jacopo Olivieri
# Date: 2026-10-22
# Date Modified: 2026-12-07
#
# Inputs:
#   - <export-dir>/mention_decisions.parquet
#   - <export-dir>/reference_links.parquet
#   - <export-dir>/reference_places.gpkg
#   - <export-dir>/run_info.json
#   - data/raw/shapefiles/local_authorities_uk_bgc/LAD_MAY_2025_UK_BGC_V2.shp
#
# Outputs:
#   - data/processed/lexis_nexis/article_districts.parquet
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.", call. = FALSE)
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "lexis_nexis_runs.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "lexis_nexis_location_resolution.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "dplyr",
  "jsonlite",
  "sf",
  "tidyr"
)

# Configuration
############################################################

# Spatial matching thresholds: minimum overlap share and point snap distance (metres).
MIN_OVERLAP_SHARE <- 0.05
SNAP_METRES <- 2000

# Eligible place levels finer than a district (excluding counties, regions,
# countries, and company areas); local authorities count only at district level.
PLACE_TYPES <- c(
  "asset", "beach", "landmark", "street", "settlement", "informal_area", "water_body"
)
DISTRICT_LEVELS <- "\\b(district|borough|unitary)\\b"

# Rivers and other linear waters require WFD geometry so gazetteer points do not
# misplace multi-district watercourses; bays and lakes remain eligible.
LINEAR_WATER_LEVELS <- paste0(
  "\\b(river|stream|watercourse|brook|beck|burn|",
  "canal|waterway|sea|channel|estuary|tidal)\\b"
)

CONFIG <- list(
  export_dir = "",
  districts = here::here(
    "data", "raw", "shapefiles", "local_authorities_uk_bgc", "LAD_MAY_2025_UK_BGC_V2.shp"
  ),
  output = here::here("data", "processed", "lexis_nexis", "article_districts.parquet")
)

# Inputs
############################################################

# Read the location export tables and combine all GeoPackage layers in EPSG:27700.
read_location_inputs <- function(directory) {
  gpkg <- file.path(directory, "reference_places.gpkg")
  geoms <- lapply(sf::st_layers(gpkg)$name, \(layer) {
    sf::st_read(gpkg, layer = layer, quiet = TRUE)[c("entity_id", "source")]
  })
  list(
    mentions = arrow::read_parquet(
      file.path(directory, "mention_decisions.parquet"),
      col_select = c(
        "mention_id", "article_id", "canonical_name", "place_level",
        "event_location_acceptance", "event_locality_scope"
      )
    ),
    links = arrow::read_parquet(
      file.path(directory, "reference_links.parquet"),
      col_select = c("mention_id", "entity_id")
    ),
    geoms = sf::st_transform(dplyr::bind_rows(geoms), 27700),
    info = jsonlite::read_json(file.path(directory, "run_info.json"))
  )
}

# District assignment
############################################################

# Match reference geometries to districts by spatial overlap share or point snapping.
# Evaluate across all UK districts before filtering to England so cross-border places
# do not inflate English shares or snap across the border.
match_reference_districts <- function(geoms, districts) {
  # Record dimension before intersection so boundary-touching lines or polygons get zero size.
  geoms$dimension <- as.integer(st_dimension(geoms))
  overlap <- st_intersection(
    st_set_agr(geoms, "constant"),
    st_set_agr(districts, "constant")
  )
  hits <- st_drop_geometry(overlap) |>
    mutate(size = case_when(
      dimension == 0L ~ 1,
      dimension == 1L ~ as.numeric(st_length(overlap)),
      TRUE ~ as.numeric(st_area(overlap))
    )) |>
    mutate(share = size / sum(size), .by = entity_id) |>
    filter(share >= MIN_OVERLAP_SHARE) |>
    transmute(entity_id, LAD25CD, method = "overlap", share)

  # Only unmatched points snap to the nearest UK district within SNAP_METRES.
  outside <- filter(geoms, dimension == 0L, !entity_id %in% overlap$entity_id)
  nearest <- districts[st_nearest_feature(outside, districts), ]
  snapped <- tibble(
    entity_id = outside$entity_id,
    LAD25CD = nearest$LAD25CD,
    method = "snap",
    share = 1
  ) |>
    filter(as.numeric(st_distance(outside, nearest, by_element = TRUE)) <= SNAP_METRES)

  bind_rows(hits, snapped) |>
    filter(startsWith(LAD25CD, "E"))
}

# Keep accepted English event mentions at eligible sub-district or district levels,
# dropping whole-city "London" (while keeping independent borough or place mentions
# such as Westminster) and requiring WFD geometry for linear waters.
assign_article_districts <- function(mentions, links, geoms, districts) {
  eligible <- mentions |>
    filter(
      event_location_acceptance == "accepted",
      event_locality_scope == "england",
      canonical_name != "London"
    ) |>
    mutate(
      level = vapply(place_level, decision_location_level, character(1), USE.NAMES = FALSE),
      wording = tolower(chartr("_-", "  ", place_level))
    ) |>
    filter(
      level %in% PLACE_TYPES |
        (level == "local_authority" & grepl(DISTRICT_LEVELS, wording))
    ) |>
    inner_join(links, by = "mention_id") |>
    inner_join(st_drop_geometry(geoms), by = "entity_id") |>
    filter(
      source == "wfd" |
        !(level == "water_body" & grepl(LINEAR_WATER_LEVELS, wording))
    )

  hits <- match_reference_districts(
    filter(geoms, entity_id %in% eligible$entity_id),
    districts
  )
  # Many-to-many is expected: one place can span districts and several mentions can share it.
  eligible |>
    inner_join(hits, by = "entity_id", relationship = "many-to-many") |>
    select(article_id, LAD25CD, mention_id, entity_id, method, share) |>
    arrange(article_id, LAD25CD, mention_id, entity_id) |>
    tidyr::nest(evidence = c(mention_id, entity_id, method, share))
}

# Main
############################################################

main <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  check_required_packages(REQUIRED_PACKAGES)
  suppressPackageStartupMessages(library(dplyr))
  suppressPackageStartupMessages(library(sf))
  config <- lexis_options(args, config)
  if (!nzchar(config$export_dir)) stop("Supply --export-dir", call. = FALSE)

  inputs <- read_location_inputs(config$export_dir)
  # Keep all UK districts for cross-border denominators and repair any invalid
  # geometries before intersection.
  districts <- st_read(config$districts, quiet = TRUE)["LAD25CD"] |>
    st_transform(27700) |>
    st_make_valid()
  pairs <- assign_article_districts(inputs$mentions, inputs$links, inputs$geoms, districts)

  # Write with an explicit schema so empty exports preserve the nested evidence
  # structure, and record the source export and boundary file in Parquet metadata.
  evidence_type <- arrow::struct(
    mention_id = arrow::utf8(),
    entity_id = arrow::utf8(),
    method = arrow::utf8(),
    share = arrow::float64()
  )
  table <- arrow::arrow_table(
    pairs,
    schema = arrow::schema(
      article_id = arrow::utf8(),
      LAD25CD = arrow::utf8(),
      evidence = arrow::list_of(evidence_type)
    )
  )
  table$metadata$location_export <- json_key(inputs$info)
  table$metadata$district_boundaries <- basename(config$districts)

  dir.create(dirname(config$output), recursive = TRUE, showWarnings = FALSE)
  arrow::write_parquet(table, config$output)
  message(
    nrow(pairs), " article–district pairs from ", n_distinct(pairs$article_id), " articles."
  )
}

if (sys.nframe() == 0L) main()
