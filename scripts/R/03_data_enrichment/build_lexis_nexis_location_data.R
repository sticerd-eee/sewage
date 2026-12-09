# ==============================================================================
# LexisNexis Reviewed Location Data
# ==============================================================================
#
# Purpose: Combine direct and LLM-assisted location matches into the final
#          geolocated mention and event dataset, attaching official geographic
#          features (points, lines or polygons) to each matched place. Unclear
#          matches stay unmatched; runs offline unless --fetch-imports=true.
#
# Author: Jacopo Olivieri
# Date: 2026-10-21
# Date Modified: 2026-12-07
#
# Inputs:
#   - <run-dir>/run_info.json (automatically resolves <match-dir> and <search-dir>)
#   - <run-dir>/articles/<article-id>/input_manifest.json
#   - <run-dir>/articles/<article-id>/lifecycle.json
#   - <match-dir>/mention_resolution.parquet
#   - <match-dir>/resolved_places.parquet
#   - <match-dir>/retrieved_reference_records.parquet
#   - <match-dir>/reference_places.gpkg
#   - <search-dir>/run_info.json
#   - <search-dir>/location_candidates.parquet - Plus saved OSM responses
#   - <cache-dir>/import_receipt.json - Optional GBPN cache and archived GBPN*.html
#
# Outputs:
#   - <output-dir>/mention_decisions.parquet - One row per extracted mention
#   - <output-dir>/reference_entities.parquet - One row per linked source identity
#   - <output-dir>/reference_links.parquet - Mention-to-entity links with OSM hashes
#   - <output-dir>/reference_geometry_index.parquet - Feature metadata and POINT lon/lat
#   - <output-dir>/context_links.parquet - Unresolved mentions paired with located siblings
#   - <output-dir>/event_locations.parquet - One row per article-event summary
#   - <output-dir>/reference_places.gpkg - EPSG:4326 point, line and area layers
#   - <output-dir>/run_info.json
#   - <run-dir>/reference_import_cache.json - Written when binding an import cache
#   - <cache-dir>/import_receipt.json - Written with GBPN*.html when --fetch-imports=true
#   - output/log/build_lexis_nexis_location_data.log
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
  "curl",
  "dplyr",
  "jsonlite",
  "logger",
  "purrr",
  "sf",
  "tibble",
  "xml2"
)

LOG_FILE <- here::here("output", "log", "build_lexis_nexis_location_data.log")

# Configuration
############################################################

MENTION_KEYS <- c("mention_id", "article_id", "event_index", "name", "type", "role")

# Split mixed reference geometries into typed GeoPackage layers.
GEOMETRY_LAYERS <- list(
  reference_points = c("POINT", "MULTIPOINT"),
  reference_lines = c("LINESTRING", "MULTILINESTRING"),
  reference_areas = c("POLYGON", "MULTIPOLYGON")
)

# Canonical Gazetteer of British Place Names URL; group 2 is the numeric GBPN ID.
GAZETTEER_PAGE <- "^https://(www[.])?gazetteer[.]org[.]uk/place/[^/?#]+_([0-9]+)$"

CONFIG <- list(log_file = LOG_FILE)

# Parse CLI flags (--run-dir and unused --output-dir required; offline unless --fetch-imports=true).
parse_args <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  opts <- lexis_options(args, list(
    run_dir = "",
    output_dir = "",
    cache_dir = "",
    fetch_imports = "false"
  ))
  if (!nzchar(opts$run_dir)) stop("Supply --run-dir", call. = FALSE)
  if (!nzchar(opts$output_dir) || file.exists(opts$output_dir)) {
    stop("Choose an unused --output-dir", call. = FALSE)
  }
  if (!opts$fetch_imports %in% c("true", "false")) {
    stop("--fetch-imports is true or false", call. = FALSE)
  }
  opts$fetch_imports <- opts$fetch_imports == "true"
  opts$run_dir <- normalizePath(opts$run_dir, mustWork = TRUE)
  utils::modifyList(config, opts)
}

# Source identities
############################################################

location_text <- function(x) {
  if (is.null(x) || !length(x) || is.na(x[1])) NA_character_ else as.character(x[1])
}

data_frame_rows <- function(data) {
  lapply(seq_len(nrow(data)), function(i) as.list(data[i, , drop = FALSE]))
}

# Map Gazetteer feature classes and model place levels onto coarse families for
# import-compatibility checks.
location_feature_family <- function(x) {
  x <- tolower(gsub("[ -]", "_", x %||% ""))
  area <- "settlement|suburb|town|village|informal_area|^area$|region|local_authority|country"
  if (grepl("catchment", x)) return("catchment")
  if (grepl("river|stream|brook|water_body|watercourse|lake|named_stream", x)) return("water")
  if (grepl(area, x)) return("area")
  if (grepl("street|road", x)) return("street")
  if (grepl("asset|works|station|facility", x)) return("asset")
  x
}

# A cached import stands for a web proposal only when its provenance, identity,
# feature family and WGS84 (EPSG:4326) coordinates match the decision.
validate_location_import <- function(record, decision) {
  required <- c(
    "source", "source_native_id", "name", "feature_class", "source_url", "licence",
    "vintage", "geometry_meaning", "evidence_sha256"
  )
  complete <- all(vapply(record[required], location_nonempty_string, logical(1)))
  if (!isTRUE(record$verified) || !complete) {
    stop("Import requires an independently verified source record and provenance.")
  }
  if (!identical(record$name, decision$canonical_name) ||
      !identical(record$source_url, decision$web_proposal$source_url) ||
      !identical(record$source_native_id, decision$web_proposal$source_native_id)) {
    stop("Cached import does not identify the selected source proposal.")
  }
  if (!identical(location_feature_family(record$feature_class),
                 location_feature_family(decision$place_level))) {
    stop("Imported feature does not match the supported place type.")
  }
  if (!is.null(record$longitude) || !is.null(record$latitude)) {
    valid <- identical(record$crs, "EPSG:4326") && is.finite(record$longitude) &&
      is.finite(record$latitude) && abs(record$longitude) <= 180 && abs(record$latitude) <= 90
    if (!valid) stop("Invalid source coordinates/CRS.")
  }
  invisible(TRUE)
}

# A supplied candidate without a record among the retrieved reference records.
supplied_identity_record <- function(candidate) {
  tibble::tibble(
    entity_id = candidate$candidate_id, source = candidate$source, name = candidate$name,
    entity_class = candidate$feature_class,
    country = location_text(candidate$country), qualifiers = location_text(candidate$locality),
    vintage = location_text(candidate$vintage), geometry_meaning = candidate$geometry_meaning,
    provenance = candidate$provenance, record_status = "supplied_identity_geometry_unavailable"
  )
}

# Verified source-entity record built from an archived Gazetteer import.
imported_record <- function(import, entity_id) {
  tibble::tibble(
    entity_id = entity_id, source = import$source, native_id = import$source_native_id,
    name = import$name,
    entity_class = import$feature_class, country = import$country,
    qualifiers = import$locality, vintage = import$vintage,
    geometry_meaning = import$geometry_meaning, source_url = import$source_url,
    licence = import$licence, evidence_sha256 = import$evidence_sha256,
    record_status = "verified_import"
  )
}

# A proposal is specific to its mention until a source record is imported for it.
proposal_record <- function(decision, entity_id) {
  proposal <- decision$web_proposal
  tibble::tibble(
    entity_id = entity_id, source = "web_proposal",
    native_id = location_text(proposal$source_native_id), name = decision$canonical_name,
    entity_class = proposal$feature_type, country = location_text(proposal$country),
    qualifiers = location_text(proposal$locality), source_url = proposal$source_url,
    geometry_meaning = "unavailable; proposal awaiting independent source import",
    record_status = "proposal"
  )
}

# Build a single-row WGS84 (EPSG:4326) sf point for an OSM or Gazetteer entity.
reference_point <- function(entity_id, crs, longitude, latitude) {
  sf::st_sf(
    entity_id = entity_id, geometry_id = paste0(entity_id, ":geometry"), source_crs = crs,
    geometry = sf::st_sfc(sf::st_point(c(longitude, latitude)), crs = 4326)
  )
}

# Decision projection and export tables
############################################################

# The supplied source record chosen for each accepted mention, including its search receipt.
selected_location_candidates <- function(results, inputs) {
  selected <- list()
  for (state in results) {
    if (!state$state %in% c("validated", "completed_partial")) next
    bundles <- inputs[[state$article_id]]$candidate_bundles
    for (decision in state$model_response$decisions) {
      if (!is.list(decision) || !identical(decision$selection, "supplied_candidate")) next
      id <- decision$mention_id
      if (length(id) != 1L ||
          !identical(state$acceptance_dispositions[[id]]$identity_acceptance, "accepted")) next
      candidates <- bundles[[id]]$candidates
      index <- match(decision$selected_candidate_id, vapply(candidates, `[[`, "", "candidate_id"))
      if (length(index) != 1L || is.na(index)) stop("Selected candidate absent for ", id)
      selected[[id]] <- candidates[[index]]
    }
  }
  selected
}

# Project reviewed decisions onto the full mention table, preserve direct
# matches, link identified places to source entities and geometry, and derive
# context links and event summaries.
project_location_exports <- function(baseline, baseline_links, results, inputs, records,
                                     geometry, imports = list(), run_id,
                                     selected = selected_location_candidates(results, inputs)) {
  # 1. Guard key uniqueness and initialise one row per baseline mention.
  if (anyDuplicated(baseline$mention_id) || anyDuplicated(records$entity_id)) {
    stop("Duplicate source/mention keys.")
  }
  if (nrow(geometry) && any(!geometry$entity_id %in% records$entity_id)) {
    stop("Geometry lacks source record.")
  }
  # Update plain columns by their precomputed row indexes, then build the tibble once.
  mentions <- as.list(dplyr::mutate(
    baseline[MENTION_KEYS],
    processing_state = "unprocessed",
    identity_status = "unprocessed",
    identity_acceptance = "unprocessed",
    event_location_acceptance = "unprocessed",
    canonical_name = NA_character_,
    place_level = NA_character_,
    entity_scope = NA_character_,
    event_locality_scope = NA_character_,
    country = NA_character_,
    locality = NA_character_,
    geometry_limitation = NA_character_,
    source_evidence_json = NA_character_,
    origin_run_id = NA_character_,
    geometry_status = "missing"
  ))
  links <- list()
  entities <- list()
  imported_geometry <- list()
  import_ids <- vapply(imports, `[[`, "", "mention_id")
  if (anyDuplicated(import_ids)) stop("Multiple verified imports for one mention.")
  names(imports) <- import_ids

  # 2. Overlay reviewed article states and per-mention decisions onto queued
  # mentions; pending_review rows leave origin_run_id as NA.
  basis <- rep("direct_match", nrow(baseline))
  for (state in results) {
    targets <- unlist(
      state$target_mention_ids %||% names(state$acceptance_dispositions), use.names = FALSE
    )
    origin <- state$origin_run_id %||% run_id
    idx <- setNames(match(targets, mentions$mention_id), targets)
    mentions$processing_state[idx] <- state$state
    mentions$origin_run_id[idx] <- origin
    method <- unlist(state$decision_basis, use.names = TRUE)
    basis[idx] <- if (length(method)) method[mentions$mention_id[idx]] else "model_decision"
    pending <- idx[basis[idx] == "pending_review" | state$state == "pending_review"]
    mentions$processing_state[pending] <- "pending_review"
    mentions$identity_status[pending] <- "pending_review"
    mentions$identity_acceptance[pending] <- "pending_review"
    mentions$event_location_acceptance[pending] <- "pending_review"
    mentions$origin_run_id[pending] <- NA_character_
    if (!state$state %in% c("validated", "completed_partial")) next

    dispositions <- state$acceptance_dispositions
    invalid <- names(dispositions)[vapply(dispositions, function(disposition) {
      identical(disposition$identity_acceptance, "invalid")
    }, logical(1))]
    i <- match(invalid, mentions$mention_id)
    mentions$identity_status[i] <- "invalid"
    mentions$identity_acceptance[i] <- "invalid"
    mentions$event_location_acceptance[i] <- "invalid"
    mentions$origin_run_id[i] <- origin

    valid <- setdiff(targets, invalid)
    for (decision in state$model_response$decisions) {
      if (!is.list(decision) || length(decision$mention_id) != 1L ||
          !decision$mention_id %in% valid) {
        next
      }
      id <- decision$mention_id
      i <- idx[[id]]
      disposition <- dispositions[[id]]
      identity <- disposition$identity_acceptance
      identified <- identity %in% c("accepted", "pending_registry_import")
      mentions$identity_status[i] <- if (identified) "identified" else identity
      mentions$identity_acceptance[i] <- identity
      mentions$event_location_acceptance[i] <- disposition$event_location_acceptance
      mentions$canonical_name[i] <- location_text(decision$canonical_name)
      mentions$place_level[i] <- location_text(decision$place_level)
      mentions$entity_scope[i] <- location_text(decision$entity_scope)
      mentions$event_locality_scope[i] <- location_text(decision$event_locality_scope)
      mentions$geometry_limitation[i] <- location_text(decision$geometry_limitation)
      mentions$source_evidence_json[i] <- json_key(decision$source_evidence)
      mentions$origin_run_id[i] <- origin
      if (!identified) next

      # Link identified mentions to a supplied candidate, verified GBPN import,
      # or run-scoped proposal.
      if (identical(decision$selection, "supplied_candidate")) {
        candidate <- selected[[id]]
        mentions$country[i] <- location_text(candidate$country)
        mentions$locality[i] <- location_text(candidate$locality)
        links[[id]] <- list(entity_id = candidate$candidate_id, link_kind = "supplied")
      } else if (identical(decision$selection, "web_proposal")) {
        mentions$country[i] <- location_text(decision$web_proposal$country)
        mentions$locality[i] <- location_text(decision$web_proposal$locality)
        import <- imports[[id]]
        if (!is.null(import)) {
          validate_location_import(import, decision)
          entity_id <- paste0(import$source, ":", import$source_native_id)
          entities[[entity_id]] <- imported_record(import, entity_id)
          links[[id]] <- list(entity_id = entity_id, link_kind = "verified_import")
          if (!is.null(import$longitude)) {
            imported_geometry[[entity_id]] <- reference_point(
              entity_id, import$crs, import$longitude, import$latitude
            )
          }
        } else {
          entity_id <- paste0("proposal:", run_id, ":", id)
          entities[[entity_id]] <- proposal_record(decision, entity_id)
          links[[id]] <- list(entity_id = entity_id, link_kind = "proposal")
        }
      }
    }
  }
  mentions$decision_basis <- basis
  mentions <- tibble::as_tibble(mentions)

  # 3. Preserve mentions settled directly by the match run.
  untouched <- mentions$processing_state == "unprocessed" &
    baseline$status %in% c("resolved", "out_of_scope")
  resolved <- baseline$status[untouched] == "resolved"
  mentions$processing_state[untouched] <- "baseline_preserved"
  mentions$identity_status[untouched] <- ifelse(resolved, "identified", "baseline_out_of_scope")
  mentions$identity_acceptance[untouched] <- ifelse(
    resolved, "baseline_resolved", "baseline_out_of_scope"
  )
  mentions$event_location_acceptance[untouched] <- "baseline_preserved"

  # 4. Assemble reference_links and deduplicated reference_entities (separating
  # retrieved source records from geometry-less supplied identities).
  link_table <- tibble::tibble(
    mention_id = as.character(names(links)), entity_id = unname(vapply(links, `[[`, "", "entity_id")),
    link_kind = unname(vapply(links, `[[`, "", "link_kind"))
  )
  supplied <- which(link_table$link_kind == "supplied")
  available <- link_table$entity_id[supplied] %in% records$entity_id
  link_table$link_kind[supplied] <- ifelse(available, "supplied_source_record", "supplied_identity")
  missing <- link_table[supplied[!available], ]
  for (i in which(!duplicated(missing$entity_id))) {
    entities[[missing$entity_id[i]]] <- supplied_identity_record(selected[[missing$mention_id[i]]])
  }
  if (nrow(baseline_links)) {
    direct <- baseline_links[baseline_links$mention_id %in% mentions$mention_id[untouched],
                             c("mention_id", "entity_id"), drop = FALSE]
    if (any(!direct$entity_id %in% records$entity_id)) stop("Direct match lacks a source record.")
    link_table <- dplyr::bind_rows(link_table, dplyr::mutate(direct, link_kind = "baseline_preserved"))
  }
  link_table <- dplyr::distinct(link_table)
  ids <- unique(link_table$entity_id)
  entity_table <- dplyr::bind_rows(c(list(records[records$entity_id %in% ids, , drop = FALSE]),
                                     unname(entities)))
  entity_table <- entity_table[match(ids, entity_table$entity_id), , drop = FALSE]

  # 5. Filter and augment reference geometry, backfill missing metadata from
  # entity_table, and extract lon/lat coordinates for POINT geometries only.
  geometry <- dplyr::bind_rows(c(list(geometry), unname(imported_geometry)))
  geometry <- geometry[geometry$entity_id %in% link_table$entity_id, ]
  if (anyDuplicated(geometry$geometry_id)) stop("Duplicate geometry IDs.")
  # A geometry without its own description takes the one of its source record.
  described <- entity_table[match(geometry$entity_id, entity_table$entity_id), , drop = FALSE]
  for (field in c("name", "source", "vintage", "geometry_meaning")) {
    if (!field %in% names(geometry)) geometry[[field]] <- rep(NA_character_, nrow(geometry))
    missing <- is.na(geometry[[field]]) | !nzchar(geometry[[field]])
    geometry[[field]][missing] <- described[[field]][missing]
  }
  if (anyNA(geometry$source) || anyNA(geometry$geometry_meaning) ||
      !all(nzchar(geometry$source)) || !all(nzchar(geometry$geometry_meaning))) {
    stop("Geometry lacks source metadata.")
  }

  geometry_index <- sf::st_drop_geometry(geometry)
  geometry_index$geometry_type <- as.character(sf::st_geometry_type(geometry))
  geometry_index$longitude <- rep(NA_real_, nrow(geometry_index))
  geometry_index$latitude <- geometry_index$longitude
  points <- which(geometry_index$geometry_type == "POINT")
  if (length(points)) {
    xy <- sf::st_coordinates(geometry[points, ])
    geometry_index$longitude[points] <- xy[, 1]
    geometry_index$latitude[points] <- xy[, 2]
  }
  with_geometry <- link_table$mention_id[link_table$entity_id %in% geometry_index$entity_id]
  mentions$geometry_status[mentions$mention_id %in% with_geometry] <- "available"

  # 6. Derive same-event context links (unresolved -> identified siblings) and
  # per-event identification and geometry summary counts.
  keys <- c("mention_id", "article_id", "event_index")
  located <- mentions[mentions$identity_status == "identified", keys]
  settled <- c("identified", "unprocessed", "baseline_out_of_scope")
  unresolved <- mentions[!mentions$identity_status %in% settled, keys]
  context <- merge(
    unresolved, located, by = c("article_id", "event_index"), suffixes = c("", "_context")
  )
  events <- mentions |>
    dplyr::group_by(.data$article_id, .data$event_index) |>
    dplyr::summarise(
      mentions = dplyr::n(),
      identified_mentions = sum(.data$identity_status == "identified"),
      mentions_with_geometry = sum(.data$geometry_status == "available"),
      accepted_event_locations = sum(.data$event_location_acceptance == "accepted"),
      .groups = "drop"
    )
  list(
    mention_decisions = mentions, reference_entities = entity_table,
    reference_links = link_table, reference_geometry_index = geometry_index,
    context_links = tibble::as_tibble(context), event_locations = events, geometry = geometry
  )
}

# Reference geometry
############################################################

# Read only the linked entity_ids from every layer of the match run's
# reference_places.gpkg, normalising the geometry column to "geometry".
read_location_reference_geometry <- function(match_dir, entity_ids) {
  gpkg <- file.path(match_dir, "reference_places.gpkg")
  if (!length(entity_ids)) {
    return(sf::st_sf(
      entity_id = character(), geometry_id = character(), source_crs = character(),
      geometry = sf::st_sfc(crs = 4326)
    ))
  }
  if (!file.exists(gpkg)) stop("Missing match geometry: ", gpkg, call. = FALSE)
  quoted <- paste0("'", gsub("'", "''", entity_ids, fixed = TRUE), "'")
  where <- paste0("entity_id IN (", paste(quoted, collapse = ","), ")")
  layers <- lapply(sf::st_layers(gpkg)$name, function(layer) {
    features <- sf::st_read(
      gpkg, query = paste0('SELECT * FROM "', layer, '" WHERE ', where), quiet = TRUE
    )
    names(features)[names(features) == attr(features, "sf_column")] <- "geometry"
    sf::st_geometry(features) <- "geometry"
    # Each source record is its own entity, and its meaning is on the record.
    features[setdiff(names(features), c("source_record_id", "geometry_role"))]
  })
  dplyr::bind_rows(layers)
}

# Verify an OSM candidate against its saved HTTP 200 Nominatim response using
# exact character comparison of lat/lon; return NULL if unconfirmed.
verified_osm_location_reference <- function(row, receipt, receipt_sha256) {
  if (!identical(row$source, "osm") || !identical(receipt$source, "osm") ||
      receipt$http_status != 200L) {
    return(NULL)
  }
  matches <- Filter(function(x) {
    native <- format(x$osm_id, scientific = FALSE, trim = TRUE)
    identical(paste0(x$osm_type, ":", native), row$candidate_id)
  }, receipt$response)
  if (length(matches) != 1L) return(NULL)
  x <- matches[[1]]
  if (!identical(as.character(x$lat), as.character(row$latitude)) ||
      !identical(as.character(x$lon), as.character(row$longitude)) ||
      !location_nonempty_string(x$licence)) {
    return(NULL)
  }
  lat <- suppressWarnings(as.numeric(x$lat))
  lon <- suppressWarnings(as.numeric(x$lon))
  if (!is.finite(lat) || !is.finite(lon) || abs(lat) > 90 || abs(lon) > 180) return(NULL)
  id <- paste0("osm:", row$candidate_id)
  meaning <- paste(
    "source search representative point;",
    "not an incident point, facility footprint or feature boundary"
  )
  record <- tibble::tibble(
    entity_id = id, source = "osm", native_id = row$candidate_id,
    name = x$name %||% row$name, entity_class = paste(x$category, x$type, sep = "/"),
    country = location_text(row$country), qualifiers = location_text(x$display_name),
    vintage = receipt$retrieved_utc, geometry_meaning = meaning,
    source_url = paste0("https://www.openstreetmap.org/", sub(":", "/", row$candidate_id)),
    licence = x$licence, evidence_sha256 = receipt_sha256,
    record_status = "verified_saved_retrieval"
  )
  list(record = record, geometry = reference_point(id, "EPSG:4326", lon, lat))
}

# OSM candidates are the only external candidates with coordinates. Deduplicate
# records/geometries to 1 row per entity_id (checking receipt consistency) while
# keeping evidence at (mention_id, entity_id) grain for reference_links.
read_location_external_geometry <- function(paths, selected) {
  osm <- Filter(function(x) identical(x$source, "osm"), selected)
  evidence <- tibble::tibble(
    mention_id = as.character(names(osm)),
    entity_id = unname(vapply(osm, `[[`, "", "candidate_id")),
    osm_receipt = sub("^deterministic_external:responses/", "",
                      unname(vapply(osm, `[[`, "", "provenance")))
  )
  receipts <- unique(evidence$osm_receipt)
  evidence$osm_receipt_sha256 <- rep(NA_character_, nrow(evidence))
  records <- list()
  geometries <- list()
  if (length(receipts)) {
    candidates <- arrow::read_parquet(file.path(paths$search_dir, "location_candidates.parquet")) |>
      dplyr::filter(provider == "osm") |>
      dplyr::mutate(source = provider, entity_id = paste0("osm:", candidate_id), osm_receipt = receipt)
    # Preserve the location_candidates.parquet feature order when a feature's
    # first verified selection used a later receipt.
    feature_order <- unique(candidates$entity_id)
    candidates <- candidates |>
      dplyr::semi_join(evidence, by = c("entity_id", "osm_receipt")) |>
      dplyr::arrange(match(entity_id, feature_order)) |>
      dplyr::distinct(entity_id, osm_receipt, .keep_all = TRUE)
    if (nrow(candidates) != nrow(dplyr::distinct(evidence, entity_id, osm_receipt))) {
      stop("Selected OSM receipt is absent from the search candidates.")
    }
    files <- file.path(paths$response_dir, receipts)
    hashes <- setNames(file_sha256(files), receipts)
    evidence$osm_receipt_sha256 <- unname(hashes[evidence$osm_receipt])
    saved <- setNames(lapply(files, read_batch_response), receipts)
    for (row in data_frame_rows(candidates)) {
      id <- row$entity_id
      reference <- verified_osm_location_reference(
        row, saved[[row$receipt]], hashes[[row$receipt]]
      )
      if (is.null(reference)) stop("OSM receipt does not verify ", id, ": ", row$receipt)
      # Multiple receipts for the same OSM feature must agree on coordinates and metadata.
      if (!is.null(geometries[[id]])) {
        if (!identical(sf::st_coordinates(geometries[[id]]), sf::st_coordinates(reference$geometry))) {
          stop("Conflicting source coordinates for ", id, " in ", row$receipt)
        }
        fields <- c("name", "entity_class", "country")
        if (!identical(records[[id]][fields], reference$record[fields])) {
          stop("Conflicting OSM source descriptions for ", id, " in ", row$receipt)
        }
      } else {
        records[[id]] <- reference$record
        geometries[[id]] <- reference$geometry
      }
    }
  }
  list(records = dplyr::bind_rows(records), geometries = unname(geometries), evidence = evidence)
}

# Gazetteer imports
############################################################

# The place that a Gazetteer of British Place Names page describes in its structured data.
parse_verified_gazetteer_reference <- function(path, native_id, canonical_name) {
  document <- xml2::read_html(path)
  nodes <- xml2::xml_find_all(document, "//script[@type='application/ld+json']")
  places <- lapply(nodes, function(node) {
    jsonlite::fromJSON(xml2::xml_text(node), simplifyVector = FALSE)
  })
  places <- Filter(function(x) {
    identical(x[["@type"]], "Place") && identical(x$identifier, native_id)
  }, places)
  if (length(places) != 1L) stop("Source native identity not verified.")
  place <- places[[1]]
  if (!identical(place$name, canonical_name) ||
      !grepl("CC BY 4.0", xml2::xml_text(document), fixed = TRUE) ||
      !identical(place$geo[["@type"]], "GeoCoordinates")) {
    stop("Source name/coordinate/licence not verified.")
  }
  property <- function(name) {
    values <- Filter(function(x) identical(x$name, name), place$additionalProperty)
    if (length(values) != 1L) return(NA_character_)
    location_text(values[[1]]$value)
  }
  feature <- property("Feature Type")
  if (is.na(feature)) stop("Source feature type unavailable.")
  # GBPN JSON-LD omits Northern Ireland in addressCountry; Police Area identifies it.
  country <- if (identical(property("Police Area"), "Northern Ireland PA")) {
    "Northern Ireland"
  } else {
    place$address$addressCountry
  }
  list(
    name = place$name, feature_class = feature, country = country,
    locality = property("Council Area"), longitude = as.numeric(place$geo$longitude),
    latitude = as.numeric(place$geo$latitude)
  )
}

# Load and verify a cache's import_receipt.json offline: check run ownership,
# unique mention_ids, GBPN provenance, archived HTML SHA-256 and re-parsed fields.
read_location_imports <- function(cache_dir, run_dir = NULL) {
  path <- file.path(cache_dir, "import_receipt.json")
  if (!file.exists(path)) return(list())
  receipt <- read_batch_response(path)
  if (!is.null(run_dir) && !is.null(receipt$run_dir) &&
      !identical(normalizePath(receipt$run_dir, mustWork = FALSE), normalizePath(run_dir))) {
    stop("Source import cache belongs to a different run: ", path)
  }
  imports <- receipt$imports
  ids <- vapply(imports, `[[`, "", "mention_id")
  if (anyDuplicated(ids)) stop("Multiple verified imports for one mention in ", path)
  for (record in imports) {
    native <- record$source_native_id
    if (!identical(record$source, "gbpn") || !grepl(GAZETTEER_PAGE, record$source_url) ||
        !identical(native, paste0("GBPN", sub(GAZETTEER_PAGE, "\\2", record$source_url))) ||
        !identical(record$evidence_file, paste0(native, ".html")) ||
        !grepl("CC BY 4.0", record$licence, fixed = TRUE)) {
      stop("Gazetteer import does not identify its archived page: ", record$mention_id)
    }
    page <- file.path(cache_dir, record$evidence_file)
    if (!identical(file_sha256(page), record$evidence_sha256)) stop("Gazetteer page changed: ", page)
    place <- parse_verified_gazetteer_reference(page, native, record$name)
    for (field in names(place)) {
      if (!isTRUE(all.equal(place[[field]], record[[field]], tolerance = 0))) {
        stop("Archived Gazetteer ", field, " disagrees with its receipt: ", page)
      }
    }
  }
  imports
}

# A custom cache is recorded once so an offline replay can find the same source pages.
run_location_imports <- function(run_dir, cache_dir = "") {
  default <- file.path(run_dir, "reference_import_cache")
  marker <- file.path(run_dir, "reference_import_cache.json")
  if (file.exists(marker)) {
    saved <- read_batch_response(marker)
    bound <- if (identical(saved$cache_dir, "reference_import_cache")) default else saved$cache_dir
    if (nzchar(cache_dir) && !identical(normalizePath(cache_dir), normalizePath(bound))) {
      stop("Run already uses a different source import cache: ", marker)
    }
    path <- file.path(bound, "import_receipt.json")
    if (!identical(file_sha256(path), saved$receipt_sha256)) stop("Source import receipt changed: ", path)
    return(read_location_imports(bound, run_dir))
  }
  if (!nzchar(cache_dir)) return(read_location_imports(default, run_dir))
  cache_dir <- normalizePath(cache_dir, mustWork = TRUE)
  path <- file.path(cache_dir, "import_receipt.json")
  hash <- file_sha256(path)
  imports <- read_location_imports(cache_dir, run_dir)
  bound <- if (identical(cache_dir, file.path(normalizePath(run_dir), "reference_import_cache"))) {
    "reference_import_cache"
  } else cache_dir
  binding <- list(cache_dir = bound, receipt_sha256 = hash)
  # Bind the cache marker once via file.link() so an existing binding is never overwritten.
  staged <- tempfile(".source-cache-", tmpdir = run_dir)
  on.exit(unlink(staged))
  write_json_file(binding, staged)
  if (!suppressWarnings(file.link(staged, marker))) {
    if (!file.exists(marker) || !identical(binding, read_batch_response(marker))) {
      stop("Cannot bind this run to the selected source import cache: ", marker)
    }
  }
  imports
}

# Download the Gazetteer page of each web proposal that awaits an import, and save
# the places it verifies with a receipt in a new cache directory.
import_location_gazetteer_proposals <- function(results, cache_dir, run_dir) {
  receipt <- file.path(cache_dir, "import_receipt.json")
  if (file.exists(receipt) && identical(read_batch_response(receipt)$run_dir, run_dir)) {
    return(invisible(NULL))
  }
  if (file.exists(cache_dir)) {
    stop("Fresh imports need a new cache directory or a completed cache from this run.")
  }
  staging <- stage_location_directory(cache_dir)
  on.exit(unlink(staging, recursive = TRUE))
  imports <- list()
  failures <- list()
  for (state in results) {
    for (decision in state$model_response$decisions %||% list()) {
      if (!is.list(decision) || length(decision$mention_id) != 1L) next
      disposition <- state$acceptance_dispositions[[decision$mention_id]]
      if (!identical(disposition$identity_acceptance, "pending_registry_import")) next
      url <- decision$web_proposal$source_url %||% ""
      if (!grepl(GAZETTEER_PAGE, url)) next
      import <- tryCatch({
        native <- paste0("GBPN", sub("^.*_([0-9]+)$", "\\1", url))
        path <- file.path(staging, paste0(native, ".html"))
        if (!file.exists(path)) {
          response <- curl::curl_fetch_memory(
            url, handle = curl::new_handle(timeout = 30, followlocation = TRUE)
          )
          if (response$status_code != 200L) stop("Source lookup failed.")
          writeBin(response$content, path)
        }
        place <- parse_verified_gazetteer_reference(path, native, decision$canonical_name)
        list(
          mention_id = decision$mention_id, source = "gbpn", source_native_id = native,
          name = place$name, feature_class = place$feature_class, country = place$country,
          locality = place$locality, source_url = url,
          licence = paste(
            "CC BY 4.0; Gazetteer of British Place Names,",
            "Association of British Counties"
          ),
          vintage = format(Sys.time(), "%FT%T%z"),
          geometry_meaning = paste(
            "source-provided representative place point;",
            "not an incident point or flooded property"
          ),
          evidence_sha256 = file_sha256(path), evidence_file = basename(path),
          verified = TRUE, longitude = place$longitude, latitude = place$latitude,
          crs = "EPSG:4326"
        )
      }, error = function(e) {
        failures[[decision$mention_id]] <<- conditionMessage(e)
        NULL
      })
      if (!is.null(import)) imports[[length(imports) + 1L]] <- import
    }
  }
  write_json_file(list(run_dir = run_dir, imports = imports, failures = failures),
                  file.path(staging, "import_receipt.json"))
  publish_location_directory(staging, cache_dir)
}

# Walk reuse_dir ancestry backwards (with cycle detection) so decisions carried
# forward from an earlier run inherit the nearest ancestor's verified imports.
inherited_location_imports <- function(run_dir, previous, imports, reused) {
  visited <- normalizePath(run_dir)
  while (nzchar(previous) && nrow(reused)) {
    reused <- reused[!reused$mention_id %in% vapply(imports, `[[`, "", "mention_id"), ]
    if (!nrow(reused)) break
    previous <- normalizePath(previous, mustWork = TRUE)
    if (previous %in% visited) stop("Cycle in location run ancestry: ", previous)
    visited <- c(visited, previous)
    inherited <- run_location_imports(previous)
    imports <- c(imports, Filter(function(import) import$mention_id %in% reused$mention_id, inherited))
    owner <- read_batch_response(file.path(previous, "run_info.json"))
    # A fresh decision may use this ancestor's receipt, but none from an earlier decision.
    reused <- reused[!reused$article_id %in% unlist(owner$fresh_article_ids), ]
    previous <- owner$reuse_dir %||% ""
  }
  imports
}

# Export assembly and publication
############################################################

# Verify run coverage against the unresolved queue, assemble local/OSM/Gazetteer
# records and WGS84 geometry, project export tables and publish atomically.
write_location_export <- function(config, info, paths) {
  read_match <- function(name) {
    as.data.frame(arrow::read_parquet(file.path(paths$match_dir, paste0(name, ".parquet"))))
  }

  # 1. Confirm the resolution run covers every queued article and target mention.
  ids <- as.character(unlist(info$article_ids, use.names = FALSE))
  baseline <- read_match("mention_resolution")
  # The review queue comprises all unresolved mentions selected by review_targets().
  reviewed <- baseline[review_targets(baseline), ]
  if (!setequal(ids, reviewed$article_id)) {
    stop("The run does not cover every queued article", call. = FALSE)
  }
  targets <- split(reviewed$mention_id, reviewed$article_id)
  inputs <- results <- setNames(vector("list", length(ids)), ids)
  for (id in ids) {
    article_dir <- file.path(config$run_dir, "articles", id)
    state <- read_batch_response(file.path(article_dir, "lifecycle.json"))
    input <- read_batch_response(file.path(article_dir, "input_manifest.json"))
    known <- as.character(unlist(input$target_mention_ids, use.names = FALSE))
    decided <- as.character(unlist(state$target_mention_ids, use.names = FALSE))
    if (!identical(input$article_id, id) || !identical(state$article_id, id) ||
        !setequal(known, targets[[id]]) || !setequal(decided, targets[[id]])) {
      stop("Article or target mentions do not match the U6 queue: ", id, call. = FALSE)
    }
    inputs[id] <- list(input)
    results[[id]] <- state
  }

  # 2. Load match-run reference records/geometry (reprojected to EPSG:4326) and
  # verified OSM points.
  baseline_links <- read_match("resolved_places")
  records <- read_match("retrieved_reference_records")
  records$source_record_id <- NULL
  selected <- selected_location_candidates(results, inputs)
  ids <- unique(c(baseline_links$entity_id, unname(vapply(selected, `[[`, "", "candidate_id"))))
  geometry <- read_location_reference_geometry(paths$match_dir, ids)
  external <- read_location_external_geometry(paths, selected)
  if (nrow(external$records)) records <- dplyr::bind_rows(records, external$records)
  geometry <- dplyr::bind_rows(c(list(sf::st_transform(geometry, 4326)), external$geometries))

  # 3. Resolve Gazetteer imports: optional live fetch, bound/default cache, and
  # ancestor inheritance for reused decisions.
  cache_dir <- config$cache_dir
  if (config$fetch_imports) {
    if (!nzchar(cache_dir)) {
      marker <- file.path(config$run_dir, "reference_import_cache.json")
      bound <- if (file.exists(marker)) read_batch_response(marker)$cache_dir else "reference_import_cache"
      cache_dir <- if (bound == "reference_import_cache") file.path(config$run_dir, bound) else bound
    }
    import_location_gazetteer_proposals(results, cache_dir, config$run_dir)
  }
  imports <- run_location_imports(config$run_dir, cache_dir)
  # A reused decision keeps the import made for it in the run it came from.
  reused <- unlist(lapply(results, function(state) {
    methods <- unlist(state$decision_basis)
    names(methods)[methods %in% c("article_replay", "mention_reuse")]
  }), use.names = FALSE)
  imports <- inherited_location_imports(
    config$run_dir, info$reuse_dir %||% "", imports,
    baseline[baseline$mention_id %in% reused, c("article_id", "mention_id")]
  )

  # 4. Project export tables, attach OSM receipt hashes and publish atomically.
  output <- project_location_exports(
    baseline, baseline_links, results, inputs, records, geometry, imports, info$run_id, selected
  )
  output$reference_links <- dplyr::left_join(
    output$reference_links, external$evidence,
    by = c("mention_id", "entity_id"), relationship = "many-to-one"
  )
  run_info <- list(
    run_id = info$run_id,
    created_at = format(Sys.time(), "%FT%T%z"),
    source_run = basename(info$reuse_dir %||% ""),
    match_run = info$match_run,
    search_run = info$search_run,
    adjudication_run = info$adjudication_run,
    counts = lapply(output, nrow)
  )
  publish_location_export(output, run_info, config$output_dir)
  run_info
}

# Create a sibling staging directory on the same filesystem so file.rename() publishes atomically.
stage_location_directory <- function(output_dir) {
  parent <- dirname(output_dir)
  dir.create(parent, recursive = TRUE, showWarnings = FALSE)
  staging <- tempfile(".location-", tmpdir = parent)
  if (!dir.create(staging)) stop("Cannot stage files beside ", output_dir)
  staging
}

publish_location_directory <- function(staging, output_dir) {
  if (file.exists(output_dir) || !file.rename(staging, output_dir)) {
    stop("Cannot publish location data to ", output_dir, call. = FALSE)
  }
}

# Write Parquet tables, typed GeoPackage layers (keeping an empty
# reference_points layer when zero features exist) and run_info.json into a
# staging directory, then publish atomically via rename.
publish_location_export <- function(output, run_info, output_dir) {
  staging <- stage_location_directory(output_dir)
  on.exit(unlink(staging, recursive = TRUE))
  for (name in setdiff(names(output), "geometry")) {
    arrow::write_parquet(output[[name]], file.path(staging, paste0(name, ".parquet")))
  }
  kinds <- as.character(sf::st_geometry_type(output$geometry))
  for (layer in names(GEOMETRY_LAYERS)) {
    features <- output$geometry[kinds %in% GEOMETRY_LAYERS[[layer]], ]
    if (nrow(features) || (!length(kinds) && layer == "reference_points")) {
      sf::st_write(features, file.path(staging, "reference_places.gpkg"), layer = layer, quiet = TRUE)
    }
  }
  write_json_file(run_info, file.path(staging, "run_info.json"))
  publish_location_directory(staging, output_dir)
}

# Main
############################################################

main <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  check_required_packages(REQUIRED_PACKAGES)
  config <- parse_args(args, config)
  setup_logging(config$log_file, console = TRUE)

  info <- jsonlite::read_json(file.path(config$run_dir, "run_info.json"))
  search <- jsonlite::read_json(file.path(info$search_dir, "run_info.json"))
  paths <- list(
    match_dir = info$match_dir, search_dir = info$search_dir,
    response_dir = search$response_dir
  )
  run_info <- write_location_export(config, info, paths)
  purrr::iwalk(run_info$counts, \(n, name) logger::log_info("{name}: {n} rows"))
  logger::log_info("Wrote {config$output_dir}")
}

if (sys.nframe() == 0L) main()
