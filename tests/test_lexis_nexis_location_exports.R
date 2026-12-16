# Run from the project root with Rscript tests/test_lexis_nexis_location_exports.R.
# Every place, source record and page here is synthetic, and nothing is fetched.
source(
  here::here("scripts", "R", "03_data_enrichment", "build_lexis_nexis_location_data.R"),
  local = TRUE
)

expect_error <- function(expr, pattern) {
  error <- tryCatch(force(expr), error = identity)
  stopifnot(inherits(error, "error"), grepl(pattern, conditionMessage(error)))
}

# Decisions, source identities and geometry in the export tables
############################################################

baseline <- data.frame(
  article_id = "one", event_index = 1L,
  mention_id = c("brook", "station", "road", "river", "town", "foreign", "unprocessed"),
  name = c(
    "Example Brook", "unidentified station", "Example Road", "River Example", "Exampleton",
    "foreign place", "pending"
  ),
  status = "unmatched", type = "place", role = "unclear"
)
decision <- function(id, name, selection = "supplied_candidate", level = "water_body") {
  list(
    mention_id = id, event_index = 1L, canonical_name = name, identity_status = "supported",
    selection = selection,
    selected_candidate_id = if (selection == "supplied_candidate") id,
    place_level = level, entity_scope = "england", event_locality_scope = "england",
    event_role = "affected_water_feature",
    web_proposal = if (selection == "web_proposal") {
      list(
        source_url = "https://example.org/shared", source_native_id = id, feature_type = level,
        country = "England", locality = "local"
      )
    },
    source_evidence = list(),
    geometry_limitation = "Whole named feature, no incident point"
  )
}
decisions <- list(
  decision("brook", "Example Brook"),
  utils::modifyList(
    decision("station", NULL),
    list(
      identity_status = "insufficient_description", selection = "none",
      selected_candidate_id = NULL
    ),
    keep.null = TRUE
  ),
  decision("road", "Example Road", level = "street"),
  decision("river", "River Example", "web_proposal"),
  decision("town", "Exampleton", "web_proposal", level = "settlement"),
  utils::modifyList(
    decision("foreign", "foreign place", "web_proposal", level = "settlement"),
    list(entity_scope = "outside_england")
  )
)
imports <- list(list(
  mention_id = "town", source = "gbpn", source_native_id = "TEST0001", name = "Exampleton",
  feature_class = "settlement", country = "Northern Ireland", locality = "Example",
  source_url = "https://example.org/place/exampleton", licence = "CC BY 4.0",
  vintage = "2026-10-21", geometry_meaning = "source representative point",
  evidence_sha256 = "source-page-hash", verified = TRUE, longitude = -5.9, latitude = 54.5,
  crs = "EPSG:4326"
))
decisions[[5]]$web_proposal$source_url <- imports[[1]]$source_url
decisions[[5]]$web_proposal$source_native_id <- imports[[1]]$source_native_id
dispositions <- lapply(decisions, function(d) {
  list(
    identity_acceptance = if (d$mention_id == "station") {
      "pending_evidence"
    } else if (d$selection == "web_proposal") {
      "pending_registry_import"
    } else {
      "accepted"
    },
    event_location_acceptance = "pending_eligibility", normalized_place_level = d$place_level,
    validation_status = "pending"
  )
})
names(dispositions) <- vapply(decisions, `[[`, character(1), "mention_id")
results <- list(one = list(
  article_id = "one", state = "validated", acceptance_dispositions = dispositions,
  model_response = list(decisions = decisions)
))
records <- data.frame(
  entity_id = c("brook", "road"), name = c("Example Brook", "Example Road"), source = "fixture",
  entity_class = c("water_body", "street"), country = "England", vintage = "2026",
  geometry_meaning = "source reference geometry"
)
supplied <- function(id) {
  list(candidates = list(list(candidate_id = id, country = "England", locality = "local")))
}
inputs <- list(one = list(
  candidate_bundles = list(brook = supplied("brook"), road = supplied("road"))
))
geometry <- sf::st_sf(
  entity_id = c("brook", "road"), geometry_id = c("g1", "g2"), source_crs = "4326",
  geometry = sf::st_sfc(
    sf::st_linestring(matrix(c(-1, 50, -1.1, 50.1), ncol = 2, byrow = TRUE)),
    sf::st_point(c(-1, 50)),
    crs = 4326
  )
)
project <- function(geometry, imports) {
  project_location_exports(
    baseline, data.frame(), results, inputs, records, geometry, imports, "fixture"
  )
}

exports <- project(geometry, imports)
mention <- function(id) {
  exports$mention_decisions[exports$mention_decisions$mention_id == id, ]
}
imported <- exports$reference_geometry_index[
  exports$reference_geometry_index$entity_id == "gbpn:TEST0001",
]
stopifnot(
  nrow(exports$mention_decisions) == 7L,
  !anyDuplicated(exports$mention_decisions$mention_id),
  mention("brook")$identity_status == "identified",
  mention("brook")$event_location_acceptance == "pending_eligibility",
  mention("brook")$geometry_status == "available",
  mention("station")$geometry_status == "missing",
  mention("river")$geometry_status == "missing",
  mention("town")$geometry_status == "available",
  mention("town")$identity_acceptance == "pending_registry_import",
  mention("foreign")$entity_scope == "outside_england",
  mention("unprocessed")$processing_state == "unprocessed",
  nrow(exports$context_links) > 0L,
  imported$name == "Exampleton",
  imported$source == "gbpn",
  imported$vintage == "2026-10-21",
  imported$geometry_meaning == imports[[1]]$geometry_meaning,
  exports$geometry$source[exports$geometry$entity_id == "gbpn:TEST0001"] == "gbpn"
)

# Two proposals that cite the same page remain two identities.
proposed <- exports$reference_links$mention_id %in% c("river", "foreign")
stopifnot(length(unique(exports$reference_links$entity_id[proposed])) == 2L)

# An import stands only for the proposal it verifies.
change_import <- function(...) list(utils::modifyList(imports[[1]], list(...)))
expect_error(project(geometry, change_import(mention_id = "foreign")), "selected source proposal")
expect_error(project(geometry, change_import(verified = FALSE)), "verified")
expect_error(project(geometry, change_import(feature_class = "operational_catchment")), "feature")
expect_error(project(geometry, rep(imports, 2L)), "Multiple verified imports")
unknown_geometry <- geometry
unknown_geometry$entity_id[1] <- "missing"
expect_error(project(unknown_geometry, imports), "source record")
expect_error(read_location_reference_geometry(tempdir(), "brook"), "Missing match geometry")
stopifnot(nrow(read_location_reference_geometry(tempdir(), character())) == 0L)

# Coordinates from saved searches and source pages
############################################################

# An OSM candidate takes its point from the saved response that returned it.
osm_row <- list(
  source = "osm", candidate_id = "way:42", latitude = "50.1", longitude = "-1.2",
  country = "England", name = "park"
)
osm_receipt <- list(
  source = "osm", http_status = 200L, retrieved_utc = "2026-10-20",
  response = list(list(
    osm_type = "way", osm_id = 42L, lat = "50.1", lon = "-1.2", name = "park",
    category = "leisure", type = "park", display_name = "park, England", licence = "ODbL 1.0"
  ))
)
osm <- verified_osm_location_reference(osm_row, osm_receipt, "receipt-hash")
osm_row$longitude <- "1.2"
stopifnot(
  nrow(osm$geometry) == 1L,
  osm$record$native_id == "way:42",
  sf::st_coordinates(osm$geometry)[1, 1] == -1.2,
  is.null(verified_osm_location_reference(osm_row, osm_receipt, "receipt-hash"))
)

# Two queries may return one feature. Each mention keeps its own confirming receipt.
scratch <- tempfile()
search <- file.path(scratch, "search")
dir.create(file.path(search, "osm"), recursive = TRUE)
paths <- list(search_dir = search, response_dir = search)
osm_receipt$response[[1]]$osm_id <- 1e10
native <- "way:10000000000"
id <- paste0("osm:", native)
receipts <- c("osm/a.json", "osm/b.json")
rows <- tibble::tibble(
  provider = "osm", candidate_id = native, receipt = receipts,
  name = "park", country = "England", latitude = "50.1", longitude = "-1.2"
)
save_candidates <- function(rows) arrow::write_parquet(rows, file.path(search, "location_candidates.parquet"))
save_candidates(rows)
selected <- setNames(lapply(receipts, function(file) list(
  candidate_id = id, source = "osm", provenance = paste0("deterministic_external:responses/", file)
)), c("m1", "m2"))
write_json_file(osm_receipt, file.path(search, receipts[1]))
second <- osm_receipt
second$retrieved_utc <- "2026-10-21"
second_path <- file.path(search, receipts[2])
write_json_file(second, second_path)
external <- read_location_external_geometry(paths, selected)
stopifnot(
  nrow(external$records) == 1L, length(external$geometries) == 1L,
  external$records$source_url == "https://www.openstreetmap.org/way/10000000000",
  identical(external$evidence$mention_id, names(selected)),
  identical(external$evidence$osm_receipt, receipts),
  identical(external$evidence$osm_receipt_sha256, file_sha256(file.path(search, receipts)))
)
for (field in c("name", "type")) {
  changed <- second
  changed$response[[1]][[field]] <- "Different feature"
  write_json_file(changed, second_path)
  expect_error(read_location_external_geometry(paths, selected), "Conflicting OSM source descriptions")
}
second$response[[1]]$lon <- "-1.3"
write_json_file(second, second_path)
expect_error(read_location_external_geometry(paths, selected), "does not verify")
rows$longitude[2] <- "-1.3"
save_candidates(rows)
expect_error(read_location_external_geometry(paths, selected), "Conflicting source coordinates")
save_candidates(rows[1, ])
expect_error(read_location_external_geometry(paths, selected), "receipt is absent")

# A Gazetteer page states the identity, coordinates and areas of its place.
html <- tempfile(fileext = ".html")
source_place <- list(
  `@type` = "Place", identifier = "TEST0001", name = "Exampleton",
  geo = list(`@type` = "GeoCoordinates", latitude = 54.5, longitude = -5.9),
  address = list(addressCountry = "GB"),
  additionalProperty = list(
    list(name = "Feature Type", value = "Suburban area"),
    list(name = "Council Area", value = "Example CA"),
    list(name = "Police Area", value = "Northern Ireland PA")
  )
)
writeLines(
  paste0(
    '<html><script type="application/ld+json">', json_key(source_place),
    "</script><p>CC BY 4.0</p></html>"
  ),
  html
)
verified <- parse_verified_gazetteer_reference(html, "TEST0001", "Exampleton")
stopifnot(
  verified$latitude == 54.5,
  verified$country == "Northern Ireland",
  verified$locality == "Example CA"
)
expect_error(parse_verified_gazetteer_reference(html, "TEST0002", "Exampleton"), "identity")
unlink(html)

# Reopen a custom cache using the run alone and verify its page before using coordinates.
run <- file.path(scratch, "owner")
cache <- file.path(scratch, "custom")
dir.create(run)
dir.create(cache)
source_place$identifier <- "GBPN100"
page <- file.path(cache, "GBPN100.html")
writeLines(paste0('<script type="application/ld+json">', json_key(source_place),
                  '</script><p>CC BY 4.0</p>'), page)
record <- utils::modifyList(imports[[1]], list(
  source_native_id = "GBPN100", feature_class = "Suburban area", locality = "Example CA",
  source_url = "https://gazetteer.org.uk/place/Exampleton_100",
  evidence_file = basename(page), evidence_sha256 = file_sha256(page)
))
receipt <- file.path(cache, "import_receipt.json")
write_json_file(list(run_dir = cache, imports = list(record)), receipt)
expect_error(run_location_imports(run, cache), "belongs to a different run")
stopifnot(!file.exists(file.path(run, "reference_import_cache.json")))
write_json_file(list(imports = list(record)), receipt)
stopifnot(identical(run_location_imports(run, cache), run_location_imports(run)))
next_run <- file.path(scratch, "next")
dir.create(next_run)
write_json_file(list(), file.path(run, "run_info.json"))
reused <- data.frame(article_id = "article", mention_id = "town")
stopifnot(identical(inherited_location_imports(next_run, run, list(), reused), list(record)))
latest <- file.path(scratch, "latest")
dir.create(latest)
write_json_file(list(reuse_dir = run, fresh_article_ids = list("other")),
                file.path(next_run, "run_info.json"))
stopifnot(identical(inherited_location_imports(latest, next_run, list(), reused), list(record)))
write_json_file(list(reuse_dir = run, fresh_article_ids = list("article")),
                file.path(next_run, "run_info.json"))
stopifnot(!length(inherited_location_imports(latest, next_run, list(), reused)))
write_json_file(list(reuse_dir = next_run), file.path(run, "run_info.json"))
expect_error(inherited_location_imports(next_run, run, list(), transform(reused, mention_id = "unknown")),
             "Cycle")
write_json_file(list(imports = list(utils::modifyList(record, list(longitude = 99)))), receipt)
expect_error(read_location_imports(cache), "longitude disagrees")
expect_error(run_location_imports(run), "receipt changed")
write_json_file(list(imports = list(record, record)), receipt)
expect_error(read_location_imports(cache), "Multiple verified imports")
write_json_file(list(imports = list(record)), receipt)
writeLines("different page", page)
expect_error(read_location_imports(cache), "page changed")
unlink(page)
expect_error(read_location_imports(cache), "File not found")

# Competing exports can bind only one custom cache to a run.
race <- file.path(scratch, "race")
dir.create(race)
choices <- file.path(scratch, c("cache1", "cache2"))
for (choice in choices) {
  dir.create(choice)
  write_json_file(list(run_dir = race, imports = list()), file.path(choice, "import_receipt.json"))
}
attempts <- parallel::mclapply(choices, function(choice) {
  tryCatch({run_location_imports(race, choice); TRUE}, error = function(e) FALSE)
}, mc.cores = 2)
stopifnot(sum(unlist(attempts)) == 1L,
          identical(read_batch_response(file.path(race, "reference_import_cache.json"))$cache_dir,
                    normalizePath(choices[unlist(attempts)])))

# An interruption before the completed receipt can be retried at the same cache path.
fresh <- file.path(scratch, "fresh")
original_write <- write_json_file
write_json_file <- function(...) stop("interrupted")
expect_error(import_location_gazetteer_proposals(list(), fresh, run), "interrupted")
write_json_file <- original_write
stopifnot(!file.exists(fresh))
import_location_gazetteer_proposals(list(), fresh, run)
fresh_receipt <- file.path(fresh, "import_receipt.json")
hash <- file_sha256(fresh_receipt)
import_location_gazetteer_proposals(list(), fresh, run)
stopifnot(identical(file_sha256(fresh_receipt), hash))

# A lifecycle belongs to the specific article and its U6 target set.
match_dir <- file.path(scratch, "match")
article_dir <- file.path(run, "articles", "one")
dir.create(match_dir)
dir.create(article_dir, recursive = TRUE)
arrow::write_parquet(baseline[1, ], file.path(match_dir, "mention_resolution.parquet"))
input <- list(article_id = "one", target_mention_ids = list("brook"))
main_paths <- list(match_dir = match_dir)
run_export <- function() write_location_export(list(run_dir = run), list(article_ids = "one"), main_paths)
write_json_file(input, file.path(article_dir, "input_manifest.json"))
write_json_file(utils::modifyList(input, list(article_id = "two")),
                file.path(article_dir, "lifecycle.json"))
expect_error(run_export(), "do not match the U6 queue")
write_json_file(list(article_id = "one", target_mention_ids = list("other")),
                file.path(article_dir, "lifecycle.json"))
expect_error(run_export(), "do not match the U6 queue")

# A failure after writing one table leaves the requested directory free for a retry.
destination <- file.path(scratch, "export")
broken <- exports
broken$reference_entities <- new.env()
expect_error(publish_location_export(broken, list(), destination), ".")
stopifnot(!file.exists(destination))
publish_location_export(exports, list(run_id = "fixture"), destination)
old <- file_sha256(file.path(destination, "run_info.json"))
expect_error(publish_location_export(exports, list(run_id = "other"), destination), "Cannot publish")
stopifnot(identical(file_sha256(file.path(destination, "run_info.json")), old))
unlink(scratch, recursive = TRUE)

cat("Location export tables, import checks and source coordinates passed.\n")
