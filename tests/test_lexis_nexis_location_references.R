# Run from the project root with Rscript tests/test_lexis_nexis_location_references.R.
# Every source record here is synthetic.
source(
  here::here("scripts", "R", "03_data_enrichment", "match_lexis_nexis_place_mentions.R"),
  local = TRUE
)

make_mention <- function(name, type, quote = paste(name, "in Testshire"), year = 2026,
                         mention_index = 1L) {
  tibble::tibble(
    article_id = "001", event_index = 1L, mention_index,
    mention_id = paste0("001:1:", mention_index), name, type, role = "affected_place",
    quote, period_text = NA_character_, year
  )
}

# Open Names, water bodies and bathing waters in the matching rules
############################################################

local({
  registry <- dplyr::bind_rows(
    registry_rows("ipn:1", "Testville", "ipn", "LOC", "England", "Testshire", "2023"),
    registry_rows("names:town", "Testville", "open_names", "Town", "England", "Testshire", "2026"),
    registry_rows(
      c("names:beach", "names:wales"), "Test Beach", "open_names", "Beach",
      c("England", "Wales"), c("Testshire", "Welshshire"), "2026"
    ),
    registry_rows(
      "names:road", "Test Road", "open_names", "Named Road", "England", "Testshire", "2026"
    ),
    registry_rows("wfd:1", "Mill Brook", "wfd", "wfd_River", "unknown", "Other County", "2026"),
    registry_rows(
      "names:station", "Test Airport", "open_names", "Railway Station", "England",
      "Testshire", "2026"
    )
  )
  refs <- list(
    registry = registry,
    keys = tibble::tibble(
      entity_id = registry$entity_id, key = normalize_location(registry$name),
      retrieval_method = "declared_official_name", source_record_id = registry$entity_id,
      raw_alias = registry$name, language = NA_character_, alias_kind = "official_name"
    )
  )
  resolve <- function(...) resolve_locations(make_mention(...), refs)
  status <- function(...) resolve(...)$mention_resolution$status

  # A settlement is identified in the Index of Place Names, with Open Names as support.
  town <- resolve("Testville", "settlement")
  stopifnot(
    town$resolved_places$entity_id == "ipn:1",
    nrow(town$candidate_places) == 2L
  )

  # Beaches and streets need a qualifier and an episode no older than the register.
  for (type in c("beach", "street")) {
    name <- if (type == "beach") "Test Beach" else "Test Road"
    stopifnot(
      status(name, type) == "resolved",
      status(name, type, year = 2020) == "ambiguous",
      status(name, type, quote = paste(name, "was affected")) == "ambiguous"
    )
  }
  stopifnot(status("Test Beach", "beach", "Test Beach in Welshshire") == "out_of_scope")

  # A water body is offered as a candidate only. A station is no airport.
  river <- resolve("Mill Brook", "water_body")
  stopifnot(
    river$candidate_places$type_compatible,
    river$candidate_places$rejection_reason == "candidate_only_source_or_grain",
    nrow(river$resolved_places) == 0L,
    !resolve("Test Airport", "landmark")$candidate_places$type_compatible
  )

  # Two beaches with the same qualifier stay ambiguous.
  refs$registry$qualifiers[refs$registry$entity_id == "names:wales"] <- "Testshire"
  stopifnot(status("Test Beach", "beach") == "ambiguous")
})
cat("Matching rules for indexed registers passed.\n")

# Index and run outputs
############################################################

local({
  dir <- tempfile("reference-index-")
  dir.create(dir)
  on.exit(unlink(dir, recursive = TRUE))
  point <- \(x, y) sf::st_point(c(x, y))
  asset <- function(source_id, file, layer, native_id, version, crs = "27700",
                    geometry_meaning = "representative point") {
    data.frame(
      source_id, path = file, file = file.path(dir, file), layer, native_id, version, crs,
      coverage = "synthetic", geometry_meaning
    )
  }

  # The second name is an alternate-language alias, and postcodes are left out.
  names <- data.frame(
    id = c("a", "b", "c"), name1 = c("Test Beach", "Test Beach", "AB1 2CD"),
    name2 = c("Traeth Prawf", NA, NA), name1_lang = "eng", name2_lang = c("cym", NA, NA),
    local_type = c("Beach", "Beach", "Postcode"), populated_place = c("Testville", "Other", ""),
    district_borough = "", county_unitary = "", country = c("England", "Wales", "England")
  )
  open_names <- asset("open_names", "names.gpkg", "named_place", "id", "2026-07")
  sf::st_write(
    sf::st_sf(names, geometry = sf::st_sfc(point(1, 1), point(2, 2), point(3, 3), crs = 27700)),
    open_names$file, layer = open_names$layer, quiet = TRUE
  )
  indexed_names <- index_open_names(open_names)
  stopifnot(
    identical(indexed_names$records$native_id, c("a", "b")),
    nrow(indexed_names$aliases) == 3L,
    "traeth prawf" %in% indexed_names$aliases$key,
    all(startsWith(indexed_names$records$entity_id, "open_names:2026-07:named_place:"))
  )

  # A water body named after a reach is also found by its base name.
  bodies <- data.frame(
    WB_ID = c("r1", "r2"), WB_NAME = c("Test Brook - upper reach", "River Test"),
    WB_CAT = "River", RBD_NAME = "District", OPCAT_NAME = "Testshire"
  )
  line <- sf::st_linestring(matrix(1:4, ncol = 2))
  water <- asset("wfd", "wfd.gpkg", "river", "WB_ID", "2026", geometry_meaning = "water-body line")
  sf::st_write(
    sf::st_sf(bodies, geometry = sf::st_sfc(line, line, crs = 27700)),
    water$file, layer = water$layer, quiet = TRUE
  )
  indexed_water <- index_water_bodies(water)
  base_names <- indexed_water$aliases |>
    dplyr::filter(alias_kind == "reach_base_retrieval_only")
  stopifnot(
    all(indexed_water$records$geometry_kind == "line"),
    "test brook" %in% base_names$key
  )

  # A bathing water takes its county from the profile that names its site.
  site <- list(
    `_about` = "https://example.test/site/1", name = list(`_value` = "Test Bay"),
    country = list(name = list(`_value` = "England")),
    district = list(list(name = list(`_value` = "Testborough"))),
    samplingPoint = list(easting = 330000, northing = 90000)
  )
  profile <- list(
    `_about` = "https://example.test/profile/1",
    bathingWater = list(`_about` = site[["_about"]]),
    countyName = list(`_value` = "Testshire")
  )
  bathing <- asset("bathing", "sites.json", "result.items", "full site URI", "2026", "none")
  profiles <- asset("bathing_profiles", "profiles.json", "result.items", "full site URI", "2026")
  write_items <- \(items, file) {
    jsonlite::write_json(list(result = list(items = items)), file, auto_unbox = TRUE)
  }
  write_items(list(site), bathing$file)
  write_items(list(profile), profiles$file)
  indexed_bathing <- index_bathing_waters(bathing, profiles$file)
  stopifnot(
    indexed_bathing$records$qualifiers == "Testborough|Testshire|",
    indexed_bathing$records$country == "England",
    indexed_bathing$records$sampling_easting == 330000
  )

  # The index holds every register, and a water body is also found without "River".
  spec <- dplyr::bind_rows(open_names, water, bathing, profiles)
  index <- build_reference_index(spec)
  stopifnot(
    nrow(index$records) == 5L,
    "test" %in% index$aliases$key[index$aliases$entity_id == "wfd:2026:river:r2"]
  )

  # A run writes each decision, the records and geometry of its candidates, and
  # the names the candidate search uses.
  no_shapes <- sf::st_sf(entity_id = character(), geometry = sf::st_sfc(crs = 27700))
  town <- registry_rows(
    "ipn:1", "Testville", "ipn", "LOC", "England", "Testshire", "2023-12", "point"
  )
  refs <- list(
    registry = dplyr::bind_rows(town, dplyr::select(index$records, dplyr::all_of(names(town)))),
    keys = dplyr::bind_rows(
      tibble::tibble(
        entity_id = "ipn:1", key = "testville", retrieval_method = "exact_indexed_name"
      ),
      index$aliases
    ),
    indexed_records = index$records,
    ipn = tibble::tibble(entity_id = "ipn:1", gridgb1e = "100", gridgb1n = "200"),
    outlets = tibble::tibble(entity_id = character(), easting = double(), northing = double()),
    rivers = no_shapes, company = no_shapes, countries = no_shapes,
    spec = spec
  )
  mentions <- dplyr::bind_rows(
    make_mention("Test Beach", "beach", "Test Beach in Testville"),
    make_mention(
      "Test Bay", "designated_bathing_water", "Test Bay in Testshire is a bathing water",
      mention_index = 2L
    ),
    make_mention("Testville", "settlement", mention_index = 3L),
    make_mention("Test Brook", "water_body", mention_index = 4L)
  )
  outputs <- resolve_locations(mentions, refs)
  stopifnot(identical(
    outputs$mention_resolution$status, c("resolved", "resolved", "resolved", "ambiguous")
  ))
  run <- file.path(dir, "run")
  write_location_run(outputs, refs, list(run_id = "run", adjudication_run = "fixture"), run)
  read_table <- \(name) arrow::read_parquet(file.path(run, paste0(name, ".parquet")))
  layer <- \(name) sf::st_read(file.path(run, "reference_places.gpkg"), layer = name, quiet = TRUE)
  records <- read_table("retrieved_reference_records")
  candidates <- read_table("candidate_places")
  stopifnot(
    setequal(records$entity_id, candidates$entity_id),
    all(records$asset_path[records$source == "open_names"] == "names.gpkg"),
    setequal(read_table("reference_geometry_index")$entity_id, candidates$entity_id),
    nrow(layer("reference_points")) == 4L,
    nrow(layer("reference_lines")) == 1L,
    nrow(layer("reference_areas")) == 0L,
    nrow(read_table("retrieval_registry")) == nrow(refs$registry),
    jsonlite::read_json(file.path(run, "run_info.json"))$adjudication_run == "fixture"
  )
})
cat("Reference index and run outputs passed.\n")
