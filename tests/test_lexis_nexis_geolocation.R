# Run from the project root with Rscript tests/test_lexis_nexis_geolocation.R.
source(
  here::here("scripts", "R", "03_data_enrichment", "match_lexis_nexis_place_mentions.R"),
  local = TRUE
)

stopifnot(
  normalize_location("  EAST Bellmere! ") == "east bellmere",
  identical(location_components("East and West Bellmere"), c("East Bellmere", "West Bellmere")),
  identical(retrieval_components("a tributary of the Lethen"), "lethen")
)

# A small registry with a name shared across countries, two counties, a river,
# two outlets of one works, a company area and a historic county.
registry <- dplyr::bind_rows(
  registry_rows(
    c("town:1", "town:2", "town:3"), c("Newport", "Newport", "Lancing"), "ipn", "LOC",
    c("England", "Wales", "England"),
    c("Dorset|England", "Pembrokeshire|Wales", "West Bellmere|England"), "2023-12", "point"
  ),
  registry_rows(
    c("county:e", "county:w"), c("East Bellmere", "West Bellmere"), "ipn", "CTY", "England",
    vintage = "2023-12"
  ),
  registry_rows("district:1", "Redcar and Cleveland", "ipn", "UA", "England", vintage = "2023-12"),
  registry_rows(
    c("country:eng", "country:ni"), c("England", "Northern Ireland"), "countries", "country",
    c("England", "Northern Ireland")
  ),
  registry_rows("river:1", "Lethen", "rivers", "network_link", geometry_kind = "line"),
  registry_rows(c("outlet:1", "outlet:2"), "Example Works", "annual", "outlet_year"),
  registry_rows(
    "company:1", "Example Water", "company", "Whole sewerage services area", "England/Wales",
    vintage = "2024-04-25", geometry_kind = "area"
  ),
  registry_rows("historic:1", "Oldshire", "ipn", "CTYHIST", "England", historical = TRUE)
)
refs <- list(
  registry = registry,
  keys = tibble::tibble(
    entity_id = registry$entity_id, key = normalize_location(registry$name),
    retrieval_method = "exact_indexed_name", source_record_id = NA_character_,
    raw_alias = NA_character_, language = NA_character_, alias_kind = NA_character_
  )
)
make_mention <- function(name, type = "settlement", quote = name, year = 2025,
                         period_text = NA_character_) {
  tibble::tibble(
    article_id = "001", event_index = 1L, mention_index = 1L, mention_id = "001:1:1",
    name, type, role = "affected_place", quote, period_text, year
  )
}
decide <- function(...) resolve_locations(make_mention(...), refs)
status <- function(...) decide(...)$mention_resolution$status

# A shared name resolves only when the quote attaches a qualifier to it.
stopifnot(
  status("Newport") == "ambiguous",
  status("NEWPORT", quote = "NEWPORT, Dorset was affected.") == "resolved",
  status("Newport", quote = "Newport was affected. Dorset also flooded.") == "ambiguous",
  status("Lancing", quote = "Lancing in West Bellmere was affected.") == "resolved",
  status("Newport", quote = "Newport, Pembrokeshire was affected.") == "out_of_scope",
  status("Unknownshire", "local_authority") == "no_reference_match"
)

# Descriptions, rivers, outlets and historic counties are never identified directly.
tributary <- decide("a tributary of the Lethen", "water_body")
stopifnot(
  status("nearby overflow", "asset", "A nearby overflow in Lancing failed.") ==
    "insufficient_description",
  tributary$mention_resolution$status == "insufficient_description",
  tributary$candidate_places$reference_only,
  nrow(decide("Lethen", "water_body")$resolved_places) == 0L,
  status("Example Works", "asset") == "ambiguous",
  status("Oldshire", "local_authority") == "ambiguous"
)

# Both parts of a conjunction must be identified. A register name that contains
# "and" is one place.
both <- decide("East and West Bellmere", "local_authority")
whole <- decide("Redcar and Cleveland", "local_authority")
stopifnot(
  both$mention_resolution$status == "resolved",
  nrow(both$resolved_places) == 2L,
  all(both$resolved_places$selection_kind == "conjunction"),
  nrow(decide("Newport and West Bellmere", "local_authority")$resolved_places) == 0L,
  whole$resolved_places$entity_id == "district:1",
  whole$resolved_places$selection_kind == "single"
)

# A company name is an area only when the quote says so.
stopifnot(
  status("Example Water", "company_area", "Sewage across Example Water's sewerage area.") ==
    "resolved",
  status("Example Water", "company_area", "Example Water released sewage.") == "ambiguous"
)

# An episode that may predate the reference vintage is not matched to it.
stopifnot(
  status("Lancing", quote = "Lancing, West Bellmere", period_text = "in 1990") == "ambiguous",
  status("Lancing", quote = "Lancing, West Bellmere", year = 2024,
         period_text = "For the past four years") == "ambiguous"
)

# Commas in a list of countries separate peers. "in", or a comma after a town,
# places the name in a country.
country_list <- "Monitoring covered England, Northern Ireland, Scotland and Wales."
northern_ireland <- decide("Northern Ireland", "country", country_list)
england <- decide("England", "country", country_list)
misplaced <- decide("Northern Ireland", "country", "Northern Ireland in Scotland")
only_welsh <- lapply(refs, function(x) x[x$entity_id %in% registry$entity_id[registry$country == "Wales"], ])
contradiction <- resolve_locations(make_mention("Newport", quote = "Newport in England"), only_welsh)
newport <- decide("Newport", quote = "Records from Newport, Wales were checked.")$candidate_places
stopifnot(
  northern_ireland$mention_resolution$status == "out_of_scope",
  !northern_ireland$candidate_places$geographic_conflict,
  england$mention_resolution$status == "resolved",
  !england$candidate_places$geographic_conflict,
  !status("England", "country", "England in Scotland") %in% c("resolved", "out_of_scope"),
  nrow(contradiction$candidate_places) == 1L, contradiction$candidate_places$geographic_conflict,
  !contradiction$mention_resolution$status %in% c("resolved", "out_of_scope"),
  misplaced$candidate_places$geographic_conflict,
  !misplaced$mention_resolution$status %in% c("resolved", "out_of_scope"),
  newport$geographic_conflict[newport$country == "England"],
  !newport$geographic_conflict[newport$country == "Wales"]
)

# Runs with no mention, or no candidate, write the same columns as any other run.
populated <- decide("Newport")
empty <- resolve_locations(make_mention("Newport")[0, ], refs)
stopifnot(identical(
  decide("No such place")$candidate_places, populated$candidate_places[0, ]
))
for (table in names(populated)) {
  stopifnot(identical(empty[[table]], populated[[table]][0, ]))
}
cat("Place matching rules passed.\n")

local({
  dir <- tempfile("geolocation-inputs-")
  dir.create(dir)
  on.exit(unlink(dir, recursive = TRUE))
  save <- \(x, name) arrow::write_parquet(x, file.path(dir, paste0(name, ".parquet")))
  corpus <- file.path(dir, "corpus.parquet")

  # Only accepted articles are matched, each with its publication year.
  save(tibble::tibble(file = c("001.docx", "002.docx"), year = c(2024, 2021)), "corpus")
  save(tibble::tibble(
    article_id = c("001", "002"), status = c("accepted", "pending_human_review")
  ), "article_status")
  save(tibble::tibble(article_id = "001", event_index = 1L, pathway = "storm_overflow"), "events")
  mentions <- tibble::tibble(
    article_id = "001", event_index = 1L, mention_index = 1:2, name = c("Lancing", "Lethen")
  )
  save(mentions, "mentions")
  inputs <- load_location_inputs(dir, corpus)
  stopifnot(
    identical(inputs$articles, "001"),
    identical(inputs$mentions$mention_id, c("001:1:1", "001:1:2")),
    identical(inputs$mentions$year, c(2024, 2024)),
    all(inputs$mentions$pathway == "storm_overflow")
  )
  save(dplyr::mutate(mentions, article_id = "002"), "mentions")
  failed <- tryCatch(load_location_inputs(dir, corpus), error = conditionMessage)
  stopifnot(grepl("mentions$article_id %in% accepted", failed, fixed = TRUE))

  # A place code that covers two districts gives two identities. Each keeps every
  # county it is listed under.
  ipn <- data.frame(
    place23cd = "IPN9", place23nm = "East Test", descnm = "LOC", splitind = "1",
    ctry23nm = "England", lad23cd = c("E1", "E1", "E2"), gridgb1e = c("10", "10", "20"),
    gridgb1n = "30", cty23nm = c("A", "B", "C"), lad23nm = "", ctyhistnm = ""
  )
  utils::write.csv(ipn, file.path(dir, "ipn.csv"), row.names = FALSE)
  identities <- ipn_registry(read_ipn(file.path(dir, "ipn.csv")))
  stopifnot(
    nrow(identities) == 2L,
    all(identities$split),
    setequal(identities$qualifiers, c("A|||B||", "C||"))
  )
})
cat("Matching inputs and place-name identities passed.\n")
