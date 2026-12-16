# ==============================================================================
# LexisNexis Place Mention Matching
# ==============================================================================
#
# Purpose: Identify the places named in accepted articles against local UK
#          geographic registers. Record one decision per mention and the
#          register identities considered for it. Direct matching is
#          intentionally conservative: only unambiguous closed-class or
#          quote-qualified register matches resolve here, leaving the rest for
#          candidate retrieval and LLM review.
#
# Author: Jacopo Olivieri
# Date: 2026-10-20
# Date Modified: 2026-12-07
#
# Inputs:
#   - <adjudication-dir>/article_status.parquet, events.parquet, mentions.parquet,
#     and run_info.json or replay_info.json
#   - data/processed/lexis_nexis/article_corpus.parquet (override via --corpus)
#   - scripts/config/lexis_nexis_geographic_sources.csv (and referenced local registers)
#
# Outputs:
#   - <output-dir>/mention_resolution.parquet, candidate_places.parquet, resolved_places.parquet
#   - <output-dir>/retrieved_reference_records.parquet, reference_geometry_index.parquet,
#     reference_places.gpkg
#   - <output-dir>/retrieval_keys.parquet, retrieval_registry.parquet, run_info.json
#   - output/log/match_lexis_nexis_place_mentions.log
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.", call. = FALSE)
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "lexis_nexis_runs.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "lexis_nexis_location_references.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "digest",
  "dplyr",
  "jsonlite",
  "logger",
  "purrr",
  "sf",
  "stringi",
  "tibble",
  "tidyr"
)

LOG_FILE <- here::here("output", "log", "match_lexis_nexis_place_mentions.log")

# Configuration
############################################################

LN_DIR <- here::here("data", "processed", "lexis_nexis")

# England stays first: UK_COUNTRIES[-1] selects the other UK countries.
UK_COUNTRIES <- c("England", "Wales", "Scotland", "Northern Ireland")

CONFIG <- list(
  corpus_path = file.path(LN_DIR, "article_corpus.parquet"),
  reference_root = here::here(),
  log_file = LOG_FILE
)

# Parse CLI options (--adjudication-dir and an unused --output-dir required).
parse_args <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  opts <- lexis_options(args, list(
    adjudication_dir = "",
    output_dir = "",
    corpus = config$corpus_path,
    reference_root = config$reference_root
  ))
  if (!nzchar(opts$adjudication_dir)) stop("Supply --adjudication-dir", call. = FALSE)
  if (!nzchar(opts$output_dir) || file.exists(opts$output_dir)) {
    stop("Choose an unused --output-dir", call. = FALSE)
  }
  utils::modifyList(config, list(
    adjudication_dir = opts$adjudication_dir,
    output_dir = opts$output_dir,
    corpus_path = opts$corpus,
    reference_root = opts$reference_root
  ))
}

# Inputs
############################################################

# Mentions of accepted articles, each with its event fields and publication year.
load_location_inputs <- function(adjudication_dir, corpus_path) {
  read_table <- \(name) arrow::read_parquet(file.path(adjudication_dir, paste0(name, ".parquet")))
  status <- read_table("article_status")
  events <- read_table("events")
  mentions <- read_table("mentions")
  corpus <- arrow::read_parquet(corpus_path) |>
    dplyr::mutate(article_id = sub("\\.docx$", "", file))

  accepted <- status$article_id[status$status == "accepted"]
  keys <- c("article_id", "event_index", "mention_index")
  stopifnot(
    !anyNA(mentions[keys]), !anyDuplicated(mentions[keys]),
    all(accepted %in% corpus$article_id),
    all(mentions$article_id %in% accepted)
  )

  mentions <- mentions |>
    dplyr::mutate(mention_id = paste(article_id, event_index, mention_index, sep = ":")) |>
    dplyr::left_join(events, by = c("article_id", "event_index"), relationship = "many-to-one") |>
    dplyr::left_join(
      dplyr::select(corpus, article_id, year), by = "article_id",
      relationship = "many-to-one"
    )

  list(articles = accepted, events = events, mentions = mentions)
}

# Names and reference classes
############################################################

# "East and West Bellmere" names two places. An "or" never does.
location_components <- function(name) {
  x <- trimws(sub("^[Tt]he ", "", name))
  shared <- regmatches(x, regexec(
    "^(East|West|North|South) and (East|West|North|South) (.+)$", x, ignore.case = TRUE
  ))[[1]]
  if (length(shared)) return(paste(shared[2:3], shared[4]))
  strsplit(x, " and ", fixed = TRUE)[[1]]
}

# A tributary or branch is looked up by its parent river.
retrieval_components <- function(name) {
  normalized <- normalize_location(name)
  if (!grepl("\\b(tributary|branch) of\\b", normalized)) return(location_components(name))
  sub("^.*(?:tributary|branch) of (the )?", "", normalized, perl = TRUE)
}

# Generate normalized lookup keys: full name, without leading "the", without
# "river" (water bodies), and pre-comma head (settlements).
lookup_variants <- function(x, type) {
  key <- normalize_location(x)
  unique(c(
    key,
    sub("^the ", "", key),
    if (type == "water_body") sub("^(the )?river ", "", key),
    if (type == "settlement" && grepl(",", x, fixed = TRUE)) normalize_location(sub(",.*$", "", x))
  ))
}

# Whether a reference class can stand for a mention of the given type.
compatible_class <- function(type, source, entity_class) {
  ipn <- source == "ipn"
  names <- source == "open_names"
  switch(type,
    settlement = (ipn & entity_class == "LOC") |
      (names & entity_class %in%
        c("City", "Town", "Village", "Hamlet", "Other Settlement", "Suburban Area")),
    # IPN codes: LOC=locality; NMD/UA/MD/LONB/CA/CTY/PAR/WD=admin areas; CTYHIST/CTYLT=historic/ceremonial counties; RGN/NPARK=region/park.
    local_authority = ipn & entity_class %in%
      c("NMD", "UA", "MD", "LONB", "CA", "CTY", "CTYHIST", "CTYLT", "PAR", "WD"),
    region = ipn & entity_class %in% c("RGN", "NPARK", "CTYHIST", "CTYLT"),
    country = source == "countries",
    water_body = source %in% c("rivers", "wfd") | (names & entity_class %in% WATER_NAME_CLASSES),
    asset = source == "annual",
    company_area = source == "company",
    street = names & entity_class %in% ROAD_CLASSES,
    beach = names & entity_class == "Beach",
    designated_bathing_water = source == "bathing",
    landmark = names & entity_class %in% c(
      "Airport", "Airfield", "Railway Station", "Hospital",
      "Port Consisting of Docks and Nautical Berthing", "Passenger Ferry Terminal",
      "Vehicular Ferry Terminal"
    ),
    rep(FALSE, length(source))
  )
}

# Escape regex metacharacters so place names embed literally in patterns.
regex_literal <- function(x) {
  stringi::stri_replace_all_regex(x, "([\\\\.^$|?*+()\\[\\]{}])", "\\\\$1")
}

# The qualifier the quote attaches to the name, as in "Lancing, West Sussex" or
# "Lancing in West Sussex". A place named elsewhere in the quote is not a qualifier.
explicit_qualifier <- function(component, quote, qualifiers, country, allow_comma = TRUE) {
  options <- unique(normalize_location(c(strsplit(qualifiers, "|", fixed = TRUE)[[1]], country)))
  options <- options[
    !is.na(options) & nzchar(options) & !options %in% normalize_location(component)
  ]
  name <- regex_literal(normalize_location(sub(",.*$", "", component)))
  normalized <- normalize_location(quote)
  for (qualifier in options) {
    q <- regex_literal(qualifier)
    with_in <- paste0(
      "\\b", name, " (?:in (?:the (?:county|borough|district) of )?)", q, "\\b"
    )
    with_comma <- paste0("\\b", name, "\\s*,\\s*", q, "\\b")
    # Comma qualifiers match raw lowercased text because normalize_location() strips punctuation.
    if (grepl(with_in, normalized, perl = TRUE) ||
        (allow_comma && grepl(with_comma, stringi::stri_trans_tolower(quote), perl = TRUE))) {
      return(qualifier)
    }
  }
  NA_character_
}

# Whether the reported episode may predate the reference vintage. The publication
# year alone cannot date an episode, so a stated earlier period also counts.
historical_context <- function(row, vintage) {
  reference_year <- suppressWarnings(as.integer(substr(vintage, 1, 4)))
  if (is.na(reference_year)) return(TRUE)

  period <- normalize_location(dplyr::coalesce(row$period_text, ""))
  if (grepl("decade|century", period)) return(TRUE)

  lookback <- 0L
  if (grepl("\\b(last|past|previous) year\\b", period)) lookback <- 1L
  words <- c(
    one = 1, two = 2, three = 3, four = 4, five = 5,
    six = 6, seven = 7, eight = 8, nine = 9, ten = 10
  )
  duration <- stringi::stri_match_first_regex(
    period,
    "(?:past|last|previous) ([0-9]+|one|two|three|four|five|six|seven|eight|nine|ten) years?"
  )[, 2]
  if (!is.na(duration)) {
    lookback <- if (duration %in% names(words)) words[[duration]] else as.integer(duration)
  }

  years <- stringi::stri_extract_all_regex(
    dplyr::coalesce(row$period_text, ""), "\\b(?:18|19|20)[0-9]{2}\\b"
  )[[1]]
  is.na(row$year) || row$year - lookback < reference_year ||
    (any(!is.na(years)) && min(as.integer(years), na.rm = TRUE) < reference_year) ||
    grepl(
      "histor|former|previously|used to|decades|last century",
      paste(row$name, row$quote, row$period_text), ignore.case = TRUE
    )
}

# Candidate retrieval and assessment
############################################################

# Zero-row typed candidate schema prototype used when a mention retrieves no register hits.
empty_candidates <- function(refs) {
  tibble::tibble(
    mention_id = character(), component_index = integer(), component = character(),
    query_key = character(), retrieval_method = character(), reference_only = logical()
  ) |>
    dplyr::bind_cols(refs$registry[0, ]) |>
    dplyr::mutate(
      type_compatible = logical(), qualifier_evidence = character(),
      accepted = logical(), compatibility_evidence = character()
    ) |>
    dplyr::bind_cols(
      dplyr::select(refs$keys[0, ], -dplyr::any_of(c("key", "retrieval_method", "entity_id")))
    ) |>
    dplyr::mutate(
      temporal_conflict = logical(), geographic_conflict = logical(),
      rejection_reason = character()
    )
}

# Register identities whose names match one component of a mention.
component_candidates <- function(row, index, component, queries, lookup, key_rows, refs, parent) {
  rows <- unique(unlist(lookup[queries], use.names = FALSE))
  if (!length(rows)) return(NULL)
  # Several spellings can retrieve the same identity. It is assessed once.
  hits <- key_rows[rows, ] |>
    dplyr::arrange(entity_id, retrieval_method, key) |>
    dplyr::distinct(entity_id, .keep_all = TRUE) |>
    dplyr::mutate(mention_id = row$mention_id, component_index = index, component = component)
  identity <- refs$registry[hits$registry_index, setdiff(names(refs$registry), "entity_id")]
  dplyr::bind_cols(dplyr::select(hits, -registry_index), identity) |>
    dplyr::rename(query_key = key) |>
    dplyr::mutate(reference_only = parent)
}

# Evaluate each candidate for class compatibility, quote-attached qualifiers,
# temporal/vintage risk, and UK-country conflicts; wfd/rivers/annual remain
# candidate-only here because they do not identify whole water bodies or works.
assess_candidates <- function(candidates, row) {
  # Candidates that share the fields a check reads are assessed once.
  once <- function(fields, check, value) {
    key <- do.call(paste, c(candidates[fields], sep = "\r"))
    rows <- which(!duplicated(key))
    vapply(rows, check, value)[match(key, key[rows])]
  }

  compatible <- compatible_class(row$type, candidates$source, candidates$entity_class)
  # Exclude stations when the mention explicitly names an airport.
  if (grepl("\\bairport\\b", normalize_location(row$name))) {
    compatible <- compatible & !grepl("station", candidates$entity_class, ignore.case = TRUE)
  }
  candidates$type_compatible <- compatible

  candidates$qualifier_evidence <- once(c("component", "qualifiers", "country"), \(k) {
    explicit_qualifier(
      candidates$component[k], row$quote, candidates$qualifiers[k], candidates$country[k]
    )
  }, character(1))

  candidates$temporal_conflict <- once(
    "vintage", \(k) historical_context(row, candidates$vintage[k]), logical(1)
  )

  # The quote places the name in another UK country. In a list of countries a
  # comma separates peers, so only "in" counts there.
  stated <- once("component", \(k) {
    explicit_qualifier(
      candidates$component[k], row$quote, paste(UK_COUNTRIES, collapse = "|"), "",
      allow_comma = row$type != "country"
    )
  }, character(1))
  candidates$geographic_conflict <- !is.na(stated) & candidates$country %in% UK_COUNTRIES &
    normalize_location(candidates$country) != stated

  candidates$accepted <- FALSE
  candidates$compatibility_evidence <- dplyr::if_else(
    compatible, "compatible reference class; identity not established",
    "extraction/reference class mismatch"
  )

  candidates$rejection_reason <- dplyr::case_when(
    !candidates$type_compatible ~ "wrong_feature_type",
    candidates$geographic_conflict ~ "geographic_contradiction",
    candidates$source %in% c("wfd", "rivers", "annual") ~ "candidate_only_source_or_grain",
    candidates$temporal_conflict ~ "temporal_conflict",
    is.na(candidates$qualifier_evidence) ~ "missing_linked_qualifier",
    !candidates$country %in% c("England", "England/Wales") ~ "cross_border_or_unknown_scope",
    .default = "supporting_source_or_competing_identity"
  )
  candidates
}

# Mention resolution
############################################################

# The identity one component can accept, with the rule that allows it. Countries
# and unsplit current counties are closed classes. Other types need a qualifier
# that the quote attaches to the name.
eligible_identity <- function(candidates, row, component, compatible, qualified) {
  type <- row$type
  eligible <- integer()
  rule <- NA_character_
  if (type == "country") {
    eligible <- compatible
    rule <- "exact_country_in_closed_uk_country_registry"
  } else if (type %in% c("settlement", "local_authority", "region")) {
    eligible <- qualified[candidates$source[qualified] == "ipn"]
    rule <- "exact_indexed_name_attached_qualifier"
    # Unqualified local_authority resolves if uniquely matched to a current county.
    if (!length(qualified) && type == "local_authority" && length(compatible) == 1L &&
        candidates$entity_class[compatible] == "CTY") {
      eligible <- compatible
      rule <- "exact_current_county_closed_class"
    }
  } else if (type %in% c("street", "beach", "designated_bathing_water")) {
    authority <- if (type == "designated_bathing_water") "bathing" else "open_names"
    eligible <- qualified[candidates$source[qualified] == authority]
    # Fail closed if any eligible street, beach or bathing-water candidate lies outside England.
    if (any(candidates$country[eligible] != "England")) eligible <- integer()
    if (type == "designated_bathing_water" &&
        !grepl("designated|bathing water", row$quote, ignore.case = TRUE)) {
      eligible <- integer()
    }
    rule <- paste0("exact_typed_", type, "_attached_qualifier")
  } else if (type == "company_area") {
    # Require service-area wording, not just the operator name.
    name <- regex_literal(normalize_location(component))
    service_area <- paste0(
      "\\b(?:", name, " (?:s )?(?:(?:sewerage|service|operating) )?",
      "(?:area|region|territory|patch)|(?:across|throughout) ", name, ")\\b"
    )
    if (grepl(service_area, normalize_location(row$quote), perl = TRUE)) {
      eligible <- compatible[
        candidates$entity_class[compatible] == "Whole sewerage services area"
      ]
      rule <- "explicit_service_area_exact_company"
    }
  }

  # UK countries form a closed, non-historical class and bypass vintage/split filters.
  if (type != "country") {
    eligible <- eligible[
      !candidates$historical[eligible] & !candidates$split[eligible] &
        !candidates$temporal_conflict[eligible] & !candidates$geographic_conflict[eligible]
    ]
  }
  list(rows = eligible, rule = rule)
}

# Status of one mention and the candidate rows it accepts. A mention resolves only
# when every component has exactly one eligible identity.
decide_mention <- function(candidates, row, components, parent, generic) {
  decision <- list(
    status = "no_reference_match", reason = "reference_gap", method = "abstain",
    selected = integer()
  )
  if (generic) {
    decision$status <- "insufficient_description"
    decision$reason <- if (parent) "parent_is_not_tributary_identity" else "generic_description"
    return(decision)
  }
  if (!nrow(candidates)) return(decision)
  if (!any(candidates$type_compatible)) {
    decision$reason <- "typed_reference_coverage_gap"
    return(decision)
  }

  selected <- integer()
  rules <- character()
  excluded <- logical()
  for (j in seq_along(components)) {
    compatible <- which(candidates$component_index == j & candidates$type_compatible &
                          !candidates$geographic_conflict)
    qualified <- compatible[!is.na(candidates$qualifier_evidence[compatible])]
    pool <- if (length(qualified)) qualified else compatible
    # A component known to lie outside England needs no further identification.
    excluded[j] <- length(pool) > 0L && all(candidates$country[pool] %in% UK_COUNTRIES[-1])
    if (excluded[j]) next
    eligible <- eligible_identity(candidates, row, components[j], compatible, qualified)
    if (length(eligible$rows) == 1L) {
      selected <- c(selected, eligible$rows)
      rules <- c(rules, eligible$rule)
    }
  }

  if (all(excluded)) {
    decision$status <- "out_of_scope"
    decision$reason <- "identified_non_english_referent"
  } else if (!any(excluded) && length(selected) == length(components)) {
    decision$status <- "resolved"
    decision$reason <- "article_supported_unique_identity"
    decision$method <- paste(unique(rules), collapse = ";")
    decision$selected <- selected
  } else {
    decision$status <- "ambiguous"
    decision$reason <- if (row$type == "water_body") {
      "network_links_do_not_identify_whole_waterbody_or_reach"
    } else if (row$type == "asset") {
      "outlet_records_do_not_identify_works_or_unnamed_outlet"
    } else if (any(candidates$historical)) {
      "historical_identity_or_class_requires_evidence"
    } else if (any(!candidates$type_compatible)) {
      "class_or_identity_requires_evidence"
    } else {
      "competing_candidates_or_missing_qualifier"
    }
    compatible <- candidates$type_compatible
    if (row$type %in% c("street", "beach", "designated_bathing_water") &&
        all(candidates$temporal_conflict[compatible])) {
      decision$reason <- "reference_vintage_conflict"
    }
  }
  decision
}

# Match every mention against the registry. Returns the mention decisions, their
# candidates and the accepted identities.
resolve_locations <- function(mentions, refs) {
  normalized <- normalize_location(mentions$name)
  # A name the registers hold whole, such as "Redcar and Cleveland", is not split.
  whole <- sub("^the ", "", normalized) %in% refs$keys$key
  components <- lapply(seq_len(nrow(mentions)), \(i) {
    if (whole[i]) return(trimws(sub("^[Tt]he ", "", mentions$name[i])))
    retrieval_components(mentions$name[i])
  })
  queries <- Map(
    \(parts, type) lapply(parts, lookup_variants, type = type), components, mentions$type
  )

  key_rows <- refs$keys |>
    dplyr::filter(key %in% unique(unlist(queries, use.names = FALSE))) |>
    dplyr::mutate(registry_index = match(entity_id, refs$registry$entity_id))
  lookup <- split(seq_len(nrow(key_rows)), key_rows$key)
  template <- empty_candidates(refs)

  # Flag parent-river tributary descriptions and bare generic place nouns as insufficient_description.
  parent <- grepl("\\b(tributary|branch) of\\b", normalized)
  generic <- parent | grepl(
    paste0(
      "^(the |a |an |nearby |local |unnamed )?(sea|coast|river|beach|overflow|outfall|",
      "sewer|sewage works|treatment works|stream|tributary|area|waters)$"
    ),
    normalized
  )

  n <- nrow(mentions)
  status <- reason <- method <- sources <- character(n)
  candidate_count <- accepted_count <- integer(n)
  all_candidates <- vector("list", n)
  for (i in seq_len(n)) {
    row <- mentions[i, ]
    found <- lapply(seq_along(components[[i]]), \(j) {
      component_candidates(
        row, j, components[[i]][j], queries[[i]][[j]], lookup, key_rows, refs, parent[i]
      )
    })
    candidates <- assess_candidates(dplyr::bind_rows(template, found), row)
    decision <- decide_mention(candidates, row, components[[i]], parent[i], generic[i])
    selected <- decision$selected
    if (length(selected)) {
      candidates$accepted[selected] <- TRUE
      candidates$rejection_reason[selected] <- "accepted"
      candidates$compatibility_evidence[selected] <- paste0(
        "accepted by ", decision$method, "; qualifier=",
        dplyr::coalesce(candidates$qualifier_evidence[selected], "closed typed source")
      )
    }
    all_candidates[[i]] <- candidates
    status[i] <- decision$status
    reason[i] <- decision$reason
    method[i] <- decision$method
    candidate_count[i] <- dplyr::n_distinct(candidates$entity_id)
    accepted_count[i] <- length(selected)
    sources[i] <- paste(sort(unique(candidates$source)), collapse = ";")
  }

  decisions <- mentions |>
    dplyr::mutate(
      normalized_query = normalized,
      status = status,
      method = method,
      reason = reason,
      candidate_count = candidate_count,
      accepted_entity_count = accepted_count,
      reference_sources = sources
    )

  candidate_places <- dplyr::bind_rows(template, all_candidates)
  accepted <- dplyr::filter(candidate_places, accepted)
  mention <- match(accepted$mention_id, decisions$mention_id)
  resolved_places <- dplyr::transmute(
    accepted,
    mention_id, entity_id, name, source,
    source_version = vintage,
    geometry_ref = dplyr::if_else(geometry_kind == "none", NA_character_, entity_id),
    geometry_kind, geometry_meaning,
    selection_kind = dplyr::if_else(lengths(components)[mention] > 1L, "conjunction", "single"),
    selection_evidence = decisions$quote[mention],
    method = decisions$method[mention]
  )
  list(
    mention_resolution = decisions,
    candidate_places = candidate_places,
    resolved_places = resolved_places
  )
}

# Outputs
############################################################

# Register records and geometry for every candidate identity, then the tables.
write_location_run <- function(outputs, refs, run_info, output_dir) {
  candidate_ids <- unique(outputs$candidate_places$entity_id)
  layers <- reference_geometry_layers(refs, candidate_ids)
  indexed <- dplyr::filter(refs$indexed_records, entity_id %in% candidate_ids)
  records <- refs$registry |>
    dplyr::filter(entity_id %in% candidate_ids, !entity_id %in% indexed$entity_id) |>
    dplyr::mutate(source_record_id = entity_id) |>
    dplyr::bind_rows(indexed)

  tables <- c(outputs, list(
    retrieved_reference_records = records,
    reference_geometry_index = dplyr::bind_rows(lapply(layers, sf::st_drop_geometry)) |>
      dplyr::select(geometry_id, entity_id, source_record_id, geometry_role, source_crs),
    retrieval_keys = dplyr::distinct(refs$keys, key, entity_id),
    retrieval_registry = dplyr::select(
      refs$registry,
      entity_id, name, source, entity_class, country, qualifiers, vintage, geometry_meaning
    )
  ))

  dir.create(output_dir, recursive = TRUE)
  for (name in names(tables)) {
    arrow::write_parquet(tables[[name]], file.path(output_dir, paste0(name, ".parquet")))
  }
  for (name in names(layers)) {
    sf::st_write(
      layers[[name]], file.path(output_dir, "reference_places.gpkg"), layer = name,
      quiet = TRUE
    )
  }
  write_json_file(run_info, file.path(output_dir, "run_info.json"))
  invisible(output_dir)
}

# Main
############################################################

main <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  check_required_packages(REQUIRED_PACKAGES)
  config <- parse_args(args, config)
  setup_logging(config$log_file, console = TRUE)

  adjudication_dir <- normalizePath(config$adjudication_dir, mustWork = TRUE)
  # Adjudication writes replay_info.json in replay mode and run_info.json in fresh mode.
  info_file <- intersect(c("replay_info.json", "run_info.json"), list.files(adjudication_dir))[1]
  adjudication <- jsonlite::read_json(file.path(adjudication_dir, info_file))
  adjudication_run <- basename(adjudication_dir)
  corpus_sha <- file_sha256(config$corpus_path)
  check_run_corpus(adjudication, corpus_sha, adjudication_run)

  inputs <- load_location_inputs(adjudication_dir, config$corpus_path)
  logger::log_info("Loading geographic references from {config$reference_root}")
  refs <- load_location_references(reference_spec(config$reference_root))
  outputs <- resolve_locations(inputs$mentions, refs)

  run_info <- list(
    run_id = basename(config$output_dir),
    created_at = format(Sys.time(), "%FT%T%z"),
    adjudication_run = adjudication_run,
    adjudication_dir = adjudication_dir,
    corpus = normalizePath(config$corpus_path),
    corpus_sha256 = corpus_sha,
    reference_root = normalizePath(config$reference_root),
    counts = list(
      articles = length(inputs$articles),
      events = nrow(inputs$events),
      mentions = nrow(inputs$mentions),
      resolved_mentions = sum(outputs$mention_resolution$status == "resolved")
    )
  )
  write_location_run(outputs, refs, run_info, config$output_dir)

  logger::log_info(
    "Accepted articles: {length(inputs$articles)}; mentions: {nrow(inputs$mentions)}"
  )
  purrr::pwalk(
    dplyr::count(outputs$mention_resolution, status),
    \(status, n) logger::log_info("Status {status}: {n}")
  )
  logger::log_info("Wrote {config$output_dir}")
}

if (sys.nframe() == 0L) main()
