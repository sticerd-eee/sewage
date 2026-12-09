# ==============================================================================
# LexisNexis Location Candidate Retrieval
# ==============================================================================
#
# Purpose: Search local registers, OpenStreetMap Nominatim and the Environment
#          Agency water discharge register for unmatched mentions, and queue
#          every article with an unresolved mention for review. Defaults to
#          --mode=replay (offline, reading --response-dir); --mode=fresh queries
#          live endpoints and caches responses in <output-dir>.responses/.
#
# Author: Jacopo Olivieri
# Date: 2026-10-20
# Date Modified: 2026-12-07
#
# Inputs:
#   - <match-dir>/mention_resolution.parquet, retrieval_keys.parquet,
#     retrieval_registry.parquet, and run_info.json
#   - <response-dir>/{osm,ea}/*.json (required in --mode=replay)
#
# Outputs:
#   - <output-dir>/location_queries.parquet, location_candidates.parquet,
#     location_search_outcomes.parquet, location_search_receipts.parquet
#   - <output-dir>/location_review_queue.parquet, location_query_mentions.parquet, run_info.json
#   - <output-dir>.responses/ (provider response cache written in --mode=fresh)
#   - output/log/find_lexis_nexis_location_candidates.log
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
  "curl",
  "digest",
  "dplyr",
  "httr",
  "jsonlite",
  "logger",
  "purrr",
  "stringi",
  "tibble",
  "vctrs"
)

LOG_FILE <- here::here("output", "log", "find_lexis_nexis_location_candidates.log")

# Configuration
############################################################

# All three statuses enter the review queue; only no_reference_match triggers searches.
UNRESOLVED_STATUSES <- c("ambiguous", "insufficient_description", "no_reference_match")

# Words that describe a feature without naming it.
GENERIC_WORDS <- strsplit(paste(
  "a an the this that these those unnamed unknown unidentified nearby local private personal",
  "garden house home property manhole pipe pipes sewer sewers sewage wastewater treatment",
  "works overflow overflows pumping station outfall outfalls drain drains ditch stream river",
  "lake beach coast coastline coastal area watercourse water waters watercourses canal canals",
  "harbour harbours forest forests park parks field fields national countryside ponds pond",
  "covers cover main mains outflow outflows stretch section north south east west",
  "school high primary"
), " ")[[1]]

SETTLEMENT_CLASSES <- c(
  "LOC", "BUA", "City", "Town", "Village", "Hamlet", "Other Settlement", "Suburban Area"
)

CONFIG <- list(
  osm_limit = 5L,
  ea_page_size = 1000L,
  ea_max_pages = 3L,
  request_pause_sec = 1.3, # exceeds Nominatim's 1 req/s rate limit with safety margin
  log_file = LOG_FILE
)

# Parse CLI flags; replay (default) reads saved --response-dir, while fresh
# fetches into <output-dir>.responses/.
parse_args <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  opts <- lexis_options(args, list(
    match_dir = "",
    output_dir = "",
    response_dir = "",
    mode = "replay"
  ))
  if (!nzchar(opts$match_dir)) stop("Supply --match-dir", call. = FALSE)
  if (!nzchar(opts$output_dir) || file.exists(opts$output_dir)) {
    stop("Choose an unused --output-dir", call. = FALSE)
  }
  if (!opts$mode %in% c("replay", "fresh")) stop("--mode is replay or fresh", call. = FALSE)
  if (opts$mode == "replay" && !dir.exists(opts$response_dir)) {
    stop("Replay needs the saved --response-dir", call. = FALSE)
  }
  if (opts$mode == "fresh") {
    if (nzchar(opts$response_dir)) {
      stop("A fresh retrieval saves its responses beside --output-dir", call. = FALSE)
    }
    opts$response_dir <- paste0(opts$output_dir, ".responses")
  }
  utils::modifyList(config, opts)
}

# Queries
############################################################

# Remove feature words to compare the distinctive part of an asset name.
location_core <- function(name) {
  name <- normalize_location(name)
  name <- gsub(
    "\\b(sewage|wastewater|waste water|water recycling|treatment|combined sewer|storm|pumping)\\b",
    " ", name, perl = TRUE
  )
  name <- gsub(
    "\\b(works|centre|center|station|overflow|cso|sps|wwtw|stw|wrc|river|lake|beach|the)\\b",
    " ", name, perl = TRUE
  )
  trimws(gsub(" +", " ", name))
}

# Why a name is not sent to an outside provider. Descriptions, private places and
# addresses are searched in the local registers only.
external_skip_reason <- function(name, type) {
  words <- strsplit(name, " ", fixed = TRUE)[[1]]
  if (type == "company_area") return("company_area_not_external_place_query")
  if (!length(words) || length(words) > 9L || nchar(name) > 100L) {
    return("long_or_empty_description")
  }

  descriptive <- c(
    "a", "an", "this", "that", "these", "those", "another", "around", "from", "below",
    "above", "four", "five", "two", "three"
  )
  if (words[1] %in% descriptive) return("descriptive_not_named")

  private <- c(
    "unnamed", "unknown", "unidentified", "nearby", "private", "personal", "property",
    "garden", "home", "house", "mr", "mrs", "ms", "his", "her", "their", "my", "our"
  )
  if (any(words %in% private)) return("generic_or_privacy_sensitive_description")

  relational <- c(
    "near", "between", "opposite", "behind", "outside", "along", "downstream",
    "upstream", "adjacent", "beside", "and", "where", "which"
  )
  if (any(words %in% relational)) return("relational_or_multiple_places")

  if (grepl("[[:digit:]]", name)) return("numbered_or_address_like_label")
  if (all(words %in% GENERIC_WORDS)) return("generic_feature_only")
  NA_character_
}

# One query per distinct name and place type among the mentions with no register
# match. The Environment Agency register is searched for named assets only.
location_queries <- function(mentions) {
  # C-locale sorting keeps Q00001.. query IDs deterministic across platforms.
  queries <- mentions |>
    dplyr::filter(status == "no_reference_match") |>
    dplyr::distinct(normalized_query, type) |>
    dplyr::arrange(normalized_query, type, .locale = "C")
  queries$query_id <- sprintf("Q%05d", seq_len(nrow(queries)))
  queries$core <- location_core(queries$normalized_query)
  queries$osm_skip_reason <- as.character(mapply(
    external_skip_reason, queries$normalized_query, queries$type, USE.NAMES = FALSE
  ))
  queries$named_core <- vapply(
    strsplit(queries$core, " "), \(words) any(!words %in% GENERIC_WORDS), logical(1)
  )

  queries$ea_skip_reason <- dplyr::coalesce(
    queries$osm_skip_reason,
    dplyr::case_when(
      queries$type != "asset" ~ "not_named_asset",
      nchar(queries$core) < 3 | !queries$named_core ~ "generic_asset_core",
      .default = NA_character_
    )
  )
  queries
}

# Local registers
############################################################

# Whether a register class is worth offering for a mention of the given type. This
# is wider than the classes direct matching accepts.
retrieval_class_allowed <- function(type, source, feature) {
  names <- source == "open_names"
  ipn <- source == "ipn"
  switch(type,
    asset = source == "annual" | grepl("Works|Pumping|Treatment", feature),
    water_body = source %in% c("rivers", "wfd") | (names & feature %in% WATER_NAME_CLASSES),
    beach = feature == "Beach" | source == "bathing",
    company_area = source == "company",
    country = source == "countries",
    landmark = (ipn & feature == "NPARK") |
      (names & !feature %in% c(SETTLEMENT_CLASSES, ROAD_CLASSES)),
    local_authority = ipn & feature %in%
      c("CTY", "CTYHIST", "CTYLT", "CA", "NMD", "MD", "LBO", "LONB", "UA", "PAR", "WD"),
    region = ipn & feature %in% c("NPARK", "RGN", "CTY", "CTYHIST", "CTYLT", "CA"),
    settlement = feature %in% SETTLEMENT_CLASSES,
    informal_area = feature %in% c(SETTLEMENT_CLASSES, "PAR", "Other Landcover"),
    street = names | ipn,
    rep(FALSE, length(source))
  )
}

# Register identities for each query under three rules of decreasing strength: the
# whole name matches, the name matches without its feature words, or a register
# name contains every word of the core. `keys` holds the matcher's normalized names.
local_candidates <- function(queries, keys, registry) {
  template <- tibble::tibble(
    query_id = character(), provider = character(), candidate_id = character(),
    source = character(), name = character(), entity_class = character(),
    country = character(), qualifiers = character(), vintage = character(),
    geometry_meaning = character(), matched_key = character(),
    retrieval_rule = character(), retrieval_score = integer()
  )
  if (!nrow(queries)) return(template)

  spelling <- unique(keys$key)
  by_spelling <- split(seq_len(nrow(keys)), match(keys$key, spelling))
  record <- match(keys$entity_id, registry$entity_id)

  core <- location_core(spelling)
  by_core <- split(seq_along(core), factor(core, levels = unique(queries$core)))
  words <- stringi::stri_split_regex(spelling, "[^\\p{L}\\p{N}\\p{Co}]+")
  word_spelling <- rep(seq_along(words), lengths(words))
  words <- unlist(words, use.names = FALSE)
  needed <- words %in% unique(unlist(strsplit(queries$core, " ")))
  by_word <- split(word_spelling[needed], words[needed])
  exact <- match(queries$normalized_query, spelling, nomatch = 0L)
  scores <- c(exact_normalized = 3L, descriptor_normalized = 2L, token_containment = 1L)

  rows <- lapply(seq_len(nrow(queries)), \(i) {
    q <- queries[i, ]
    found <- list(exact_normalized = exact[i])
    # Require minimum core lengths (4 for stripped match, 5 for token containment)
    # to avoid noisy short-word matches.
    if (is.na(q$osm_skip_reason) && q$named_core && nchar(q$core) >= 4L) {
      found$descriptor_normalized <- by_core[[q$core]]
      if (nchar(q$core) >= 5L) {
        terms <- strsplit(q$core, " ", fixed = TRUE)[[1]]
        found$token_containment <- Reduce(intersect, unname(by_word[terms]))
      }
    }

    # `found` is ordered strongest-to-weakest (3 -> 2 -> 1), so distinct() keeps the best rule.
    lapply(names(found), \(rule) {
      hits <- sort(unlist(by_spelling[found[[rule]]], use.names = FALSE))
      records <- registry[record[hits], ]
      keep <- retrieval_class_allowed(q$type, records$source, records$entity_class)
      records[keep, ] |>
        dplyr::mutate(
          query_id = q$query_id, provider = "local", candidate_id = entity_id,
          matched_key = keys$key[hits][keep], retrieval_rule = rule,
          retrieval_score = unname(scores[rule])
        ) |>
        dplyr::select(-entity_id)
    }) |>
      dplyr::bind_rows() |>
      dplyr::distinct(candidate_id, .keep_all = TRUE)
  })
  dplyr::bind_rows(template, rows)
}

# Provider searches
############################################################

# Spaces are "+"-encoded; the resulting URL hashes to the response cache filename.
provider_url <- function(provider, query, page, config = CONFIG) {
  encoded <- gsub("%20", "+", curl::curl_escape(enc2utf8(query)), fixed = TRUE)
  if (provider == "osm") {
    return(paste0(
      "https://nominatim.openstreetmap.org/search?q=", encoded, "&format=jsonv2&limit=",
      config$osm_limit, "&addressdetails=1&namedetails=1&extratags=1&accept-language=en"
    ))
  }
  paste0(
    "https://environment.data.gov.uk/public-register/water-discharges/registration.json",
    "?address-search=", encoded, "&_limit=", config$ea_page_size,
    "&_offset=", format(page * config$ea_page_size, scientific = FALSE)
  )
}

# Rate-limited HTTP GET with academic User-Agent; archives HTTP 200 payloads and
# error receipts (status 0 on network failure).
fetch_response <- function(provider, query, url, path, config) {
  Sys.sleep(config$request_pause_sec)
  response <- tryCatch({
    http <- httr::GET(
      url,
      httr::user_agent("SewageResearchCandidateRetrieval/1.0 (academic geographic research)"),
      httr::accept_json(), httr::timeout(45)
    )
    payload <- if (httr::status_code(http) == 200L) {
      jsonlite::fromJSON(
        httr::content(http, as = "text", encoding = "UTF-8"), simplifyVector = FALSE
      )
    } else {
      list(error = httr::http_status(http)$message)
    }
    list(http_status = httr::status_code(http), response = payload)
  }, error = \(e) list(http_status = 0L, response = list(error = conditionMessage(e))))

  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  write_json_file(
    c(
      list(
        source = provider, query = query, url = url,
        retrieved_utc = format(Sys.time(), tz = "UTC", usetz = TRUE)
      ),
      response
    ),
    path
  )
}

# Each response is saved under the hash of its URL. Replay reads only saved
# responses. A fresh retrieval fetches what is missing or failed, so an interrupted
# one resumes.
provider_response <- function(provider, query, url, config) {
  file <- file.path(
    provider, paste0(digest::digest(url, algo = "sha256", serialize = FALSE), ".json")
  )
  path <- file.path(config$response_dir, file)
  saved <- if (file.exists(path)) jsonlite::read_json(path, simplifyVector = FALSE)
  if (config$mode == "replay" && is.null(saved)) stop("No saved response for ", url, call. = FALSE)
  if (config$mode == "fresh" && !isTRUE(saved$http_status == 200L)) {
    fetch_response(provider, query, url, path, config)
    saved <- jsonlite::read_json(path, simplifyVector = FALSE)
    # Stop on 403/429 so prior 200 receipts stay cached for resume.
    if (saved$http_status %in% c(403L, 429L)) {
      stop("Provider refused the request: ", path, call. = FALSE)
    }
  }
  list(file = file, http_status = saved$http_status, response = saved$response)
}

# Normalise one Nominatim (osm) item or EA water-discharge registration (ea) into
# candidate columns, keeping multi-date EA fields as list-columns.
provider_candidate <- function(item, provider) {
  if (provider == "osm") {
    return(list(
      candidate_id = paste(
        item$osm_type, format(item$osm_id, scientific = FALSE, trim = TRUE), sep = ":"
      ),
      name = item$name %||% NA_character_,
      display_name = item$display_name %||% NA_character_,
      category = item$category %||% NA_character_,
      feature_type = item$type %||% NA_character_,
      country = item$address$country %||% NA_character_,
      latitude = item$lat %||% NA_character_,
      longitude = item$lon %||% NA_character_,
      geometry_meaning = "search representative coordinate; no verified incident geometry"
    ))
  }
  list(
    candidate_id = item[["@id"]],
    name = item$site$premises %||% NA_character_,
    site_id = item$site[["@id"]] %||% NA_character_,
    registration = item$registrationNumber %||% NA_character_,
    effective_dates = vctrs::list_of(as.character(item$effectiveDate)),
    revocation_dates = vctrs::list_of(as.character(item$revocationDate)),
    geometry_meaning = "permit site reference; not necessarily an outlet or incident coordinate"
  )
}

# Search one provider for one query. The outcome separates a skipped query, a
# search that found nothing, a provider error and a result cut off at the limit.
retrieve_query <- function(q, provider, config) {
  skip_reason <- q[[paste0(provider, "_skip_reason")]]
  query <- if (provider == "osm") q$normalized_query else q$core
  max_pages <- if (provider == "osm") 1L else config$ea_max_pages
  receipts <- list()
  candidates <- list()
  status <- "not_queried"
  at_limit <- FALSE

  if (is.na(skip_reason)) {
    for (page in seq_len(max_pages) - 1L) {
      url <- provider_url(provider, query, page, config)
      saved <- provider_response(provider, query, url, config)
      receipts[[page + 1L]] <- tibble::tibble(
        query_id = q$query_id, provider, page, url,
        receipt = saved$file, http_status = saved$http_status
      )
      if (saved$http_status != 200L) {
        status <- "error"
        break
      }

      items <- if (provider == "osm") saved$response else saved$response$items
      if (length(items)) {
        candidates[[page + 1L]] <- lapply(items, provider_candidate, provider = provider) |>
          dplyr::bind_rows() |>
          dplyr::mutate(query_id = q$query_id, provider = provider, receipt = saved$file)
      }

      status <- "complete"
      if (provider == "osm") {
        at_limit <- length(items) == config$osm_limit
      } else if (length(items) < config$ea_page_size) {
        break
      } else if (page == max_pages - 1L) {
        status <- "truncated"
        at_limit <- TRUE
      }
    }
  }

  candidates <- dplyr::bind_rows(tibble::tibble(candidate_id = character()), candidates) |>
    dplyr::distinct(candidate_id, .keep_all = TRUE)

  list(
    candidates = candidates,
    receipts = dplyr::bind_rows(receipts),
    outcome = tibble::tibble(
      query_id = q$query_id, provider, status, skip_reason,
      candidate_count = nrow(candidates),
      result_limit = if (provider == "osm") {
        config$osm_limit
      } else {
        config$ea_page_size * config$ea_max_pages
      },
      at_result_limit = at_limit
    )
  )
}

# Review queue
############################################################

# Every unresolved mention, with the query that searched for it where there was one.
# Joining on status keeps query_id NA for ambiguous and insufficient_description rows.
link_mentions_to_queries <- function(mentions, queries) {
  mentions |>
    dplyr::filter(status %in% UNRESOLVED_STATUSES) |>
    dplyr::select(
      article_id, event_index, mention_index, mention_id, name, type, normalized_query,
      status, reason
    ) |>
    dplyr::left_join(
      queries |>
        dplyr::mutate(status = "no_reference_match") |>
        dplyr::select(status, normalized_query, type, query_id),
      by = c("status", "normalized_query", "type"), relationship = "many-to-one"
    )
}

# An article is queued when any of its mentions is unresolved, whether or not the
# searches found a candidate.
build_review_queue <- function(links, candidates) {
  links |>
    dplyr::group_by(article_id) |>
    dplyr::summarise(
      unresolved_mentions = dplyr::n(),
      query_pairs = dplyr::n_distinct(query_id, na.rm = TRUE),
      pairs_with_candidates = dplyr::n_distinct(query_id[query_id %in% candidates$query_id]),
      .groups = "drop"
    )
}

# Main
############################################################

main <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  check_required_packages(REQUIRED_PACKAGES)
  config <- parse_args(args, config)
  setup_logging(config$log_file, console = TRUE)
  dir.create(config$response_dir, recursive = TRUE, showWarnings = FALSE)

  read_match <- \(name) arrow::read_parquet(file.path(config$match_dir, paste0(name, ".parquet")))
  match_info <- jsonlite::read_json(file.path(config$match_dir, "run_info.json"))
  mentions <- read_match("mention_resolution")
  queries <- location_queries(mentions)
  logger::log_info("Searching {nrow(queries)} queries ({config$mode})")

  local <- local_candidates(
    queries, read_match("retrieval_keys"), read_match("retrieval_registry")
  )
  # Run every query through both providers; skipped queries emit not_queried outcomes without HTTP calls.
  searches <- unlist(lapply(c("osm", "ea"), \(provider) {
    lapply(seq_len(nrow(queries)), \(i) retrieve_query(queries[i, ], provider, config))
  }), recursive = FALSE)

  # Seed provider-only columns (including list-columns) so schema holds even with zero hits.
  provider_fields <- tibble::tibble(
    display_name = character(), category = character(), feature_type = character(),
    latitude = character(), longitude = character(), site_id = character(),
    registration = character(),
    effective_dates = vctrs::list_of(.ptype = character()),
    revocation_dates = vctrs::list_of(.ptype = character()),
    receipt = character()
  )
  candidates <- dplyr::bind_rows(local, provider_fields, lapply(searches, `[[`, "candidates")) |>
    dplyr::arrange(query_id, provider, candidate_id)
  keys <- c("query_id", "provider", "candidate_id")
  stopifnot(!anyNA(candidates[keys]), !anyDuplicated(candidates[keys]))

  local_counts <- tabulate(match(local$query_id, queries$query_id), nrow(queries))
  outcomes <- dplyr::bind_rows(
    tibble::tibble(
      query_id = queries$query_id, provider = "local",
      status = dplyr::if_else(local_counts > 0L, "retrieved", "no_hit"),
      candidate_count = local_counts, skip_reason = NA_character_,
      result_limit = NA_integer_, at_result_limit = FALSE
    ),
    lapply(searches, `[[`, "outcome")
  )
  receipts <- dplyr::bind_rows(
    tibble::tibble(
      query_id = character(), provider = character(), page = integer(), url = character(),
      receipt = character(), http_status = integer()
    ),
    lapply(searches, `[[`, "receipts")
  )
  links <- link_mentions_to_queries(mentions, queries)
  queue <- build_review_queue(links, candidates)

  tables <- list(
    location_queries = queries,
    location_candidates = candidates,
    location_search_outcomes = outcomes,
    location_search_receipts = receipts,
    location_query_mentions = links,
    location_review_queue = queue
  )
  dir.create(config$output_dir, recursive = TRUE)
  for (name in names(tables)) {
    arrow::write_parquet(tables[[name]], file.path(config$output_dir, paste0(name, ".parquet")))
  }
  write_json_file(
    list(
      run_id = basename(config$output_dir),
      created_at = format(Sys.time(), "%FT%T%z"),
      mode = config$mode,
      adjudication_run = match_info$adjudication_run,
      match_run = match_info$run_id,
      match_dir = normalizePath(config$match_dir),
      response_dir = normalizePath(config$response_dir)
    ),
    file.path(config$output_dir, "run_info.json")
  )

  purrr::pwalk(
    dplyr::count(candidates, provider),
    \(provider, n) logger::log_info("Candidates from {provider}: {n}")
  )
  logger::log_info(
    "Queued articles: {nrow(queue)}; unresolved mentions: {nrow(links)}; ",
    "articles with no candidate: {sum(queue$pairs_with_candidates == 0L)}"
  )
  logger::log_info("Wrote {config$output_dir}")
}

if (sys.nframe() == 0L) main()
