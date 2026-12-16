# Run from the project root with Rscript tests/test_lexis_nexis_location_candidates.R.
# Every provider response here is synthetic, and nothing is fetched.
source(
  here::here("scripts", "R", "03_data_enrichment", "find_lexis_nexis_location_candidates.R"),
  local = TRUE
)

# Names and the queries sent to outside providers
############################################################

unsearchable <- c(
  "an unmapped culvert", "her courtyard garden", "ms example house", "the creek near west hill",
  "the beach", "48 sample lane", "stream beside the depot", "the ditch",
  "another outlet beyond merewick"
)
stopifnot(
  normalize_location(" Côte—D’Or ") == "côte d or",
  location_core("Merewick Water Recycling Centre") == "merewick",
  location_core("Bellmere Lane combined sewer overflow") == "bellmere lane",
  !is.na(vapply(unsearchable, external_skip_reason, character(1), type = "asset")),
  is.na(external_skip_reason("river teifi", "water_body")),
  !retrieval_class_allowed("water_body", "ipn", "LOC"),
  retrieval_class_allowed("landmark", "open_names", "Primary Education"),
  !retrieval_class_allowed("landmark", "open_names", "Named Road")
)

# The strongest rule that finds an identity is the one recorded for it.
local({
  query <- location_queries(tibble::tibble(
    normalized_query = "river test brook", type = "water_body", status = "no_reference_match"
  ))
  keys <- tibble::tibble(
    key = c(
      "river test brook", "test brook", "upper test brook", "upper test brook",
      "the test brook", "upper test brook", "test beck", "old brook", "upper test brook"
    ),
    entity_id = c(
      "exact", "exact", "exact", "descriptor", "descriptor", "containment",
      "partial_first", "partial_last", "settlement"
    )
  )
  registry <- dplyr::distinct(keys, entity_id) |>
    dplyr::mutate(
      source = dplyr::if_else(entity_id == "settlement", "ipn", "rivers"),
      entity_class = dplyr::if_else(source == "ipn", "LOC", "network_link")
    )
  hits <- local_candidates(query, keys, registry) |>
    dplyr::arrange(dplyr::desc(retrieval_score))
  stopifnot(
    identical(hits$candidate_id, c("exact", "descriptor", "containment")),
    identical(
      hits$retrieval_rule,
      c("exact_normalized", "descriptor_normalized", "token_containment")
    ),
    identical(hits$matched_key, c("river test brook", "the test brook", "upper test brook"))
  )
})
cat("Query and local candidate rules passed.\n")

# Searches replayed from saved responses
############################################################

local({
  root <- tempfile("location-search-")
  match_dir <- file.path(root, "matching")
  responses <- file.path(root, "responses")
  dir.create(match_dir, recursive = TRUE)
  dir.create(responses)
  on.exit(unlink(root, recursive = TRUE))
  config <- utils::modifyList(CONFIG, list(log_file = file.path(root, "search.log")))

  mentions <- tibble::tibble(
    article_id = c("001", "002", "003", "003"), event_index = 1L,
    mention_index = c(1L, 1L, 1L, 2L),
    name = c("Test Brook", "Test Brook", "Private House", "Ambiguous"),
    type = c("water_body", "water_body", "asset", "settlement"),
    status = c(rep("no_reference_match", 3), "ambiguous"),
    reason = "fixture", adjudication_run = "selected"
  ) |>
    dplyr::mutate(
      mention_id = paste(article_id, event_index, mention_index, sep = ":"),
      normalized_query = normalize_location(name)
    )
  keys <- tibble::tibble(
    key = c("upper test brook", "test brook", "test brook"), entity_id = c("r1", "r1", "t1")
  )
  registry <- tibble::tibble(
    entity_id = c("r1", "t1"), name = c("Upper Test Brook", "Test Brook"),
    entity_class = c("network_link", "LOC"), source = c("rivers", "ipn"), country = "England",
    geometry_meaning = "reference feature", qualifiers = "", vintage = "2024"
  )
  save_match <- function(mentions) {
    tables <- list(
      mention_resolution = mentions, retrieval_keys = keys, retrieval_registry = registry
    )
    for (name in names(tables)) {
      arrow::write_parquet(tables[[name]], file.path(match_dir, paste0(name, ".parquet")))
    }
    write_json_file(
      list(run_id = "matching", adjudication_run = "selected"),
      file.path(match_dir, "run_info.json")
    )
  }
  save_response <- function(provider, query, page, http_status, response) {
    url <- provider_url(provider, query, page)
    file <- paste0(digest::digest(url, algo = "sha256", serialize = FALSE), ".json")
    dir.create(file.path(responses, provider), showWarnings = FALSE)
    write_json_file(
      list(source = provider, query = query, url = url, http_status = http_status,
           response = response),
      file.path(responses, provider, file)
    )
  }
  search <- function(name, mode = "replay", response_dir = responses) {
    args <- c(
      paste0("--match-dir=", match_dir), paste0("--output-dir=", file.path(root, name)),
      paste0("--mode=", mode)
    )
    if (mode == "replay") args <- c(args, paste0("--response-dir=", response_dir))
    suppressMessages(main(args, config))
  }
  read_result <- function(name, table) {
    arrow::read_parquet(file.path(root, name, paste0("location_", table, ".parquet")))
  }
  save_match(mentions)

  # A replay stops at the first response that was never saved, and writes nothing.
  failed <- tryCatch(search("missing"), error = identity)
  stopifnot(
    inherits(failed, "error"),
    grepl("No saved response", conditionMessage(failed), fixed = TRUE),
    !dir.exists(file.path(root, "missing"))
  )

  # A search that finds nothing is complete. The article is still queued, and two
  # articles naming the same place share one query.
  save_response("osm", "test brook", 0L, 200L, list())
  search("empty")
  candidates <- read_result("empty", "candidates")
  queue <- read_result("empty", "review_queue")
  links <- read_result("empty", "query_mentions")
  outcomes <- read_result("empty", "search_outcomes")
  osm <- dplyr::filter(outcomes, provider == "osm", !is.na(query_id))
  info <- jsonlite::read_json(file.path(root, "empty", "run_info.json"))
  stopifnot(
    identical(candidates$candidate_id, "r1"),
    identical(candidates$retrieval_rule, "exact_normalized"),
    identical(queue$article_id, c("001", "002", "003")),
    identical(queue$pairs_with_candidates, c(1L, 1L, 0L)),
    dplyr::n_distinct(links$query_id[links$article_id %in% c("001", "002")]) == 1L,
    is.na(links$query_id[links$name == "Ambiguous"]),
    setequal(osm$status, c("complete", "not_queried")),
    osm$candidate_count == 0L,
    nrow(read_result("empty", "search_receipts")) == 1L,
    info$mode == "replay", info$match_run == "matching", info$adjudication_run == "selected"
  )

  # A provider error is recorded as an error, not as an empty result.
  save_response("osm", "test brook", 0L, 503L, list(error = "fixture"))
  search("failed")
  stopifnot(
    "error" %in% read_result("failed", "search_outcomes")$status,
    identical(queue, read_result("failed", "review_queue"))
  )

  # The permit register is read for three pages. A permit listed on every page is
  # kept once, with all of its dates.
  query <- location_queries(tibble::tibble(
    normalized_query = "named works", type = "asset", status = "no_reference_match"
  ))
  permit <- list(`@id` = "permit/1", effectiveDate = list("2001-01-01", "2010-01-01"))
  for (page in 0:2) {
    save_response("ea", "named", page, 200L, list(items = rep(list(permit), 1000L)))
  }
  replay <- utils::modifyList(config, list(response_dir = responses, mode = "replay"))
  capped <- retrieve_query(query, "ea", replay)
  stopifnot(
    capped$outcome$status == "truncated",
    capped$outcome$at_result_limit,
    nrow(capped$receipts) == 3L,
    identical(capped$candidates$candidate_id, "permit/1"),
    identical(capped$candidates$effective_dates[[1]], c("2001-01-01", "2010-01-01"))
  )

  # A fresh retrieval asks again for a saved response that failed, reuses one that
  # succeeded and stops when the provider refuses. The fetch is replaced here.
  statuses <- c(503L, 200L, 429L)
  fetch_response <<- function(provider, query, url, path, config) {
    dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
    write_json_file(list(http_status = statuses[1], response = list()), path)
    statuses <<- statuses[-1]
  }
  fresh <- utils::modifyList(config, list(response_dir = file.path(root, "retry"), mode = "fresh"))
  status <- \(url) provider_response("osm", "test brook", url, fresh)$http_status
  stopifnot(status("first") == 503L, status("first") == 200L, status("first") == 200L)
  refused <- tryCatch(status("second"), error = conditionMessage)
  stopifnot(grepl("Provider refused", refused, fixed = TRUE), !length(statuses))

  # With nothing to search for, a fresh retrieval and its replay agree, and the
  # tables keep their columns.
  save_match(dplyr::filter(mentions, status == "ambiguous"))
  search("fresh", "fresh")
  search("offline", response_dir = file.path(root, "fresh.responses"))
  stopifnot(
    identical(read_result("fresh", "review_queue"), read_result("offline", "review_queue")),
    nrow(read_result("offline", "candidates")) == 0L,
    identical(names(candidates), names(read_result("offline", "candidates")))
  )
  save_match(mentions[0, ])
  search("no-mentions")
  stopifnot(nrow(read_result("no-mentions", "review_queue")) == 0L)
})
cat("Replayed searches, provider errors, paging, retries and the review queue passed.\n")
