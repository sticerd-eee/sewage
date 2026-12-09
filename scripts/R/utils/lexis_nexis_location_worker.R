# ==============================================================================
# LexisNexis Place Mention Resolution Worker
# ==============================================================================
#
# Purpose: Run LLM-assisted location matching for one article with unresolved
#          place names. Started once per incomplete article by
#          resolve_lexis_nexis_place_mentions.R during a fresh run: attempt 1
#          may search the web, and any repair attempts run offline against the
#          saved web receipts before writing lifecycle.json.
#
# Author: Jacopo Olivieri
# Date: 2026-10-21
# Date Modified: 2026-12-07
#
# Inputs:
#   - <run-dir>/run_info.json
#   - <run-dir>/model_output_schema.json
#   - <run-dir>/articles/<article-id>/input_manifest.json
#   - <run-dir>/articles/<article-id>/attempt_<nn>.json - Optional prior attempts
#   - data/processed/lexis_nexis/article_corpus.parquet - Or temp body RDS (arg 5)
#   - scripts/prompts/lexis_nexis/location_resolution.md
#   - scripts/prompts/lexis_nexis/location_resolution_schema.json
#
# Outputs:
#   - <run-dir>/articles/<article-id>/attempt_<nn>.json
#   - <run-dir>/articles/<article-id>/lifecycle.json
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.", call. = FALSE)
}

source(here::here("scripts", "R", "utils", "lexis_nexis_runs.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "lexis_nexis_location_resolution.R"), local = TRUE)

# Web receipts
############################################################

# Parse a Codex JSONL event stream, ignoring blank or unparseable lines.
read_codex_events <- function(path) {
  lines <- if (file.exists(path)) readLines(path, warn = FALSE) else character()
  purrr::compact(lapply(lines, function(line) {
    tryCatch(jsonlite::fromJSON(line, simplifyVector = FALSE), error = function(e) NULL)
  }))
}

# Deduplicate accumulated web receipts across attempts by (receipt_id, operation, requested_url).
deduplicate_location_receipts <- function(receipts) {
  if (!length(receipts)) return(receipts)
  keys <- vapply(receipts, function(receipt) {
    paste(receipt$receipt_id, receipt$operation, receipt$requested_url %||% "", sep = "|")
  }, character(1))
  receipts[!duplicated(keys)]
}

# Extract completed web_search / web_search_call items carrying an action payload.
find_web_items <- function(events) {
  unlist(lapply(events, function(event) {
    if (!identical(event$type %||% "", "item.completed")) return(list())
    item <- event$item %||% list()
    if (!(item$type %||% "") %in% c("web_search_call", "web_search") || !is.list(item$action)) {
      return(list())
    }
    list(item)
  }), recursive = FALSE)
}

# One receipt per search and per opened page. Codex reports an opened page as a
# result reference under an item whose `id` key appears twice, and the call ID is
# the second.
extract_web_receipts <- function(events, run_id, attempt) {
  last_named <- function(value, key) {
    indexes <- which(names(value) == key)
    if (length(indexes)) value[[tail(indexes, 1L)]]
  }
  items <- find_web_items(events)
  if (!length(items)) return(list())
  rows <- unlist(lapply(items, function(item) {
    action <- item$action
    operation <- action$type %||% "unknown"
    url <- action$url %||% NULL
    call_id <- as.character(last_named(item, "id") %||% paste0(
      "web_", substr(digest::digest(list(run_id, attempt, action), algo = "sha256"), 1, 24)
    ))
    status <- item$status %||% "completed"
    base <- list(
      receipt_id = call_id,
      operation = operation,
      queries = as.list(unlist(action$queries %||% action$query %||% list(), use.names = FALSE)),
      requested_url = url,
      final_url = url,
      status = status,
      redirects = action$redirects %||% list(),
      source_urls = action$sources %||% list()
    )
    # Expand per-result refs (search/find/view) and mark failed page opens so
    # they cannot back citations.
    result_rows <- unlist(lapply(item$results %||% list(), function(result) {
      ref_id <- result$ref_id %||% NULL
      result_url <- result$url %||% NULL
      if (is.null(ref_id)) return(list())
      result_operation <- if (grepl("search", ref_id, fixed = TRUE)) {
        "search_result"
      } else if (grepl("find", ref_id, fixed = TRUE)) {
        "find_in_page"
      } else if (grepl("view", ref_id, fixed = TRUE)) {
        "open_page"
      } else {
        "other"
      }
      opened <- result_operation %in% c("open_page", "find_in_page")
      failed_open <- opened &&
        (is.null(result_url) || identical(tolower(result$title %||% ""), "internal error"))
      list(list(
        receipt_id = as.character(ref_id),
        operation = result_operation,
        queries = list(),
        requested_url = if (opened) url %||% result_url else result_url,
        final_url = result_url,
        status = if (failed_open) "failed" else status,
        redirects = result$redirects %||% action$redirects %||% list(),
        source_urls = if (is.null(result_url)) list() else list(result_url)
      ))
    }), recursive = FALSE)
    # Keep both query and result rows for searches; for page opens, prefer per-result rows.
    if (identical(operation, "search")) {
      c(list(base), result_rows)
    } else if (length(result_rows)) {
      result_rows
    } else {
      list(base)
    }
  }), recursive = FALSE)
  keys <- vapply(rows, function(row) {
    paste(
      row$receipt_id, row$operation, paste(unlist(row$queries), collapse = "\n"),
      row$requested_url %||% "", sep = "|"
    )
  }, character(1))
  rows[!duplicated(keys)]
}

# Model calls
############################################################

# A repair request returns the failed response with its errors and the pages already opened.
location_attempt_request <- function(input, attempt, previous = NULL, errors = NULL,
                                     receipts = list()) {
  if (attempt == 1L) return(input)
  list(
    repair_request = TRUE, validation_errors = as.list(errors),
    retained_web_trace = lapply(receipts, function(receipt) list(
      operation = receipt$operation, status = receipt$status,
      requested_url = receipt$requested_url, final_url = receipt$final_url,
      redirects = receipt$redirects %||% list(), source_urls = receipt$source_urls %||% list()
    )),
    previous_response = previous, article_input = input
  )
}

# Only attempt 1 can search the web and open pages; repair attempts run offline
# inside an isolated Codex home using the retained web receipts.
call_location_model <- function(input, config, attempt, previous, errors, receipts) {
  iso <- setup_codex_isolation()
  request <- tempfile(fileext = ".json")
  response <- tempfile(fileext = ".json")
  events <- tempfile(fileext = ".jsonl")
  on.exit(unlink(c(request, response, events)))
  write_json_file(
    location_attempt_request(input, attempt, previous, errors, receipts), request,
    pretty = FALSE
  )
  processx::run(
    "codex", codex_args(config, iso$home, response, web_search = attempt == 1L),
    stdin = request, stdout = events, timeout = config$timeout_sec,
    env = c("current", HOME = iso$home, CODEX_HOME = iso$codex_home)
  )
  list(
    response = read_batch_response(response),
    receipts = extract_web_receipts(read_codex_events(events), config$run_id, attempt)
  )
}

# Run up to max_attempts model calls (reusing valid saved attempt_<nn>.json on
# resume), stop as soon as repair errors clear (pending findings do not trigger
# repair), and write the terminal lifecycle.json atomically.
resolve_fresh_article <- function(input, article_dir, config, schema,
                                  call_model = call_location_model) {
  previous <- NULL
  errors <- character()
  receipts <- list()
  for (attempt in seq_len(config$max_attempts)) {
    # A saved attempt is not requested again.
    path <- file.path(article_dir, sprintf("attempt_%02d.json", attempt))
    saved <- if (file.exists(path)) {
      tryCatch(jsonlite::read_json(path), error = function(e) NULL)
    }
    if (!all(c("response", "receipts") %in% names(saved))) {
      saved <- call_model(input, config, attempt, previous, errors, receipts)
      write_json_atomic(saved, path)
    }
    previous <- saved$response
    receipts <- deduplicate_location_receipts(c(receipts, saved$receipts))
    evaluation <- evaluate_location_response(previous, input, receipts, schema)
    errors <- location_repair_errors(evaluation)
    if (!length(errors)) break
  }
  state <- c(
    list(
      article_id = input$article_id, target_mention_ids = input$target_mention_ids,
      model_response = previous, retained_web_trace = receipts
    ),
    publish_location_response(previous, input, evaluation)
  )
  write_json_atomic(state, file.path(article_dir, "lifecycle.json"))
  invisible(state)
}

# Main
############################################################

# Arguments: run directory, article ID, corpus path, time limit in minutes and,
# from the resolver, a temporary copy of the selected body.
location_worker_main <- function(args = commandArgs(trailingOnly = TRUE)) {
  run_dir <- normalizePath(args[[1]], mustWork = TRUE)
  id <- args[[2]]
  info <- jsonlite::read_json(file.path(run_dir, "run_info.json"))
  prompt_dir <- here::here("scripts", "prompts", "lexis_nexis")
  # Codex receives the stripped transport schema; local evaluation checks the full schema.
  config <- c(info$scientific_settings, list(
    run_id = info$run_id,
    prompt_path = file.path(prompt_dir, "location_resolution.md"),
    schema_path = file.path(run_dir, "model_output_schema.json"),
    timeout_sec = as.integer(args[[4]]) * 60
  ))
  schema <- jsonlite::read_json(file.path(prompt_dir, "location_resolution_schema.json"))
  article_dir <- file.path(run_dir, "articles", id)
  manifest <- read_batch_response(file.path(article_dir, "input_manifest.json"))
  body <- if (length(args) >= 5L) {
    readRDS(args[[5]])
  } else {
    corpus <- arrow::read_parquet(args[[3]], col_select = c("file", "body"))
    corpus$body[sub("\\.docx$", "", corpus$file) == id]
  }
  # Verify the loaded article body against manifest$body_sha256 before restoring
  # it at its original position in the model input.
  stopifnot(length(body) == 1L,
            identical(digest::digest(body, algo = "sha256", serialize = FALSE), manifest$body_sha256))
  input <- manifest[setdiff(names(manifest), c("body_sha256", "body_bytes"))]
  input <- append(input, list(body = body), after = match("publication_date", names(input)))
  resolve_fresh_article(input, article_dir, config, schema)
}

if (sys.nframe() == 0L) location_worker_main()
