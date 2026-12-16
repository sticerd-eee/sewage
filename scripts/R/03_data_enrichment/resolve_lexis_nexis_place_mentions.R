# ==============================================================================
# LexisNexis Place Mention Resolution
# ==============================================================================
#
# Purpose: Use an LLM with web search to identify place names that could not be
#          matched directly to official UK geographic registers, and decide
#          whether each article locates a sewage-pollution event at every named
#          place below country level. Replays saved decisions by default. A fresh
#          run sends the selected articles to the model and, given a saved run,
#          replays every other queued article.
#
# Author: Jacopo Olivieri
# Date: 2026-10-20
# Date Modified: 2026-12-07
#
# Inputs:
#   - <search-dir>/location_query_mentions.parquet
#   - <search-dir>/location_candidates.parquet
#   - <search-dir>/location_search_receipts.parquet
#   - <search-dir>/run_info.json - Search run metadata and saved responses path
#   - <match-dir>/mention_resolution.parquet
#   - <match-dir>/candidate_places.parquet
#   - <match-dir>/run_info.json - Match run metadata and corpus path
#   - data/processed/lexis_nexis/article_corpus.parquet - Corpus recorded by match run
#   - scripts/prompts/lexis_nexis/location_resolution.md
#   - scripts/prompts/lexis_nexis/location_resolution_schema.json
#   - <article-ids> - Article selection file (required in fresh mode; optional in replay)
#   - <reuse-dir>/ - Saved decisions to replay (optional --reuse-review CSV)
#
# Outputs:
#   - <runs-dir>/<run-id>/run_info.json
#   - <runs-dir>/<run-id>/articles/<article-id>/input_manifest.json
#   - <runs-dir>/<run-id>/articles/<article-id>/lifecycle.json
#   - <runs-dir>/<run-id>/model_output_schema.json - Fresh mode only
#   - <runs-dir>/<run-id>/articles/<article-id>/attempt_<nn>.json - Fresh mode only
#   - output/log/resolve_lexis_nexis_place_mentions.log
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
  "digest",
  "glue",
  "jsonlite",
  "logger",
  "processx",
  "purrr"
)

LOG_FILE <- here::here("output", "log", "resolve_lexis_nexis_place_mentions.log")

# Configuration
############################################################

LN_DIR <- here::here("data", "processed", "lexis_nexis")
PROMPT_DIR <- here::here("scripts", "prompts", "lexis_nexis")
WORKER <- here::here("scripts", "R", "utils", "lexis_nexis_location_worker.R")

# max_candidates caps each mention's bundle before count-only truncation;
# max_attempts covers attempt 1 (web-enabled) plus offline repair attempts.
CONFIG <- list(
  runs_dir = file.path(LN_DIR, "location_resolution_runs"),
  prompt_path = file.path(PROMPT_DIR, "location_resolution.md"),
  schema_path = file.path(PROMPT_DIR, "location_resolution_schema.json"),
  model = "gpt-6.1-sol",
  effort = "medium",
  max_candidates = 40L,
  max_attempts = 3L,
  workers = 4L,
  log_file = LOG_FILE
)

# Parse CLI options.
parse_args <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  opts <- lexis_options(args, list(
    run_id = "",
    mode = "replay",
    search_dir = "",
    match_dir = "",
    runs_dir = config$runs_dir,
    reuse_dir = "",
    reuse_review = "",
    article_ids = "",
    model = config$model,
    effort = config$effort,
    workers = as.character(config$workers),
    timeout_min = "30"
  ))
  if (!safe_run_ids(opts$run_id)) stop("Safe --run-id required", call. = FALSE)
  if (!opts$mode %in% c("replay", "fresh")) stop("--mode is replay or fresh", call. = FALSE)
  if (!nzchar(opts$search_dir)) stop("Supply --search-dir", call. = FALSE)
  opts <- integer_options(opts, c("workers", "timeout_min"))
  config <- utils::modifyList(config, opts)
  config$run_dir <- file.path(config$runs_dir, config$run_id)
  config
}

# Run paths and helpers
############################################################

# The search run names its match run, and the match run names the corpus;
# verify both stages share the same match_run and adjudication_run IDs.
location_paths <- function(config) {
  search_dir <- normalizePath(config$search_dir, mustWork = TRUE)
  search_info <- jsonlite::read_json(file.path(search_dir, "run_info.json"))
  match_dir <- if (nzchar(config$match_dir)) config$match_dir else search_info$match_dir
  match_dir <- normalizePath(match_dir, mustWork = TRUE)
  match_info <- jsonlite::read_json(file.path(match_dir, "run_info.json"))
  if (!identical(search_info$match_run, match_info$run_id) ||
      !identical(search_info$adjudication_run, match_info$adjudication_run)) {
    stop("--search-dir did not search the match run in ", match_dir, call. = FALSE)
  }
  list(
    search_dir = search_dir, match_dir = match_dir, search = search_info, match = match_info
  )
}

requested_article_ids <- function(path) {
  ids <- trimws(readLines(path, warn = FALSE))
  ids <- ids[nzchar(ids)]
  stopifnot(!anyDuplicated(ids))
  ids
}

nullable <- function(x) {
  if (length(x) == 0L || is.na(x) || !nzchar(as.character(x))) NULL else as.character(x)
}

nonempty_values <- function(x) {
  values <- as.character(x)
  unique(values[!is.na(values) & nzchar(values)])
}

# Candidate bundles
############################################################

# A register identity from the direct match or the local search.
register_candidate <- function(row, provenance, aliases = character()) {
  list(
    candidate_id = as.character(row$entity_id),
    source = as.character(row$source),
    name = as.character(row$name),
    aliases = as.list(aliases),
    feature_class = as.character(row$entity_class),
    locality = nullable(row$qualifiers),
    country = nullable(row$country),
    geometry_meaning = as.character(row$geometry_meaning),
    vintage = nullable(row$vintage),
    effective_date = NULL,
    revocation_date = NULL,
    provenance = provenance
  )
}

baseline_candidate <- function(row) {
  register_candidate(
    row, paste0("baseline:", row$retrieval_method),
    nonempty_values(c(row$component, row$raw_alias))
  )
}

local_candidate <- function(row) {
  register_candidate(row, paste0("deterministic_local:", row$retrieval_rule))
}

# Format one OSM or EA candidate. Multi-date EA permits attach
# source_period_values so the model does not infer one continuous interval.
external_candidate <- function(row) {
  feature <- if (identical(row$provider, "osm")) {
    paste(nonempty_values(c(row$category, row$feature_type)), collapse = "/")
  } else {
    "environmental_permit_record"
  }
  result <- list(
    candidate_id = paste0(row$provider, ":", row$candidate_id),
    source = row$provider,
    name = as.character(row$name),
    aliases = list(),
    feature_class = feature,
    locality = nullable(row$display_name),
    country = nullable(row$country),
    geometry_meaning = as.character(row$geometry_meaning),
    vintage = NULL,
    effective_date = nullable(paste(nonempty_values(row$effective_dates), collapse = "; ")),
    revocation_date = nullable(paste(nonempty_values(row$revocation_dates), collapse = "; ")),
    provenance = paste0("deterministic_external:responses/", row$receipt)
  )
  if (length(row$effective_dates) > 1L || length(row$revocation_dates) > 1L) {
    result$source_period_values <- list(
      effective_date = row$effective_dates,
      revocation_date = row$revocation_dates,
      limitation = paste(
        "Multiple source date values; period pairing is unverified.",
        "Do not infer one continuous permit interval."
      )
    )
  }
  result
}

# Combine direct, local and external candidates in priority order, deduplicate
# by candidate_id keeping the first entry, and cap at max_candidates (marking
# count-only truncation when any candidate is omitted).
build_candidate_bundle <- function(direct, local, external, max_candidates) {
  rows <- function(x) lapply(seq_len(NROW(x)), function(i) {
    lapply(x, function(column) column[[i]])
  })
  candidates <- c(lapply(rows(direct), baseline_candidate),
                  lapply(rows(local), local_candidate),
                  lapply(rows(external), external_candidate))
  ids <- vapply(candidates, `[[`, character(1), "candidate_id")
  keep <- !duplicated(ids)
  candidates <- candidates[keep]
  ids <- ids[keep]
  total <- length(candidates)
  # Retain a directly accepted register identity even when its alias ranks below the cap.
  visible_ids <- head(ids, max_candidates)
  matched <- unique(direct$entity_id[direct$accepted %in% TRUE])
  if (!all(matched %in% visible_ids)) {
    if (length(matched) > max_candidates) stop("Candidate cap is below the direct match count.")
    remaining <- head(setdiff(ids, matched), max_candidates - length(matched))
    visible_ids <- ids[ids %in% c(matched, remaining)]
  }
  visible <- candidates[match(visible_ids, ids)]
  omitted <- total - length(visible)
  list(
    completeness = if (omitted > 0L) "truncated_count_only" else "complete",
    visible_candidate_count = length(visible),
    omitted_count = omitted,
    overflow_available = FALSE,
    source_limitations = list(
      "OSM retrieval returns at most five results per query.",
      "EA retrieval preserves distinct permit versions and may be page-capped."
    ),
    candidates = visible
  )
}

# Input loading and article assembly
############################################################

# Load match/search tables (verifying the search run covers exactly the mentions
# the match run left unresolved) and article corpus; recover provider
# page/rank order (OSM before EA) from saved response receipts.
load_location_inputs <- function(paths) {
  read_table <- function(directory, name) {
    as.data.frame(arrow::read_parquet(file.path(directory, paste0(name, ".parquet"))))
  }
  resolutions <- read_table(paths$match_dir, "mention_resolution")
  direct <- read_table(paths$match_dir, "candidate_places")
  links <- read_table(paths$search_dir, "location_query_mentions")
  candidates <- read_table(paths$search_dir, "location_candidates")
  unresolved <- !resolutions$status %in% c("resolved", "out_of_scope")
  stopifnot(
    !anyDuplicated(resolutions$mention_id),
    setequal(links$mention_id, resolutions$mention_id[unresolved])
  )
  reviewed <- review_targets(resolutions)
  local <- candidates[candidates$provider == "local", , drop = FALSE]
  local$entity_id <- local$candidate_id
  external <- candidates[candidates$provider != "local", , drop = FALSE]
  # External candidates keep the order in which their provider returned them.
  if (nrow(external)) {
    receipts <- read_table(paths$search_dir, "location_search_receipts")
    external$page <- receipts$page[match(external$receipt, receipts$receipt)]
    external$rank <- NA_integer_
    for (rows in split(seq_len(nrow(external)), external$receipt)) {
      saved <- read_batch_response(
        file.path(paths$search$response_dir, external$receipt[rows[1]])
      )
      returned <- if (external$provider[rows[1]] == "osm") {
        vapply(saved$response, function(x) {
          paste(x$osm_type, format(x$osm_id, scientific = FALSE, trim = TRUE), sep = ":")
        }, character(1))
      } else {
        vapply(saved$response$items, `[[`, character(1), "@id")
      }
      external$rank[rows] <- match(external$candidate_id[rows], returned)
    }
    stopifnot(!anyNA(external$rank), !anyNA(external$page))
    provider_order <- match(external$provider, c("osm", "ea"))
    external <- external[order(provider_order, external$page, external$rank), ]
  }
  corpus <- as.data.frame(arrow::read_parquet(paths$match$corpus))
  corpus$article_id <- sub("\\.docx$", "", corpus$file)
  list(
    corpus = corpus,
    resolutions = resolutions,
    targets = split(resolutions$mention_id[reviewed], resolutions$article_id[reviewed]),
    queries = setNames(links$query_id, links$mention_id),
    direct = split(direct, direct$mention_id),
    local = split(local, local$query_id),
    external = split(external, external$query_id)
  )
}

# Build and preflight one article payload: full text, all extracted events and
# mentions for context (flagging queued targets), and each target's bundle.
assemble_location_input <- function(article_id, data, max_candidates) {
  article <- data$corpus[data$corpus$article_id == article_id, , drop = FALSE]
  if (nrow(article) != 1L) {
    stop("Article corpus row missing or duplicated: ", article_id, call. = FALSE)
  }
  rows <- data$resolutions[data$resolutions$article_id == article_id, , drop = FALSE]
  rows <- rows[order(rows$event_index, rows$mention_index), , drop = FALSE]
  targets <- data$targets[[article_id]]
  events <- lapply(split(rows, rows$event_index), function(event_rows) {
    first <- event_rows[1, , drop = FALSE]
    list(
      event_index = as.integer(first$event_index),
      event_kind = as.character(first$event_kind),
      pathway = as.list(strsplit(as.character(first$pathway), ";", fixed = TRUE)[[1]]),
      operator = nullable(first$operator),
      polluter_type = as.character(first$polluter_type),
      period_text = nullable(first$period_text),
      evidence_quote = as.character(first$evidence_quote),
      mentions = lapply(seq_len(nrow(event_rows)), function(i) {
        row <- event_rows[i, , drop = FALSE]
        list(
          mention_id = as.character(row$mention_id),
          name = as.character(row$name),
          type = as.character(row$type),
          original_role = as.character(row$role),
          quote = as.character(row$quote),
          baseline_status = as.character(row$status),
          is_target = as.character(row$mention_id) %in% targets
        )
      })
    )
  })
  bundles <- lapply(targets, function(id) {
    query <- nullable(unname(data$queries[id]))
    local <- if (!is.null(query)) data$local[[query]]
    external <- if (!is.null(query)) data$external[[query]]
    build_candidate_bundle(data$direct[[id]], local, external, max_candidates)
  })
  names(bundles) <- targets
  input <- list(
    article_id = article_id,
    title = as.character(article$heading),
    publication_date = as.character(article$date),
    body = as.character(article$body),
    events = unname(events),
    target_mention_ids = as.list(targets),
    candidate_bundles = bundles,
    available_tools = list("web_search", "open_page", "find_in_page")
  )
  preflight_location_input(input)
  input
}

# Replay and resume
############################################################

# Article input as saved beside its decision, replacing full article text with
# body_sha256 and body_bytes so runs stay compact while binding exact content.
article_manifest <- function(input) {
  body <- input$body
  input$body <- NULL
  input$body_sha256 <- digest::digest(body, algo = "sha256", serialize = FALSE)
  input$body_bytes <- nchar(enc2utf8(body), type = "bytes")
  input
}

# The contextual review identifies the recorded model input with the body digest
# at the body's original position in the request.
article_signature <- function(manifest) {
  fields <- manifest[setdiff(names(manifest), c("body_sha256", "body_bytes"))]
  fields <- append(fields, list(body = manifest$body_sha256),
                   after = match("publication_date", names(fields)))
  digest::digest(json_key(fields), algo = "sha256", serialize = FALSE)
}

# Load optional contextual-review CSV binding each mention to its source run
# and input digests; retain only rows approved as independent ("yes").
read_reuse_review <- function(path) {
  if (!nzchar(path)) return(NULL)
  review <- utils::read.csv(path, colClasses = "character", check.names = FALSE)
  fields <- c("article_id", "mention_id", "source_run", "source_decision_sha256",
              "previous_input_sha256", "current_input_sha256", "independent")
  stopifnot(all(fields %in% names(review)), !anyNA(review[fields]),
            !anyDuplicated(review$mention_id), all(review$independent %in% c("yes", "no")))
  review[review$independent == "yes", fields, drop = FALSE]
}

# The decisions of an unchanged article are reused together. In a changed article a
# mention needs an independent contextual review of both inputs and the original
# decision. Its text, event, mention and candidate bundle must also be unchanged.
# A fully reused unchanged article takes its dispositions from the current rules.
# Otherwise the rules must still give the saved disposition on the current input.
reuse_article <- function(id, input, previous, current, prior_path, source_run, schema,
                          review = NULL) {
  targets <- as.character(unlist(current$target_mention_ids))
  basis <- setNames(rep("pending_review", length(targets)), targets)
  state <- list(
    article_id = id, state = "pending_review", target_mention_ids = as.list(targets),
    decision_basis = as.list(basis)
  )
  if (is.null(previous) || !file.exists(prior_path)) return(state)
  prior <- read_batch_response(prior_path)
  stopifnot(identical(prior$article_id, id))
  whole <- identical(json_key(previous), json_key(current))

  # 1. Unchanged quarantined articles replay intact without re-evaluating dispositions.
  if (whole && identical(prior$state, "quarantined")) {
    prior$target_mention_ids <- as.list(targets)
    prior$decision_basis <- as.list(setNames(rep("article_replay", length(targets)), targets))
    prior$origin_run_id <- prior$origin_run_id %||% source_run
    return(prior)
  }
  if (!prior$state %in% c("validated", "completed_partial")) return(state)
  accepted <- intersect(targets, names(prior$acceptance_dispositions))
  # A mention left pending by the saved run stays pending.
  if (!is.null(prior$decision_basis)) {
    accepted <- accepted[vapply(accepted, function(key) {
      !identical(prior$decision_basis[[key]], "pending_review")
    }, logical(1))]
  }

  # 2. Changed articles require an independent review plus unchanged article,
  # event, mention and candidate-bundle evidence.
  if (!whole) {
    if (is.null(review)) return(state)
    reviewed <- review$article_id == id & review$source_run == source_run &
      review$independent == "yes" & review$source_decision_sha256 == file_sha256(prior_path) &
      review$previous_input_sha256 == article_signature(previous) &
      review$current_input_sha256 == article_signature(current)
    accepted <- intersect(accepted, review$mention_id[reviewed])
    if (!length(accepted)) return(state)
    article_fields <- c(
      "article_id", "title", "publication_date", "body_sha256", "available_tools"
    )
    if (!identical(json_key(previous[article_fields]), json_key(current[article_fields]))) {
      return(state)
    }
    before <- location_target_lookup(previous)
    after <- location_target_lookup(current)
    same_evidence <- function(key) {
      old <- before[[key]]
      new <- after[[key]]
      if (is.null(old) || !identical(json_key(old), json_key(new))) return(FALSE)
      event <- function(x) {
        row <- Filter(function(e) e$event_index == new$event_index, x$events)[[1L]]
        row$mentions <- NULL
        row
      }
      identical(json_key(event(previous)), json_key(event(current))) &&
        identical(
          json_key(previous$candidate_bundles[[key]]),
          json_key(current$candidate_bundles[[key]])
        )
    }
    accepted <- Filter(same_evidence, accepted)
  }
  if (!length(accepted)) return(state)

  # 3. Check the retained decisions on the current evidence. A removed sibling
  # cannot promote a pending finding, because the saved dispositions are kept.
  reduced <- input
  reduced$target_mention_ids <- as.list(accepted)
  reduced$candidate_bundles <- input$candidate_bundles[accepted]
  response <- prior$model_response
  retain_decisions <- function(d) {
    is.list(d) && length(d$mention_id) == 1L && d$mention_id %in% accepted
  }
  retain_flags <- function(f) {
    is.list(f) && (is.null(f$mention_id) || f$mention_id %in% accepted)
  }
  response$decisions <- Filter(retain_decisions, response$decisions)
  response$review_flags <- Filter(retain_flags, response$review_flags)
  evaluation <- evaluate_location_response(response, reduced, prior$retained_web_trace, schema)
  checked <- publish_location_response(response, reduced, evaluation)
  complete <- whole && length(accepted) == length(targets) && checked$state != "quarantined"
  if (!complete) {
    accepted <- accepted[vapply(accepted, function(key) {
      identical(
        json_key(checked$acceptance_dispositions[[key]]),
        json_key(prior$acceptance_dispositions[[key]])
      )
    }, logical(1))]
    if (!length(accepted)) return(state)
  }

  # 4. Record provenance; partial reuse downgrades validated to
  # completed_partial, and mention_reuse stays sticky across chained replays.
  basis[accepted] <- if (whole) "article_replay" else "mention_reuse"
  if (length(prior$decision_basis)) {
    # A mention-level reuse in the saved run stays one in every later replay.
    inherited <- accepted[vapply(accepted, function(key) {
      identical(prior$decision_basis[[key]], "mention_reuse")
    }, logical(1))]
    basis[inherited] <- "mention_reuse"
  }
  state$state <- if (complete) {
    checked$state
  } else if (length(accepted) == length(targets)) {
    prior$state
  } else {
    "completed_partial"
  }
  state$decision_basis <- as.list(basis)
  state$origin_run_id <- prior$origin_run_id %||% source_run
  state$acceptance_dispositions <- if (complete) {
    checked$acceptance_dispositions
  } else {
    prior$acceptance_dispositions[accepted]
  }
  response$decisions <- Filter(retain_decisions, response$decisions)
  response$review_flags <- Filter(retain_flags, response$review_flags)
  state$model_response <- response
  state$retained_web_trace <- prior$retained_web_trace
  state
}

# Return TRUE when lifecycle.json already holds a complete terminal state
# (quarantined, or validated/completed_partial covering all targets), so a
# resumed fresh run skips invoking the worker.
fresh_article_complete <- function(path, id, targets) {
  if (!file.exists(path)) return(FALSE)
  state <- tryCatch(jsonlite::read_json(path), error = function(e) NULL)
  if (!is.list(state) || !identical(state$article_id, id) || length(state$state) != 1L ||
      !identical(as.character(unlist(state$target_mention_ids, use.names = FALSE)), targets) ||
      !all(c("model_response", "retained_web_trace", "acceptance_dispositions") %in% names(state))) {
    return(FALSE)
  }
  identical(state$state, "quarantined") ||
    (state$state %in% c("validated", "completed_partial") &&
       setequal(names(state$acceptance_dispositions), targets))
}

# Main
############################################################

main <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  check_required_packages(REQUIRED_PACKAGES)
  config <- parse_args(args, config)
  setup_logging(config$log_file, console = TRUE)

  # 1. Resolve upstream runs, verify corpus digest and validate article selection.
  paths <- location_paths(config)
  corpus_sha <- file_sha256(paths$match$corpus)
  check_run_corpus(paths$match, corpus_sha, paths$match$run_id)
  data <- load_location_inputs(paths)
  fresh <- config$mode == "fresh"
  reuse <- nzchar(config$reuse_dir)
  if (!fresh && length(data$targets) && !reuse) {
    stop("Replay needs the saved run in --reuse-dir", call. = FALSE)
  }
  if (fresh && length(data$targets) && !nzchar(config$article_ids)) {
    stop("Supply --article-ids to select articles for a fresh model run", call. = FALSE)
  }
  ids <- if (nzchar(config$article_ids)) {
    requested_article_ids(config$article_ids)
  } else {
    names(data$targets)
  }
  if (length(data$targets) && !length(ids)) stop("The article selection is empty", call. = FALSE)
  unqueued <- setdiff(ids, names(data$targets))
  if (length(unqueued)) {
    stop("Articles outside the review queue: ", toString(unqueued), call. = FALSE)
  }
  # With a saved run, a fresh run covers the whole queue and replays what it does not select.
  fresh_ids <- if (fresh) ids else character()
  if (fresh && reuse) ids <- names(data$targets)

  # 2. Check replay compatibility against --reuse-dir, record run_info.json and
  # write the Codex transport schema for fresh runs.
  reuse_dir <- if (reuse) normalizePath(config$reuse_dir, mustWork = TRUE) else ""
  if (reuse && dir.exists(config$run_dir) && identical(reuse_dir, normalizePath(config$run_dir))) {
    stop("Choose a destination different from the saved run in --reuse-dir", call. = FALSE)
  }
  review <- read_reuse_review(config$reuse_review)
  # Replay makes no model calls, so only max_candidates affects bundle construction.
  settings <- if (fresh) c("model", "effort", "max_candidates", "max_attempts") else "max_candidates"
  info <- list(
    prompt_sha256 = file_sha256(config$prompt_path),
    schema_sha256 = file_sha256(config$schema_path),
    scientific_settings = config[settings],
    run_id = config$run_id,
    mode = config$mode,
    article_ids = as.list(ids),
    fresh_article_ids = as.list(fresh_ids),
    match_run = paths$match$run_id,
    search_run = paths$search$run_id,
    adjudication_run = paths$search$adjudication_run,
    reuse_dir = reuse_dir,
    review_sha256 = if (nzchar(config$reuse_review)) file_sha256(config$reuse_review) else "",
    corpus_sha256 = corpus_sha
  )
  if (reuse) {
    saved <- jsonlite::read_json(file.path(reuse_dir, "run_info.json"))
    for (field in c("prompt_sha256", "schema_sha256")) {
      if (!identical(json_key(info[[field]]), json_key(saved[[field]]))) {
        stop("Saved run uses a different ", field, call. = FALSE)
      }
    }
    # Resolve sibling run directories referenced by reuse receipts for unchanged articles.
    sources <- decision_sources(reuse_dir, saved)
  }
  init_run_dir(
    config$run_dir, info,
    record = list(search_dir = paths$search_dir, match_dir = paths$match_dir)
  )
  schema <- jsonlite::read_json(config$schema_path)
  if (fresh) {
    write_json_atomic(
      codex_transport_schema(schema), file.path(config$run_dir, "model_output_schema.json")
    )
  }

  # 3. Preflight and write input_manifest.json for every article in the run
  # (and evaluate the saved decisions of the articles it replays).
  basis <- character()
  for (id in ids) {
    input <- assemble_location_input(id, data, config$max_candidates)
    manifest <- article_manifest(input)
    article_dir <- file.path(config$run_dir, "articles", id)
    dir.create(article_dir, recursive = TRUE, showWarnings = FALSE)
    manifest_path <- file.path(article_dir, "input_manifest.json")
    if (!file.exists(manifest_path)) {
      write_json_atomic(manifest, manifest_path)
    } else if (!identical(json_key(read_batch_response(manifest_path)), json_key(manifest))) {
      stop("Article inputs changed. Use a new --run-id: ", id, call. = FALSE)
    }
    decision_path <- file.path(article_dir, "lifecycle.json")
    if (reuse && !id %in% fresh_ids) {
      saved_run <- if (id %in% names(sources)) sources[[id]] else reuse_dir
      previous <- if (id %in% names(sources)) {
        read_batch_response(file.path(reuse_dir, "articles", id, "input_manifest.json"))
      }
      state <- reuse_article(
        id, input, previous, manifest,
        file.path(saved_run, "articles", id, "lifecycle.json"), basename(saved_run), schema, review
      )
      existing <- if (file.exists(decision_path)) {
        tryCatch(jsonlite::read_json(decision_path), error = function(e) NULL)
      }
      if (is.null(existing)) {
        write_json_atomic(state, decision_path)
      } else if (!identical(json_key(existing), json_key(state))) {
        stop("Saved replay decision differs. Use a new --run-id: ", id, call. = FALSE)
      }
      basis <- c(basis, unlist(state$decision_basis))
    }
  }

  # 4. Send the incomplete fresh articles to the model, up to config$workers at a
  # time, after every manifest passes preflight. Each worker reads its article body
  # from a temporary RDS rather than the full corpus.
  queue <- Filter(function(id) {
    decision_path <- file.path(config$run_dir, "articles", id, "lifecycle.json")
    !fresh_article_complete(decision_path, id, data$targets[[id]])
  }, fresh_ids)
  active <- list()
  failed <- character()
  if (length(queue)) {
    bodies <- tempfile("location-worker-bodies-")
    dir.create(bodies, mode = "0700")
    on.exit(unlink(bodies, recursive = TRUE), add = TRUE)
  }
  while (length(queue) || length(active)) {
    while (length(active) < config$workers && length(queue)) {
      id <- queue[1]
      queue <- queue[-1]
      body_path <- file.path(bodies, paste0(id, ".rds"))
      saveRDS(data$corpus$body[[match(id, data$corpus$article_id)]], body_path)
      active[[id]] <- processx::process$new(
        file.path(R.home("bin"), "Rscript"),
        c(WORKER, config$run_dir, id, paths$match$corpus, config$timeout_min, body_path),
        stdout = "", stderr = "", cleanup = TRUE
      )
    }
    Sys.sleep(2)
    for (id in names(active)) {
      if (active[[id]]$is_alive()) next
      if (active[[id]]$get_exit_status() != 0L) failed <- c(failed, id)
      unlink(file.path(bodies, paste0(id, ".rds")))
      logger::log_info("Article {id} finished")
      active[[id]] <- NULL
    }
  }
  if (length(failed)) {
    stop("Workers failed for articles: ", toString(failed), ". Resume this run.", call. = FALSE)
  }
  purrr::iwalk(table(basis), \(n, name) logger::log_info("Mentions by {name}: {n}"))
  logger::log_info("Wrote {config$run_dir}")
  invisible(config$run_dir)
}

if (sys.nframe() == 0L) main()
