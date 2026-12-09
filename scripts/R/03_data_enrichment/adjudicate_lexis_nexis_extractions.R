# ==============================================================================
# LexisNexis Event and Place Adjudication
# ==============================================================================
#
# Purpose: Reconcile three extractions per covered article. Fresh mode
#          auto-accepts substantively unanimous extractions with verbatim quotes
#          and sends disputed articles to Codex with blinded A/B/C candidates;
#          replay mode deterministically re-validates and re-exports a saved
#          --decision-run without making model calls.
#
# Author: Jacopo Olivieri
# Date: 2026-10-19
# Date Modified: 2026-12-06
#
# Inputs:
#   - data/processed/lexis_nexis/article_corpus.parquet (override via --corpus)
#   - <labels> (combined article_coverage_labels.parquet named in --labels)
#   - <runs-dir>/<run-id>/{extractions,events,mentions}.parquet (three --source-runs)
#   - scripts/prompts/lexis_nexis/extraction_schema.json and adjudication_schema.json
#   - Fresh mode: scripts/prompts/lexis_nexis/adjudication.md,
#     adjudication_extraction_definitions.md, and private extraction_examples.md
#   - Replay mode: saved instructions.md, run_info.json, input/, mappings/, raw/ in --decision-run
#
# Outputs:
#   - <output-root>/<run-id>/article_status.parquet, routing.parquet, votes.parquet,
#     split_diagnostics.parquet
#   - <output-root>/<run-id>/extractions.parquet, events.parquet, mentions.parquet,
#     accepted.json, provenance.json (accepted articles only; flagged articles under proposed/)
#   - <output-root>/<run-id>/replay_info.json (replay) or run_info.json, instructions.md,
#     batch_schema.json, input/, mappings/, raw/, batches/ (fresh)
#   - output/log/adjudicate_lexis_nexis_extractions.log
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.", call. = FALSE)
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "lexis_nexis_runs.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "lexis_nexis_extraction.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "lexis_nexis_adjudication.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "digest",
  "dplyr",
  "glue",
  "jsonlite",
  "logger",
  "processx",
  "purrr",
  "tibble"
)

LOG_FILE <- here::here("output", "log", "adjudicate_lexis_nexis_extractions.log")

# Configuration
############################################################

LN_DIR <- here::here("data", "processed", "lexis_nexis")
PROMPT_DIR <- here::here("scripts", "prompts", "lexis_nexis")

CONFIG <- list(
  model = "gpt-6-astra",
  effort = "medium",
  runs_dir = file.path(LN_DIR, "llm_runs"),
  output_root = file.path(LN_DIR, "adjudications"),
  examples_path = Sys.getenv(
    "LEXIS_NEXIS_EXTRACTION_EXAMPLES",
    file.path(LN_DIR, "extraction_examples.md")
  ),
  corpus_path = file.path(LN_DIR, "article_corpus.parquet"),
  extraction_prompt = file.path(PROMPT_DIR, "adjudication_extraction_definitions.md"),
  extraction_schema = file.path(PROMPT_DIR, "extraction_schema.json"),
  adjudication_prompt = file.path(PROMPT_DIR, "adjudication.md"),
  schema_path = file.path(PROMPT_DIR, "adjudication_schema.json"),
  log_file = LOG_FILE
)

# Parse CLI flags for --mode=fresh (explicit settings and --source-runs) or
# --mode=replay (inherits settings and selection from --decision-run).
parse_args <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  opts <- lexis_options(args, list(
    mode = "",
    run_id = "",
    seed = "",
    source_runs = "",
    decision_run = "",
    model = config$model,
    effort = config$effort,
    corpus = config$corpus_path,
    labels = "",
    runs_dir = config$runs_dir,
    output_root = config$output_root,
    article_ids = "",
    prepare_only = "false",
    max_articles = "",
    timeout_min = "15",
    batch_size = "5",
    workers = "4",
    max_input_tokens = "60000"
  ))
  if (!opts$mode %in% c("replay", "fresh")) {
    stop("Choose --mode=replay or --mode=fresh", call. = FALSE)
  }
  if (!safe_run_ids(opts$run_id)) stop("Safe --run-id required", call. = FALSE)
  if (opts$mode == "replay") {
    replay_options <- "^--(mode|run-id|decision-run|corpus|labels|runs-dir|output-root)="
    if (any(!grepl(replay_options, args))) {
      stop("Replay takes the model, settings and selection from the saved decision run",
           call. = FALSE)
    }
    if (!nzchar(opts$decision_run)) stop("Replay requires --decision-run", call. = FALSE)
    opts$decision_run <- normalizePath(opts$decision_run, mustWork = TRUE)
    saved <- jsonlite::read_json(file.path(opts$decision_run, "run_info.json"))
    # Version 2 archives predate hashing corpus_sha256 and labels_sha256 in settings; v3 records and checks both.
    if (length(saved$version) != 1L || !saved$version %in% c(2L, 3L)) {
      stop("Unsupported decision run version", call. = FALSE)
    }
    opts$saved <- saved
    opts$source_runs <- paste(unlist(saved$source_runs), collapse = ",")
    for (field in c("model", "effort", "seed", "batch_size")) {
      if (length(saved[[field]]) != 1L) stop("Missing saved setting: ", field, call. = FALSE)
      opts[[field]] <- as.character(saved[[field]])
    }
  } else if (nzchar(opts$decision_run)) {
    stop("--decision-run is for replay", call. = FALSE)
  }
  if (!nzchar(opts$seed)) stop("--seed is required.", call. = FALSE)
  if (!nzchar(opts$labels)) stop("--labels is required.", call. = FALSE)
  # The seed is checked but stays text. Candidate order and saved decision runs use the string.
  integer_options(opts, "seed", min = 0L)
  opts <- integer_options(
    opts,
    c("batch_size", "workers", "max_input_tokens", "timeout_min", "max_articles")
  )
  if (!opts$prepare_only %in% c("true", "false")) {
    stop("--prepare-only must be true or false", call. = FALSE)
  }
  opts$prepare_only <- opts$prepare_only == "true"
  opts$source_runs <- three_source_runs(opts$source_runs)

  # Every other option keeps its name in the run configuration.
  config <- utils::modifyList(config, opts[setdiff(names(opts), c("corpus", "labels"))])
  config$corpus_path <- opts$corpus
  config$labels_path <- opts$labels
  config
}

# Decision files and output tables
############################################################

# Export full-sample status/diagnostics alongside accepted-only JSON, provenance,
# and Parquet tables; articles with any review_flags are held out of accepted exports.
save_adjudication <- function(results, status, out_dir) {
  results <- results[order(vapply(results, function(r) r$article_id, character(1)))]
  # A review flag holds back the whole article, including its events and places.
  accepted <- results[vapply(results, function(r) length(r$review_flags) == 0L, logical(1))]
  write_json_file(unname(accepted), file.path(out_dir, "accepted.json"))
  fields <- c("article_id", "base_candidate", "event_provenance", "mention_provenance", "override_reasons")
  write_json_file(lapply(unname(accepted), `[`, fields), file.path(out_dir, "provenance.json"))
  articles <- list(tibble::tibble(
    article_id = character(), reason = character(), any_event = integer(),
    any_storm_overflow = integer(), event_count = integer(), finest_place_type = character()
  ))
  events <- list(tibble::tibble(
    article_id = character(), event_index = integer(), event_kind = character(),
    pathway = character(), operator = character(), polluter_type = character(),
    period_text = character(), non_uk = integer(), evidence_quote = character()
  ))
  mentions <- list(tibble::tibble(
    article_id = character(), event_index = integer(), mention_index = integer(),
    name = character(), type = character(), role = character(), quote = character()
  ))
  for (record in accepted) {
    id <- record$article_id
    articles[[length(articles) + 1L]] <- c(list(article_id = id, reason = record$reason), article_outcomes(record))
    for (i in seq_along(record$events)) {
      event <- record$events[[i]]
      events[[length(events) + 1L]] <- list(
        article_id = id, event_index = i, event_kind = event$event_kind,
        pathway = paste(unlist(event$pathway), collapse = ";"), operator = event$operator %||% NA_character_,
        polluter_type = event$polluter_type, period_text = event$period_text %||% NA_character_,
        non_uk = as.integer(event$non_uk), evidence_quote = event$evidence_quote
      )
      for (j in seq_along(event$mentions)) {
        parent <- list(article_id = id, event_index = i, mention_index = j)
        mentions[[length(mentions) + 1L]] <- c(parent, event$mentions[[j]])
      }
    }
  }
  arrow::write_parquet(dplyr::bind_rows(articles), file.path(out_dir, "extractions.parquet"))
  arrow::write_parquet(dplyr::bind_rows(events), file.path(out_dir, "events.parquet"))
  arrow::write_parquet(dplyr::bind_rows(mentions), file.path(out_dir, "mentions.parquet"))
  arrow::write_parquet(status, file.path(out_dir, "article_status.parquet"))
  arrow::write_parquet(split_diagnostics(results), file.path(out_dir, "split_diagnostics.parquet"))
}

# Source extractions and blinded candidates
############################################################

# Assemble the three-tier prompt hierarchy: extraction definitions + examples <
# adjudication rules < batch response contract.
adjudication_instructions <- function(config) {
  definitions <- assemble_extraction_prompt(config$extraction_prompt, config$examples_path)
  paste("Extraction definitions (adjudication instructions below control the output format):",
    paste(definitions, collapse = "\n"),
    "ADJUDICATION INSTRUCTIONS (take precedence over extraction output instructions):",
    paste(readLines(config$adjudication_prompt, warn = FALSE), collapse = "\n"),
    paste("BATCH RESPONSE CONTRACT (takes precedence for the outer response format):",
      "Input contains an articles array. Adjudicate each article independently using the rules above.",
      "Return exactly one object with an adjudications array containing one adjudication object per input article.",
      "Preserve each article_id exactly. Candidate labels and event/mention IDs are local to that article.",
      "Never transfer evidence, candidates, places or provenance between articles.",
      "Each adjudication object must satisfy the supplied per-article schema and rules.", sep = "\n"), sep = "\n\n")
}

# The articles to adjudicate: the saved selection in replay, the --article-ids
# file, or every article the three runs extracted.
select_articles <- function(config, extracted_ids) {
  labels <- arrow::read_parquet(config$labels_path)
  covered <- labels$article_id[labels$sewage_pollution_coverage == 1L]
  if (anyNA(covered) || anyDuplicated(labels$article_id)) {
    stop("Invalid covered article IDs", call. = FALSE)
  }
  selected <- if (config$mode == "replay") {
    as.character(unlist(config$saved$selected_ids))
  } else if (nzchar(config$article_ids)) {
    listed <- trimws(readLines(config$article_ids, warn = FALSE))
    listed[nzchar(listed)]
  } else {
    extracted_ids
  }
  if (!length(selected) || anyDuplicated(selected) ||
      !all(selected %in% intersect(extracted_ids, covered))) {
    stop("Invalid selected article IDs", call. = FALSE)
  }
  # A full run must account for every positive combined coverage label.
  full_sample <- if (config$mode == "fresh") {
    !nzchar(config$article_ids)
  } else {
    identical(config$saved$selection, "all_covered")
  }
  if (full_sample && !setequal(selected, covered)) {
    stop("Covered article IDs differ", call. = FALSE)
  }
  list(ids = sort(selected), full_sample = full_sample)
}

# The model recorded by each extraction run. A run that records its corpus or
# its combined labels must have used the current ones.
source_run_models <- function(config, corpus_sha, labels_sha) {
  lapply(config$source_runs, function(run) {
    path <- file.path(config$runs_dir, run, "run_info.json")
    if (!file.exists(path)) return(NULL)
    info <- jsonlite::read_json(path)
    check_run_corpus(info, corpus_sha, run)
    if (!is.null(info[["labels_sha256"]]) && !identical(info[["labels_sha256"]], labels_sha)) {
      stop("Extraction run used different combined labels: ", run, call. = FALSE)
    }
    info[["model"]]
  })
}

# One row per selected article recording whether it auto-resolves (unanimous) or requires adjudication.
routing_table <- function(ids, jobs) {
  tibble::tibble(
    article_id = ids,
    route = vapply(jobs, function(job) job$route$route, character(1)),
    substantive_unanimity = vapply(jobs, function(job) job$route$substantive_unanimity, logical(1)),
    all_source_quotes_valid = vapply(jobs, function(job) job$route$all_quotes_valid, logical(1))
  )
}

# One row per article and outcome, with the three runs' vote counts.
votes_table <- function(jobs) {
  rows <- list()
  for (job in jobs) {
    for (field in names(job$votes)) {
      vote <- job$votes[[field]]
      rows[[length(rows) + 1L]] <- tibble::tibble(
        article_id = job$id,
        field = field,
        majority = vote$majority %||% NA_character_,
        vote_counts_json = json_key(vote$counts),
        unanimous = vote$unanimous,
        three_way_split = vote$three_way_split
      )
    }
  }
  dplyr::bind_rows(rows)
}

# Load and align the three extraction runs, build deterministically blinded
# candidate jobs, and separate resume-checked settings from run metadata.
prepare_adjudication <- function(config) {
  schema <- jsonlite::read_json(config$schema_path)
  extraction_schema <- jsonlite::read_json(config$extraction_schema)$properties$extractions$items
  runs <- lapply(config$source_runs, function(run) {
    read_extraction_run(file.path(config$runs_dir, run), extraction_schema)
  })
  extracted_ids <- sort(names(runs[[1]]))
  aligned <- vapply(runs, function(run) setequal(names(run), extracted_ids), logical(1))
  if (!all(aligned)) stop("Source article IDs are not aligned", call. = FALSE)
  selection <- select_articles(config, extracted_ids)
  ids <- selection$ids

  corpus <- arrow::read_parquet(config$corpus_path) |> as.data.frame()
  corpus$article_id <- sub("\\.docx$", "", corpus$file)
  if (anyDuplicated(corpus$article_id) || !all(ids %in% corpus$article_id)) {
    stop("Corpus IDs missing or duplicated", call. = FALSE)
  }
  corpus <- corpus[match(ids, corpus$article_id), , drop = FALSE]
  if (anyNA(corpus[, c("heading", "body")])) stop("Missing article text", call. = FALSE)

  instructions <- if (config$mode == "fresh") {
    adjudication_instructions(config)
  } else {
    saved_instructions <- file.path(config$decision_run, "instructions.md")
    paste(readLines(saved_instructions, warn = FALSE), collapse = "\n")
  }
  jobs <- lapply(seq_along(ids), function(i) {
    records <- lapply(runs, `[[`, ids[i])
    build_adjudication_job(corpus[i, , drop = FALSE], records, config$source_runs, config$seed)
  })

  # A resume or replay must agree on these settings. Worker count, time-outs and the
  # token ceiling only change how requests are packed, so they are recorded but not compared.
  settings <- list(
    version = if (config$mode == "fresh") 3L else config$saved$version,
    model = config$model,
    effort = config$effort,
    batch_size = config$batch_size,
    source_runs = as.list(config$source_runs),
    seed = config$seed,
    selected_ids = as.list(ids),
    instructions_sha256 = digest::digest(instructions, algo = "sha256"),
    schema_sha256 = file_sha256(config$schema_path),
    extraction_schema_sha256 = file_sha256(config$extraction_schema),
    source_parquet_sha256 = lapply(config$source_runs, function(run) {
      tables <- paste0(c("extractions", "events", "mentions"), ".parquet")
      as.list(file_sha256(file.path(config$runs_dir, run, tables)))
    })
  )
  corpus_sha <- file_sha256(config$corpus_path)
  labels_sha <- file_sha256(config$labels_path)
  # Version 2 archives predated hashing corpus_sha256 and labels_sha256 in compared settings.
  if (settings$version == 3L) {
    settings$corpus_sha256 <- corpus_sha
    settings$labels_sha256 <- labels_sha
  }
  record <- list(
    run_id = config$run_id,
    tool = "codex",
    selection = if (selection$full_sample) "all_covered" else "article_ids",
    source_models = source_run_models(config, corpus_sha, labels_sha),
    workers = config$workers,
    max_input_tokens = config$max_input_tokens,
    corpus_path = normalizePath(config$corpus_path),
    labels_path = normalizePath(config$labels_path),
    runs_dir = normalizePath(config$runs_dir)
  )

  routing <- routing_table(ids, jobs)
  purrr::pwalk(dplyr::count(routing, route), \(route, n) logger::log_info("Route {route}: {n}"))
  list(
    jobs = jobs,
    routing = routing,
    votes = votes_table(jobs),
    schema = schema,
    instructions = instructions,
    batch_schema = adjudication_batch_schema(schema),
    settings = settings,
    record = record
  )
}

# Replay saved decisions
############################################################

# Re-verify saved settings, per-article input payloads, blinding mappings, and
# cached decisions from --decision-run before writing any output (zero model calls).
replay_adjudication <- function(config, destination, prepared) {
  archive <- config$decision_run
  manifest_sha <- file_sha256(file.path(archive, "run_info.json"))
  # Replay checks the saved inputs and instructions even when the archive has moved.
  for (field in names(prepared$settings)) {
    if (!identical(json_key(config$saved[[field]]), json_key(prepared$settings[[field]]))) {
      stop("Saved decision run mismatch: ", field, call. = FALSE)
    }
  }
  ids <- prepared$routing$article_id
  keys <- vapply(ids, digest::digest, character(1), algo = "sha256", serialize = FALSE)
  filenames <- paste0(keys, ".json")
  raw <- file.path(archive, "raw")
  if (!setequal(list.files(raw, pattern = "[.]json$"), filenames)) {
    stop("Incomplete saved decision cache", call. = FALSE)
  }
  hashes <- file_sha256(file.path(raw, sort(filenames, method = "radix")))
  cache_sha <- digest::digest(paste0(hashes, "\n", collapse = ""), algo = "sha256", serialize = FALSE)

  results <- setNames(vector("list", length(ids)), ids)
  status <- tibble::tibble(article_id = ids, status = "accepted", error = NA_character_)
  for (i in seq_along(ids)) {
    job <- prepared$jobs[[i]]
    filename <- filenames[i]
    saved <- jsonlite::read_json(file.path(archive, "input", filename))
    mapping <- list(candidates = as.list(job$mapping), source_lineage = job$source_lineage)
    saved_mapping <- jsonlite::read_json(file.path(archive, "mappings", filename))
    if (json_key(saved) != json_key(job$payload) || json_key(saved_mapping) != json_key(mapping)) {
      stop("Saved article, candidate inputs or source mapping differ: ", ids[i], call. = FALSE)
    }
    decision <- jsonlite::read_json(file.path(raw, filename))
    validate_adjudication(decision, job$candidates, job$text, job$votes, prepared$schema)
    results[[i]] <- decision
    if (length(decision$review_flags)) status$status[i] <- "pending_human_review"
  }
  # Nothing is written until every saved decision has passed its checks.
  dir.create(file.path(destination, "proposed"), recursive = TRUE)
  for (i in which(status$status == "pending_human_review")) {
    write_json_file(results[[i]], file.path(destination, "proposed", filenames[i]))
  }
  save_adjudication(results, status, destination)
  arrow::write_parquet(prepared$routing, file.path(destination, "routing.parquet"))
  arrow::write_parquet(prepared$votes, file.path(destination, "votes.parquet"))
  replay_info <- list(
    run_id = config$run_id,
    mode = "replay",
    created_at = format(Sys.time(), "%FT%T%z"),
    source_run = basename(archive),
    decision_run = archive,
    model = config$model,
    effort = config$effort,
    source_runs = as.list(config$source_runs),
    runs_dir = normalizePath(config$runs_dir),
    corpus = normalizePath(config$corpus_path),
    corpus_sha256 = file_sha256(config$corpus_path),
    labels = normalizePath(config$labels_path),
    manifest_sha256 = manifest_sha,
    decision_cache_sha256 = cache_sha
  )
  write_json_file(replay_info, file.path(destination, "replay_info.json"))
  purrr::pwalk(dplyr::count(status, status), \(status, n) logger::log_info("Status {status}: {n}"))
  invisible(list(routing = prepared$routing, status = status, results = results))
}

# Resolve and save article decisions
############################################################

# Initialise or resume a fresh adjudication run: reuse valid cached decisions,
# auto-accept unanimous articles, pack token-budgeted batches, and dispatch Codex workers.
run_fresh_adjudication <- function(config, out_dir, prepared, start_request) {
  jobs <- prepared$jobs
  ids <- prepared$routing$article_id
  logger::log_info("Adjudicating {length(ids)} articles in {config$run_id}")
  # 1. Initialise run directory, persist frozen instructions/schema and routing/votes tables.
  init_run_dir(out_dir, prepared$settings, prepared$record)
  out_dir <- normalizePath(out_dir, mustWork = TRUE)
  for (dir in c("input", "mappings", "raw", "proposed", "batches")) {
    dir.create(file.path(out_dir, dir), showWarnings = FALSE)
  }
  # Every request sends the instructions and batch schema saved with the run.
  request <- list(
    model = config$model,
    effort = config$effort,
    prompt_path = file.path(out_dir, "instructions.md"),
    schema_path = file.path(out_dir, "batch_schema.json")
  )
  writeLines(prepared$instructions, request$prompt_path)
  write_json_file(prepared$batch_schema, request$schema_path)
  arrow::write_parquet(prepared$routing, file.path(out_dir, "routing.parquet"))
  arrow::write_parquet(prepared$votes, file.path(out_dir, "votes.parquet"))
  results <- list()
  status <- tibble::tibble(article_id = ids, status = "awaiting_adjudication", error = NA_character_)
  # Each validated decision is saved by article under raw/, so a resume can reuse it.
  # A decision already saved there is never overwritten.
  filenames <- paste0(vapply(ids, digest::digest, character(1), algo = "sha256", serialize = FALSE), ".json")
  record_result <- function(i, outcome) {
    job <- jobs[[i]]
    raw_path <- file.path(out_dir, "raw", filenames[i])
    error <- tryCatch({
      if (inherits(outcome, "error")) stop(outcome)
      validate_adjudication(outcome, job$candidates, job$text, job$votes, prepared$schema)
      if (!file.exists(raw_path)) write_json_file(outcome, raw_path)
      NULL
    }, error = identity)
    if (!is.null(error)) {
      status$status[i] <<- "error"
      status$error[i] <<- conditionMessage(error)
      logger::log_error("Adjudication error for {ids[i]}: {conditionMessage(error)}")
      return(invisible(NULL))
    }
    results[[ids[i]]] <<- outcome
    pending_review <- length(outcome$review_flags) > 0L
    status$status[i] <<- if (pending_review) "pending_human_review" else "accepted"
    if (pending_review) write_json_file(outcome, file.path(out_dir, "proposed", filenames[i]))
  }
  # 2. Reuse cached raw/ decisions, auto-adjudicate unanimous articles, and queue disputed articles.
  pending <- integer()
  for (i in seq_along(jobs)) {
    j <- jobs[[i]]
    filename <- filenames[i]
    raw_path <- file.path(out_dir, "raw", filename)
    write_json_file(j$payload, file.path(out_dir, "input", filename))
    mapping <- list(candidates = as.list(j$mapping), source_lineage = j$source_lineage)
    write_json_file(mapping, file.path(out_dir, "mappings", filename))
    unlink(file.path(out_dir, "proposed", filename))
    if (file.exists(raw_path)) {
      # A saved decision that no longer validates stops the run. It is never replaced silently.
      record_result(i, tryCatch(jsonlite::read_json(raw_path), error = identity))
      if (status$status[i] == "error") {
        stop("Saved decision for article ", j$id, " is invalid: ", status$error[i],
             ". Correct or delete ", raw_path, ", then resume.", call. = FALSE)
      }
    } else if (j$route$route == "unanimous") {
      label <- names(j$mapping)[j$mapping == config$source_runs[j$route$chosen]]
      record_result(i, auto_adjudication(j$candidates[[match(label, LETTERS[1:3])]]))
    } else {
      pending <- c(pending, i)
    }
  }
  # 3. Pack pending articles into token-budgeted batches (+1,024-token headroom for JSON framing).
  if (!is.na(config$max_articles)) pending <- head(pending, config$max_articles)
  shared_text <- paste(prepared$instructions, json_key(prepared$batch_schema))
  shared_tokens <- estimate_adjudication_tokens(shared_text) + 1024
  sizes <- vapply(jobs[pending], function(j) {
    estimate_adjudication_tokens(json_key(j$payload))
  }, numeric(1))
  packed <- pack_adjudication_batches(
    sizes, config$batch_size, config$max_input_tokens, shared_tokens
  )
  for (i in pending[packed$oversized]) {
    record_result(i, simpleError("Article exceeds estimated input-token ceiling"))
  }
  batches <- lapply(packed$batches, function(indexes) pending[indexes])
  estimated <- length(batches) * shared_tokens + sum(sizes[unlist(packed$batches)])
  logger::log_info("{length(batches)} requests planned, about {estimated} input tokens in total")
  # 4. Dispatch concurrent Codex requests, checkpoint article_status.parquet, and export final tables.
  if (!config$prepare_only && length(batches)) {
    save_adjudication(results, status, out_dir)
    logger::log_info(
      "Dispatching {length(batches)} requests with up to {config$workers} concurrent requests"
    )
    run_adjudication_batches(
      batches, jobs, request, out_dir, config$workers, config$timeout_min,
      on_result = function(indexes, value) {
        outputs <- if (inherits(value, "error")) {
          rep(list(value), length(indexes))
        } else {
          split_adjudication_batch(value, ids[indexes])
        }
        for (k in seq_along(indexes)) record_result(indexes[k], outputs[[k]])
        arrow::write_parquet(status, file.path(out_dir, "article_status.parquet"))
      },
      start_request = start_request
    )
  }
  save_adjudication(results, status, out_dir)
  purrr::pwalk(dplyr::count(status, status), \(status, n) logger::log_info("Status {status}: {n}"))
  invisible(list(routing = prepared$routing, status = status, results = results))
}

# Main
############################################################

main <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG,
                 start_request = start_adjudication_batch) {
  check_required_packages(REQUIRED_PACKAGES)
  config <- parse_args(args, config)
  setup_logging(config$log_file, console = TRUE)
  out_dir <- file.path(config$output_root, config$run_id)
  if (config$mode == "replay" && file.exists(out_dir)) {
    stop("Output already exists at ", out_dir,
         ". To rebuild separately, choose an unused --run-id.", call. = FALSE)
  }
  prepared <- prepare_adjudication(config)
  if (config$mode == "replay") return(replay_adjudication(config, out_dir, prepared))
  run_fresh_adjudication(config, out_dir, prepared, start_request)
}

# Exit non-zero if any article errored so pipeline runners halt; valid decisions stay cached under raw/.
if (sys.nframe() == 0L) {
  result <- main()
  if (any(result$status$status == "error")) {
    stop("Adjudication errors remain. Inspect article_status.parquet and resume.", call. = FALSE)
  }
}
