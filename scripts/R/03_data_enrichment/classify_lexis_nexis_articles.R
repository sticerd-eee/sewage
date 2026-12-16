# ==============================================================================
# LexisNexis Article Classification
# ==============================================================================
#
# Purpose: Classify each selected article for Sewage-Pollution Coverage and its
#          Storm-Overflow Coverage subset using the v3 prompt. Runs are
#          resumable by --run-id; --max-batches caches a partial run without
#          writing classifications.parquet until every batch succeeds.
#
# Author: Jacopo Olivieri
# Date: 2026-10-15
# Date Modified: 2026-12-06
#
# Inputs:
#   - data/processed/lexis_nexis/article_corpus.parquet (override via --corpus)
#   - data/processed/lexis_nexis/hand_labels.parquet (when --sample=hand_labels)
#   - scripts/prompts/lexis_nexis/classification_v3.md
#   - scripts/prompts/lexis_nexis/classification_v3_schema.json
#
# Outputs:
#   - <runs-dir>/<run-id>/classifications.parquet (one vote per article, written once all batches succeed)
#   - <runs-dir>/<run-id>/batches.parquet, manifest.parquet, run_info.json
#   - <runs-dir>/<run-id>/input/ and raw/ (batch prompts, cached responses, invalid diagnostics)
#   - output/log/classify_lexis_nexis_articles.log
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop(
    "Package `here` is required to run this script. ",
    "Install project dependencies first with `rv sync`.",
    call. = FALSE
  )
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "lexis_nexis_runs.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "dplyr",
  "glue",
  "jsonlite",
  "logger",
  "processx",
  "purrr",
  "stringr",
  "tibble"
)

LOG_FILE <- here::here("output", "log", "classify_lexis_nexis_articles.log")

# Configuration
############################################################

LN_DIR <- here::here("data", "processed", "lexis_nexis")
PROMPT_DIR <- here::here("scripts", "prompts", "lexis_nexis")

# Closed pathway vocabulary enforced by prompt v3.
PATHWAYS <- c("storm_overflow", "other", "unspecified")

CONFIG <- list(
  prompt_version = "v3",
  batch_instruction = "Classify the following %d articles.",
  corpus_path = file.path(LN_DIR, "article_corpus.parquet"),
  hand_labels_path = file.path(LN_DIR, "hand_labels.parquet"),
  runs_dir = file.path(LN_DIR, "llm_runs"),
  prompt_path = file.path(PROMPT_DIR, "classification_v3.md"),
  schema_path = file.path(PROMPT_DIR, "classification_v3_schema.json"),
  log_file = LOG_FILE
)

# Parse and validate CLI flags (--run-id, --seed, --sample=hand_labels|all required;
# optional --tool=claude|codex, --batch-size, --workers, --max-batches).
parse_args <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  opts <- lexis_options(args, list(
    run_id = NA_character_,
    sample = NA_character_,
    corpus = config$corpus_path,
    runs_dir = config$runs_dir,
    tool = "claude",
    seed = NA_character_,
    batch_size = "10",
    workers = "4",
    max_batches = NA_character_,
    max_attempts = "3",
    model = NA_character_,
    effort = "high",
    timeout_min = "15"
  ))
  if (is.na(opts$run_id) || is.na(opts$seed)) {
    stop("--run-id and --seed are required.", call. = FALSE)
  }
  if (!safe_run_ids(opts$run_id)) {
    stop("--run-id may contain only letters, numbers, underscores and hyphens.", call. = FALSE)
  }
  opts <- integer_options(opts, "seed", min = 0L)
  opts <- integer_options(
    opts,
    c("batch_size", "workers", "max_batches", "max_attempts", "timeout_min")
  )
  if (!opts$sample %in% c("hand_labels", "all")) {
    stop("Choose --sample=hand_labels or --sample=all.", call. = FALSE)
  }
  if (!opts$tool %in% names(TOOL_MODELS)) {
    stop("--tool must be `claude` or `codex`.", call. = FALSE)
  }
  if (is.na(opts$model)) opts$model <- TOOL_MODELS[[opts$tool]]

  # Every other option keeps its name in the run configuration.
  config <- utils::modifyList(config, opts[setdiff(names(opts), c("corpus", "timeout_min"))])
  config$corpus_path <- opts$corpus
  config$timeout_sec <- opts$timeout_min * 60
  config$run_dir <- file.path(config$runs_dir, config$run_id)
  config
}

# Run identity
############################################################

# Run-identity settings hashed and compared on resume; any change blocks reuse of --run-id.
build_run_info <- function(config) {
  list(
    run_id = config$run_id,
    prompt_version = config$prompt_version,
    prompt_sha256 = file_sha256(config$prompt_path),
    schema_sha256 = file_sha256(config$schema_path),
    tool = config$tool,
    model = config$model,
    effort = config$effort,
    seed = config$seed,
    batch_size = config$batch_size,
    sample = config$sample,
    corpus_sha256 = file_sha256(config$corpus_path)
  )
}

# Stored with the run but not compared when it resumes.
run_record <- function(config) {
  record <- list(corpus_path = normalizePath(config$corpus_path))
  if (config$sample == "hand_labels") {
    record$hand_labels_sha256 <- file_sha256(config$hand_labels_path)
  }
  record
}

# Article selection
############################################################

# Read corpus articles, restricting to hand_labels.parquet filenames when --sample=hand_labels.
load_articles <- function(config) {
  corpus <- read_corpus_articles(config$corpus_path)

  # Only the filenames from the hand-labelled sample enter the selection.
  if (config$sample == "hand_labels") {
    files <- arrow::read_parquet(config$hand_labels_path, col_select = "file")$file
    stopifnot(all(files %in% corpus$file))
    corpus <- dplyr::filter(corpus, file %in% files)
  }
  corpus
}

# Response validation
############################################################

# Enforce v3 response invariants: exact batch ID coverage, binary 0/1 labels,
# nested subset rule (storm_overflow_specific <= sewage_pollution_coverage),
# and exact agreement with pathway_evidence (storm_overflow iff subset = 1;
# non-empty pathways iff coverage = 1).
validate_response <- function(response, expected_ids) {
  if (!is.list(response)) return("response is not a JSON object")
  if (isTRUE(response$is_error) || !identical(response$subtype, "success")) {
    return(glue::glue("CLI error: {response$subtype %||% 'unknown'} {response$result %||% ''}"))
  }
  out <- response$structured_output
  if (is.null(out)) return("no structured_output")

  rows <- out$classifications
  ids <- purrr::map_chr(rows, \(r) as.character(r$article_id %||% NA))
  problems <- character()

  if (!is.numeric(out$n_input) || !isTRUE(out$n_input == length(expected_ids))) {
    problems <- c(problems, paste("n_input must equal", length(expected_ids)))
  }
  if (anyDuplicated(ids)) problems <- c(problems, "duplicate article_id")
  if (!setequal(ids, expected_ids)) {
    problems <- c(problems, glue::glue(
      "IDs differ: missing [{toString(setdiff(expected_ids, ids))}], ",
      "unexpected [{toString(setdiff(ids, expected_ids))}]"
    ))
  }

  for (r in rows) {
    if (!is.character(r$reason) || length(r$reason) != 1L ||
        !"supporting_quote" %in% names(r) ||
        !(is.null(r$supporting_quote) || (is.character(r$supporting_quote) && length(r$supporting_quote) == 1L))) {
      problems <- c(problems, "Invalid reason or supporting_quote")
    }
    labels <- c(r$sewage_pollution_coverage, r$storm_overflow_specific, r$needs_review)
    pathways <- unlist(r$pathway_evidence)
    if (length(labels) != 3L || !is.numeric(labels) || !all(labels %in% c(0, 1))) {
      problems <- c(problems, glue::glue("{r$article_id}: labels not 0/1"))
      next
    }
    if (!"pathway_evidence" %in% names(r) || !all(pathways %in% PATHWAYS) || anyDuplicated(pathways)) {
      problems <- c(problems, glue::glue("{r$article_id}: invalid pathway_evidence"))
    }
    if (r$storm_overflow_specific > r$sewage_pollution_coverage) {
      problems <- c(problems, glue::glue("{r$article_id}: subset label exceeds coverage"))
    }
    if (r$storm_overflow_specific != ("storm_overflow" %in% pathways)) {
      problems <- c(problems, glue::glue("{r$article_id}: subset label disagrees with pathway_evidence"))
    }
    if ((r$sewage_pollution_coverage == 1) != (length(pathways) > 0)) {
      problems <- c(problems, glue::glue("{r$article_id}: coverage disagrees with pathway_evidence"))
    }
  }
  problems
}

# Model responses
############################################################

# The last Codex agent message supplies the classifications and the completed turn supplies usage.
read_codex_response <- function(raw_text) {
  lines <- stringr::str_split_1(raw_text, "\n")
  events <- purrr::map(lines[nzchar(trimws(lines))], jsonlite::parse_json)
  types <- purrr::map_chr(events, \(e) e$type %||% "")
  messages <- purrr::keep(events, \(e) identical(e$type, "item.completed") && identical(e$item$type, "agent_message"))
  completed <- purrr::detect(events, \(e) identical(e$type, "turn.completed"))
  errors <- purrr::keep(events, \(e) e$type %in% c("error", "turn.failed"))

  output <- if (length(messages) > 0) {
    jsonlite::parse_json(messages[[length(messages)]]$item$text)
  }
  ok <- !is.null(output) && !is.null(completed) && length(errors) == 0

  list(
    type = "result",
    subtype = if (ok) "success" else "error",
    is_error = !ok,
    result = if (!ok) jsonlite::toJSON(errors, auto_unbox = TRUE) else NULL,
    structured_output = output,
    usage = completed$usage,
    codex_events = events[!types %in% c("item.completed")]
  )
}

# Models occasionally attach pathway_evidence to uncovered articles; clear stray
# entries to avoid burning a retry and record pathway_repaired = TRUE.
repair_output <- function(out) {
  out$classifications <- purrr::map(out$classifications, \(r) {
    if (identical(as.integer(r$sewage_pollution_coverage), 0L) && length(r$pathway_evidence) > 0) {
      r$pathway_evidence <- list()
      r$repaired <- TRUE
    }
    r
  })
  out
}

# Parse, repair, and validate one finished batch; write valid JSON to raw/ or diagnostics to raw/invalid/.
finish_batch <- function(config, job, manifest, attempt) {
  raw_text <- paste(readLines(job$stdout, warn = FALSE), collapse = "\n")
  expected <- manifest$article_id[manifest$batch == job$batch]
  problems <- tryCatch({
    response <- if (config$tool == "claude") {
      jsonlite::parse_json(raw_text)
    } else {
      read_codex_response(raw_text)
    }
    if (!is.null(response$structured_output)) {
      response$structured_output <- repair_output(response$structured_output)
    }
    validate_response(response, expected)
  }, error = function(e) conditionMessage(e))
  if (!identical(job$proc$get_exit_status(), 0L)) problems <- c(problems, "CLI exited unsuccessfully")

  if (length(problems) == 0) {
    response$batch_attempt <- attempt
    response$run_tool <- config$tool
    response$cli_version <- config$cli_version
    response$run_model <- config$model
    response$run_effort <- config$effort
    # Record wall time directly because Codex responses do not report duration_ms.
    response$wall_ms <- round(as.numeric(difftime(Sys.time(), job$started, units = "secs")) * 1000)
    jsonlite::write_json(
      response, batch_path(config, "raw", job$batch, "json"),
      auto_unbox = TRUE, null = "null", digits = NA, pretty = TRUE
    )
    logger::log_info("Batch {job$batch} valid (attempt {attempt})")
    return(TRUE)
  }

  invalid_path <- file.path(
    config$run_dir, "raw", "invalid",
    sprintf("batch_%03d_attempt_%d.json", job$batch, attempt)
  )
  jsonlite::write_json(
    list(
      problems = problems,
      cli_version = config$cli_version,
      exit_status = job$proc$get_exit_status(),
      stderr = paste(readLines(job$stderr, warn = FALSE), collapse = "\n"),
      stdout = raw_text
    ),
    invalid_path, auto_unbox = TRUE, pretty = TRUE
  )
  logger::log_warn("Batch {job$batch} invalid (attempt {attempt}): {paste(problems, collapse = '; ')}")
  FALSE
}

# Article labels and batch usage
############################################################

# Include cached input in the token total for both tools. Claude also reports list cost.
batch_usage <- function(resp, batch) {
  u <- resp$usage
  num <- \(x) as.numeric(x %||% NA_real_)
  is_codex <- identical(resp$run_tool, "codex")
  tibble::tibble(
    batch = batch,
    batch_attempt = as.integer(resp$batch_attempt),
    tool = resp$run_tool %||% "claude",
    cli_version = resp$cli_version %||% NA_character_,
    models = if (is_codex) resp$run_model else paste(names(resp$modelUsage), collapse = ";"),
    effort = resp$run_effort %||% NA_character_,
    input_tokens = if (is_codex) {
      num(u$input_tokens)
    } else {
      num(u$input_tokens) + num(u$cache_creation_input_tokens) + num(u$cache_read_input_tokens)
    },
    cached_input_tokens = if (is_codex) num(u$cached_input_tokens) else num(u$cache_read_input_tokens),
    output_tokens = num(u$output_tokens),
    reasoning_tokens = if (is_codex) num(u$reasoning_output_tokens) else num(u$output_tokens_details$thinking_tokens),
    wall_ms = num(resp$wall_ms %||% resp$duration_ms),
    list_cost_usd = num(resp$total_cost_usd)
  )
}

# Assemble classifications.parquet and batches.parquet once every manifest batch
# is cached; quote_found is a diagnostic verbatim check only and does not filter articles.
collect_results <- function(config, manifest, articles) {
  batch_ids <- sort(unique(manifest$batch))
  raw_files <- batch_path(config, "raw", batch_ids, "json")
  if (!all(file.exists(raw_files))) {
    logger::log_info(
      "Partial run: {sum(file.exists(raw_files))}/{length(raw_files)} batches cached. ",
      "Rerun without --max-batches to finish and collect classifications."
    )
    return(invisible(NULL))
  }

  responses <- purrr::map(raw_files, read_batch_response)

  # For quote_found, standardise quotation marks, dashes and whitespace in both texts.
  text_lookup <- articles |>
    dplyr::transmute(article_id, text = normalise_text(paste(heading, body, sep = "\n")))

  classifications <- purrr::map2(responses, batch_ids, \(resp, b) {
    purrr::map(resp$structured_output$classifications, \(r) {
      tibble::tibble(
        article_id = as.character(r$article_id),
        batch = b,
        batch_attempt = as.integer(resp$batch_attempt),
        sewage_pollution_coverage = as.integer(r$sewage_pollution_coverage),
        storm_overflow_specific = as.integer(r$storm_overflow_specific),
        pathway_evidence = paste(sort(unlist(r$pathway_evidence)), collapse = ";"),
        pathway_repaired = isTRUE(r$repaired),
        needs_review = as.integer(r$needs_review),
        reason = r$reason,
        supporting_quote = r$supporting_quote %||% NA_character_
      )
    }) |>
      purrr::list_rbind()
  }) |>
    purrr::list_rbind() |>
    dplyr::left_join(dplyr::distinct(manifest, article_id, file), by = "article_id") |>
    dplyr::left_join(text_lookup, by = "article_id") |>
    dplyr::mutate(
      quote_found = stringr::str_detect(text, stringr::fixed(dplyr::na_if(normalise_text(supporting_quote), ""))),
      run_id = config$run_id,
      prompt_version = config$prompt_version
    ) |>
    dplyr::select(-text) |>
    dplyr::relocate(run_id, prompt_version, article_id, file)

  batches <- purrr::map2(responses, batch_ids, batch_usage) |>
    purrr::list_rbind()

  # Write classifications.parquet last, so its presence marks a complete run.
  arrow::write_parquet(batches, file.path(config$run_dir, "batches.parquet"))
  arrow::write_parquet(classifications, file.path(config$run_dir, "classifications.parquet"))

  n_total <- nrow(manifest)
  logger::log_info(
    "Collected {nrow(classifications)} of {n_total} articles from {nrow(batches)} batches; ",
    "models: {toString(unique(batches$models))}"
  )
  logger::log_info(
    "Coverage = 1: {sum(classifications$sewage_pollution_coverage)}; ",
    "storm-overflow subset = 1: {sum(classifications$storm_overflow_specific)}; ",
    "needs_review = 1: {sum(classifications$needs_review)}"
  )
  logger::log_info(
    "Quotes: {sum(classifications$quote_found, na.rm = TRUE)} found verbatim, ",
    "{sum(!classifications$quote_found, na.rm = TRUE)} not found, ",
    "{sum(is.na(classifications$quote_found))} missing or blank"
  )
  logger::log_info(
    "Tokens: {sum(batches$input_tokens)} input ({sum(batches$cached_input_tokens)} cached), ",
    "{sum(batches$output_tokens)} output ({sum(batches$reasoning_tokens, na.rm = TRUE)} reasoning); ",
    "list-price equivalent ${round(sum(batches$list_cost_usd, na.rm = TRUE), 2)}"
  )
  invisible(classifications)
}

# Main
############################################################

main <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  check_required_packages(REQUIRED_PACKAGES)
  config <- parse_args(args, config)
  setup_logging(config$log_file, console = TRUE)
  # Unset any shell API key so the Claude CLI authenticates via local subscription
  # login rather than per-token API billing.
  Sys.unsetenv("ANTHROPIC_API_KEY")

  init_run_dir(
    config$run_dir, build_run_info(config), run_record(config),
    version_field = "cli_version"
  )
  purrr::walk(
    file.path(config$run_dir, c("input", "raw", file.path("raw", "invalid"))),
    dir.create, recursive = TRUE, showWarnings = FALSE
  )
  articles <- load_articles(config)
  manifest <- build_manifest(config, articles)
  pending <- pending_batches(config, manifest)
  # Each response of a session that makes calls is stamped with that session's CLI version.
  if (length(pending) > 0) config$cli_version <- cli_version(config$tool)
  run_batches(config, manifest, pending, finish_batch)
  collect_results(config, manifest, articles)
}

if (sys.nframe() == 0L) main()
