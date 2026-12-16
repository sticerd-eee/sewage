# ==============================================================================
# LexisNexis Event and Place Extraction
# ==============================================================================
#
# Purpose: Extract reported pollution events and their place mentions from
#          articles with Sewage-Pollution Coverage. Runs are resumable by
#          --run-id; --max-batches caches a partial run without writing the
#          collected Parquet tables until every batch succeeds.
#
# Author: Jacopo Olivieri
# Date: 2026-10-16
# Date Modified: 2026-12-06
#
# Inputs:
#   - data/processed/lexis_nexis/article_corpus.parquet (override via --corpus)
#   - <labels> (combined article_coverage_labels.parquet named in --labels)
#   - scripts/prompts/lexis_nexis/extraction.md and extraction_schema.json
#   - data/processed/lexis_nexis/extraction_examples.md (private; override via $LEXIS_NEXIS_EXTRACTION_EXAMPLES)
#   - Optional --article-ids file restricting the selection to listed covered articles
#
# Outputs:
#   - <runs-dir>/<run-id>/extractions.parquet (article grain), events.parquet (article-event grain),
#     and mentions.parquet (article-event-mention grain)
#   - <runs-dir>/<run-id>/pathway_diagnostics.parquet (extraction vs classification comparison)
#   - <runs-dir>/<run-id>/batches.parquet, manifest.parquet, run_info.json, and raw/ responses
#   - output/log/extract_lexis_nexis_events.log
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
source(here::here("scripts", "R", "utils", "lexis_nexis_extraction.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "digest",
  "dplyr",
  "glue",
  "jsonlite",
  "logger",
  "processx",
  "purrr",
  "stringr",
  "tibble"
)

LOG_FILE <- here::here("output", "log", "extract_lexis_nexis_events.log")

# Configuration
############################################################

LN_DIR <- here::here("data", "processed", "lexis_nexis")
PROMPT_DIR <- here::here("scripts", "prompts", "lexis_nexis")

CONFIG <- list(
  batch_instruction = "Extract events and places from the following %d articles.",
  corpus_path = file.path(LN_DIR, "article_corpus.parquet"),
  runs_dir = file.path(LN_DIR, "llm_runs"),
  rules_path = file.path(PROMPT_DIR, "extraction.md"),
  # Worked examples quote licensed article excerpts and are stored outside git.
  examples_path = Sys.getenv(
    "LEXIS_NEXIS_EXTRACTION_EXAMPLES",
    file.path(LN_DIR, "extraction_examples.md")
  ),
  schema_path = file.path(PROMPT_DIR, "extraction_schema.json"),
  log_file = LOG_FILE
)

# Parse and validate CLI flags (--run-id, --seed, --labels required;
# optional --article-ids, --tool, --batch-size, --workers, --max-batches).
parse_args <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  opts <- lexis_options(args, list(
    run_id = NA_character_,
    corpus = config$corpus_path,
    runs_dir = config$runs_dir,
    tool = "claude",
    labels = NA_character_,
    article_ids = "",
    seed = NA_character_,
    batch_size = "5",
    workers = "4",
    max_batches = NA_character_,
    max_attempts = "3",
    model = NA_character_,
    effort = "low",
    timeout_min = "15"
  ))
  if (is.na(opts$run_id) || is.na(opts$seed) || is.na(opts$labels)) {
    stop("--run-id, --seed and --labels are required.", call. = FALSE)
  }
  if (!safe_run_ids(opts$run_id)) {
    stop("--run-id may contain only letters, numbers, underscores and hyphens.", call. = FALSE)
  }
  opts <- integer_options(opts, "seed", min = 0L)
  opts <- integer_options(
    opts,
    c("batch_size", "workers", "max_batches", "max_attempts", "timeout_min")
  )
  if (!opts$tool %in% names(TOOL_MODELS)) {
    stop("--tool must be `claude` or `codex`.", call. = FALSE)
  }
  if (is.na(opts$model)) opts$model <- TOOL_MODELS[[opts$tool]]

  # Every other option keeps its name in the run configuration.
  renamed <- c("corpus", "labels", "article_ids", "timeout_min")
  config <- utils::modifyList(config, opts[setdiff(names(opts), renamed)])
  config$corpus_path <- opts$corpus
  config$labels_path <- opts$labels
  config$article_ids_path <- if (nzchar(opts$article_ids)) {
    normalizePath(opts$article_ids, mustWork = TRUE)
  } else {
    ""
  }
  config$timeout_sec <- opts$timeout_min * 60
  config$run_dir <- file.path(config$runs_dir, config$run_id)
  config
}

# Run identity
############################################################

# Return the latest git commit SHA touching the public prompt/schema, or NA if
# either file has uncommitted edits so experimental runs stay distinguishable.
prompt_commit <- function(config) {
  paths <- c(config$rules_path, config$schema_path)
  git <- \(...) processx::run("git", c("-C", here::here(), ...))$stdout |> stringr::str_trim()
  if (!file.exists(here::here(".git"))) return(NA_character_)
  if (nzchar(git("status", "--porcelain", "--", paths))) {
    return(NA_character_)
  }
  commit <- git("log", "-1", "--format=%H", "--", paths)
  if (!nzchar(commit)) return(NA_character_)
  commit
}

# Run-identity settings hashed and compared on resume; any mismatch blocks reuse of --run-id.
build_run_info <- function(config) {
  list(
    run_id = config$run_id,
    prompt_sha256 = file_sha256(config$prompt_path),
    schema_sha256 = file_sha256(config$schema_path),
    tool = config$tool,
    model = config$model,
    effort = config$effort,
    seed = config$seed,
    batch_size = config$batch_size,
    # Saved runs recorded this digest over a vector named `combined`.
    classification_sha256 = digest::digest(
      c(combined = file_sha256(config$labels_path)),
      algo = "sha256"
    ),
    corpus_sha256 = file_sha256(config$corpus_path),
    article_ids_sha256 = if (nzchar(config$article_ids_path)) {
      digest::digest(sort(requested_ids(config)), algo = "sha256")
    } else {
      ""
    }
  )
}

# Stored with the run but not compared when it resumes.
run_record <- function(config) {
  list(
    prompt_commit = prompt_commit(config),
    labels_path = normalizePath(config$labels_path),
    labels_sha256 = file_sha256(config$labels_path),
    corpus_path = normalizePath(config$corpus_path)
  )
}

# Article selection
############################################################

# Read combined coverage labels used for covered-article selection and post-hoc pathway diagnostics.
classification_labels <- function(config) {
  rows <- arrow::read_parquet(config$labels_path) |> tibble::as_tibble()
  stopifnot(!anyDuplicated(rows$file))
  tibble::tibble(
    file = rows$file,
    classification_source = "combined",
    sewage_pollution_coverage = rows$sewage_pollution_coverage,
    classified_storm_overflow = as.integer(rows$storm_overflow_coverage)
  )
}

requested_ids <- function(config) {
  ids <- stringr::str_trim(readLines(config$article_ids_path, warn = FALSE))
  ids <- ids[nzchar(ids)]
  stopifnot(length(ids) > 0, !anyDuplicated(ids))
  ids
}

covered_files <- function(config) {
  classification_labels(config) |>
    dplyr::filter(sewage_pollution_coverage == 1) |>
    dplyr::pull(file)
}

# Select corpus articles with sewage_pollution_coverage == 1, optionally restricted to --article-ids.
load_articles <- function(config) {
  corpus <- read_corpus_articles(config$corpus_path)

  files <- covered_files(config)
  stopifnot(all(files %in% corpus$file))
  articles <- dplyr::filter(corpus, file %in% files)
  if (nzchar(config$article_ids_path)) {
    ids <- requested_ids(config)
    uncovered <- setdiff(ids, articles$article_id)
    if (length(uncovered) > 0) {
      stop("Requested articles without coverage or not in the corpus: ", toString(uncovered),
           call. = FALSE)
    }
    articles <- dplyr::filter(articles, article_id %in% ids)
    logger::log_info("Selection restricted to {nrow(articles)} articles from {config$article_ids_path}")
  }
  if (!nrow(articles)) stop("No covered articles selected.", call. = FALSE)
  logger::log_info("{nrow(articles)} covered articles selected")
  articles
}

# Response validation
############################################################

# Check JSON Schema compliance, exact batch article_id coverage, and per-event rules in extraction_problems().
validate_output <- function(config, out, expected_ids) {
  schema_error <- tryCatch({
    validate_schema(out, config$schema)
    NULL
  }, error = conditionMessage)
  if (!is.null(schema_error)) return(schema_error)
  rows <- out$extractions
  ids <- purrr::map_chr(rows, "article_id")
  problems <- character()

  if (!identical(as.integer(out$n_input), length(expected_ids))) {
    problems <- c(problems, glue::glue("n_input is {out$n_input}, expected {length(expected_ids)}"))
  }
  if (anyDuplicated(ids)) problems <- c(problems, "duplicate article_id")
  if (!setequal(ids, expected_ids)) {
    problems <- c(problems, glue::glue(
      "IDs differ: missing [{toString(setdiff(expected_ids, ids))}], ",
      "unexpected [{toString(setdiff(ids, expected_ids))}]"
    ))
  }
  c(problems, purrr::list_c(purrr::map(rows, extraction_problems)))
}

# Model responses
############################################################

# Both tools are reduced to one envelope: the structured output plus usage.
parse_response <- function(config, job) {
  raw_text <- paste(readLines(job$stdout, warn = FALSE), collapse = "\n")
  if (config$tool == "claude") {
    response <- tryCatch(jsonlite::fromJSON(raw_text, simplifyVector = FALSE), error = \(e) NULL)
    if (is.null(response)) return(list(error = "stdout is not valid JSON", raw = raw_text))
    if (isTRUE(response$is_error) || !identical(response$subtype, "success")) {
      return(list(
        error = glue::glue("CLI error: {response$subtype %||% 'unknown'} {response$result %||% ''}"),
        raw = raw_text
      ))
    }
    return(list(
      structured_output = response$structured_output,
      usage = list(
        input_tokens = response$usage$input_tokens,
        cached_input_tokens = response$usage$cache_read_input_tokens,
        cache_write_input_tokens = response$usage$cache_creation_input_tokens,
        output_tokens = response$usage$output_tokens
      ),
      models = paste(names(response$modelUsage), collapse = ";"),
      duration_ms = response$duration_ms,
      list_cost_usd = response$total_cost_usd,
      raw = raw_text
    ))
  }

  # Codex writes final structured JSON to -o (last_message) and token usage to stdout JSONL.
  last <- if (file.exists(job$last_message)) {
    paste(readLines(job$last_message, warn = FALSE), collapse = "\n")
  } else {
    ""
  }
  out <- tryCatch(jsonlite::fromJSON(last, simplifyVector = FALSE), error = \(e) NULL)
  if (is.null(out)) return(list(error = "last message is not valid JSON", raw = paste(last, raw_text, sep = "\n---\n")))
  events <- purrr::map(stringr::str_split_1(raw_text, "\n"), \(line) {
    tryCatch(jsonlite::fromJSON(line, simplifyVector = FALSE), error = \(e) NULL)
  })
  completed <- purrr::detect(events, \(e) identical(e$type, "turn.completed"))
  usage <- completed$usage %||% list()
  list(
    structured_output = out,
    usage = list(
      input_tokens = usage$input_tokens,
      cached_input_tokens = usage$cached_input_tokens,
      cache_write_input_tokens = usage$cache_write_input_tokens,
      output_tokens = usage$output_tokens
    ),
    models = config$model,
    duration_ms = NULL,
    list_cost_usd = NULL,
    raw = raw_text
  )
}

# Parse and validate one completed CLI call; write a normalised envelope to raw/
# or failure diagnostics to raw/invalid/.
finish_batch <- function(config, job, manifest, attempt) {
  parsed <- tryCatch(parse_response(config, job), error = function(e) list(error = conditionMessage(e)))
  expected <- manifest$article_id[manifest$batch == job$batch]
  problems <- if (!is.null(parsed$error)) parsed$error else validate_output(config, parsed$structured_output, expected)

  if (!identical(job$proc$get_exit_status(), 0L)) problems <- c(problems, "CLI exited unsuccessfully")

  if (length(problems) == 0) {
    envelope <- list(
      batch_attempt = attempt,
      structured_output = parsed$structured_output,
      usage = parsed$usage,
      models = parsed$models,
      duration_ms = parsed$duration_ms %||%
        (as.numeric(difftime(Sys.time(), job$started, units = "secs")) * 1000),
      list_cost_usd = parsed$list_cost_usd
    )
    jsonlite::write_json(
      envelope, batch_path(config, "raw", job$batch, "json"),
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
      exit_status = job$proc$get_exit_status(),
      stderr = paste(readLines(job$stderr, warn = FALSE), collapse = "\n"),
      stdout = parsed$raw
    ),
    invalid_path, auto_unbox = TRUE, pretty = TRUE
  )
  logger::log_warn("Batch {job$batch} invalid (attempt {attempt}): {paste(problems, collapse = '; ')}")
  FALSE
}

# Article, event and place-mention tables
############################################################

# Flatten cached batch responses into article, event, mention, batch-usage, and
# pathway-diagnostic tables once every batch is cached (exiting early on partial runs).
collect_results <- function(config, manifest, articles) {
  raw_files <- batch_path(config, "raw", sort(unique(manifest$batch)), "json")
  if (!all(file.exists(raw_files))) {
    logger::log_info(
      "Partial extraction: {sum(file.exists(raw_files))}/{length(raw_files)} batches cached. ",
      "Rerun without --max-batches to finish and collect."
    )
    return(invisible(NULL))
  }

  responses <- purrr::map(raw_files, read_batch_response)
  batch_ids <- as.integer(stringr::str_extract(basename(raw_files), "\\d+"))

  # Quote checks standardise quotation marks, dashes and whitespace. Keep unmatched records.
  text_lookup <- articles |>
    dplyr::transmute(article_id, text = normalise_text(paste(heading, body, sep = "\n")))

  keys <- function(resp, b) {
    tibble::tibble(
      run_id = config$run_id,
      prompt_commit = substr(config$prompt_commit, 1, 12),
      batch = b,
      batch_attempt = as.integer(resp$batch_attempt)
    )
  }

  # 1. Flatten batch responses into article, event and mention tables.
  # Keep one row per selected article, including those with zero events. Number events
  # within each article and place mentions within each event.
  extractions <- purrr::map2(responses, batch_ids, \(resp, b) {
    purrr::map(resp$structured_output$extractions, \(r) {
      dplyr::bind_cols(keys(resp, b), tibble::tibble(
        article_id = as.character(r$article_id),
        n_events = length(r$events),
        extracted_storm_overflow = as.integer(any(purrr::map_lgl(
          r$events, \(ev) "storm_overflow" %in% unlist(ev$pathway)
        ))),
        reason = r$reason
      ))
    }) |>
      purrr::list_rbind()
  }) |>
    purrr::list_rbind()

  events <- purrr::map2(responses, batch_ids, \(resp, b) {
    purrr::map(resp$structured_output$extractions, \(r) {
      purrr::imap(r$events, \(ev, i) {
        dplyr::bind_cols(keys(resp, b), tibble::tibble(
          article_id = as.character(r$article_id),
          event_index = as.integer(i),
          event_kind = ev$event_kind,
          pathway = paste(unlist(ev$pathway), collapse = ";"),
          operator = ev$operator %||% NA_character_,
          polluter_type = ev$polluter_type,
          period_text = ev$period_text %||% NA_character_,
          non_uk = as.integer(ev$non_uk),
          evidence_quote = ev$evidence_quote,
          n_mentions = length(ev$mentions)
        ))
      }) |>
        purrr::list_rbind()
    }) |>
      purrr::list_rbind()
  }) |>
    purrr::list_rbind()

  mentions <- purrr::map2(responses, batch_ids, \(resp, b) {
    purrr::map(resp$structured_output$extractions, \(r) {
      purrr::imap(r$events, \(ev, i) {
        purrr::imap(ev$mentions, \(m, j) {
          dplyr::bind_cols(keys(resp, b), tibble::tibble(
            article_id = as.character(r$article_id),
            event_index = as.integer(i),
            mention_index = as.integer(j),
            name = m$name,
            type = m$type,
            role = m$role,
            quote = m$quote
          ))
        }) |>
          purrr::list_rbind()
      }) |>
        purrr::list_rbind()
    }) |>
      purrr::list_rbind()
  }) |>
    purrr::list_rbind()

  # Keep the column types when no events or no mentions were extracted.
  key_columns <- tibble::tibble(
    run_id = character(), prompt_commit = character(), batch = integer(),
    batch_attempt = integer(), article_id = character(), event_index = integer()
  )
  if (nrow(events) == 0) events <- dplyr::bind_cols(key_columns, tibble::tibble(
    event_kind = character(), pathway = character(), operator = character(),
    polluter_type = character(), period_text = character(), non_uk = integer(),
    evidence_quote = character(), n_mentions = integer()
  ))
  if (nrow(mentions) == 0) mentions <- dplyr::bind_cols(key_columns, tibble::tibble(
    mention_index = integer(), name = character(), type = character(),
    role = character(), quote = character()
  ))

  # 2. Attach filenames and verbatim quote diagnostics.
  files <- dplyr::distinct(manifest, article_id, file)
  extractions <- dplyr::left_join(extractions, files, by = "article_id") |>
    dplyr::relocate(run_id, prompt_commit, article_id, file)
  events <- dplyr::left_join(events, files, by = "article_id") |>
    dplyr::left_join(text_lookup, by = "article_id") |>
    dplyr::mutate(
      evidence_found = stringr::str_detect(text, stringr::fixed(normalise_text(evidence_quote))),
      period_in_evidence = stringr::str_detect(
        normalise_text(evidence_quote), stringr::fixed(normalise_text(period_text))
      ),
      evidence_has_number = stringr::str_detect(evidence_quote, "[0-9]")
    ) |>
    dplyr::select(-text) |>
    dplyr::relocate(run_id, prompt_commit, article_id, file)
  mentions <- dplyr::left_join(mentions, files, by = "article_id") |>
    dplyr::left_join(text_lookup, by = "article_id") |>
    dplyr::mutate(
      quote_found = stringr::str_detect(text, stringr::fixed(normalise_text(quote))),
      name_in_quote = stringr::str_detect(normalise_text(quote), stringr::fixed(normalise_text(name)))
    ) |>
    dplyr::select(-text) |>
    dplyr::relocate(run_id, prompt_commit, article_id, file)

  # 3. Summarise batch usage and compare storm-overflow pathways.
  batches <- purrr::map2(responses, batch_ids, \(resp, b) {
    tibble::tibble(
      batch = b,
      batch_attempt = as.integer(resp$batch_attempt),
      models = resp$models %||% NA_character_,
      input_tokens = resp$usage$input_tokens %||% NA_integer_,
      cached_input_tokens = resp$usage$cached_input_tokens %||% NA_integer_,
      cache_write_input_tokens = resp$usage$cache_write_input_tokens %||% NA_integer_,
      output_tokens = resp$usage$output_tokens %||% NA_integer_,
      duration_ms = resp$duration_ms %||% NA_real_,
      list_cost_usd = resp$list_cost_usd %||% NA_real_
    )
  }) |>
    purrr::list_rbind()

  # Compare storm-overflow evidence from any event with the article's label.
  pathway_diagnostics <- extractions |>
    dplyr::select(run_id, prompt_commit, article_id, file, extracted_storm_overflow) |>
    dplyr::left_join(classification_labels(config), by = "file") |>
    dplyr::mutate(mismatch = extracted_storm_overflow != classified_storm_overflow)
  arrow::write_parquet(pathway_diagnostics, file.path(config$run_dir, "pathway_diagnostics.parquet"))
  logger::log_info(
    "Storm-overflow classification mismatches: {sum(pathway_diagnostics$mismatch, na.rm = TRUE)} ",
    "of {sum(!is.na(pathway_diagnostics$mismatch))} articles (diagnostic only)"
  )

  # 4. Write output tables.
  arrow::write_parquet(extractions, file.path(config$run_dir, "extractions.parquet"))
  arrow::write_parquet(events, file.path(config$run_dir, "events.parquet"))
  arrow::write_parquet(mentions, file.path(config$run_dir, "mentions.parquet"))
  arrow::write_parquet(batches, file.path(config$run_dir, "batches.parquet"))

  logger::log_info(
    "Collected {nrow(extractions)} of {nrow(manifest)} articles from {nrow(batches)} batches; ",
    "models: {toString(unique(batches$models))}"
  )
  logger::log_info(
    "Events: {nrow(events)} ({sum(extractions$n_events == 0)} articles with none); ",
    "kinds: {paste(names(table(events$event_kind)), table(events$event_kind), sep = '=', collapse = ', ')}"
  )
  logger::log_info(
    "Evidence quotes found verbatim: {sum(events$evidence_found, na.rm = TRUE)}, not found: {sum(!events$evidence_found, na.rm = TRUE)}; ",
    "period inside evidence: {sum(events$period_in_evidence, na.rm = TRUE)} of {sum(!is.na(events$period_in_evidence))}"
  )
  logger::log_info(
    "Mentions: {nrow(mentions)}; quotes found verbatim: {sum(mentions$quote_found)}, ",
    "not found: {sum(!mentions$quote_found)}; names outside quote: {sum(!mentions$name_in_quote)}"
  )
  logger::log_info(
    "Tokens: {sum(batches$input_tokens, batches$cached_input_tokens, batches$cache_write_input_tokens, na.rm = TRUE)} input ",
    "({sum(batches$cached_input_tokens, na.rm = TRUE)} cached), ",
    "{sum(batches$output_tokens, na.rm = TRUE)} output; ",
    "list-price equivalent ${round(sum(batches$list_cost_usd, na.rm = TRUE), 2)}"
  )
  invisible(list(extractions = extractions, events = events, mentions = mentions,
                 pathway_diagnostics = pathway_diagnostics))
}

# Main
############################################################

main <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  check_required_packages(REQUIRED_PACKAGES)
  config <- parse_args(args, config)
  setup_logging(config$log_file, console = TRUE)
  # Unset any shell API key so the Claude CLI uses local subscription auth rather than API billing.
  Sys.unsetenv("ANTHROPIC_API_KEY")

  # The model reads the public rules followed by the private worked examples.
  config$prompt_path <- tempfile(fileext = ".md")
  on.exit(unlink(config$prompt_path), add = TRUE)
  writeLines(
    assemble_extraction_prompt(config$rules_path, config$examples_path),
    config$prompt_path,
    useBytes = TRUE
  )
  config$schema <- jsonlite::read_json(config$schema_path)

  # Ensure the combined classification labels were built from the current corpus.
  labels_info <- file.path(dirname(config$labels_path), "run_info.json")
  if (file.exists(labels_info)) {
    check_run_corpus(
      jsonlite::read_json(labels_info),
      file_sha256(config$corpus_path),
      config$labels_path
    )
  }
  # A resumed run keeps the prompt commit recorded when it was created.
  info <- init_run_dir(
    config$run_dir, build_run_info(config), run_record(config),
    version_field = "tool_version"
  )
  config$prompt_commit <- info$prompt_commit %||% NA_character_
  purrr::walk(
    file.path(config$run_dir, c("input", "raw", file.path("raw", "invalid"))),
    dir.create, recursive = TRUE, showWarnings = FALSE
  )
  articles <- load_articles(config)
  manifest <- build_manifest(config, articles)
  pending <- pending_batches(config, manifest)
  run_batches(config, manifest, pending, finish_batch, last_message = TRUE)
  collect_results(config, manifest, articles)
}

if (sys.nframe() == 0L) main()
