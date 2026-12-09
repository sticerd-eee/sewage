############################################################
# LexisNexis Pipeline Run, Option and CLI Utilities
# Project: Sewage
############################################################

# Shared across the LexisNexis pipeline (classification, combination,
# extraction, adjudication, location matching/resolution/export, district
# matching, panel building, descriptive figures, and worker subprocesses):
# strict CLI option parsing, run directories and digests, JSON I/O, batch
# manifest assembly, and sandboxed Claude/Codex CLI calls.

# Run options
############################################################

TOOL_MODELS <- c(claude = "claude-opus-5-5", codex = "gpt-6-astra")

# Parse strict --option=value CLI flags into defaults, mapping hyphens to underscores
# and rejecting unknown keys.
lexis_options <- function(args, defaults) {
  for (arg in args) {
    parts <- regmatches(arg, regexec("^--([a-z-]+)=(.+)$", arg))[[1]]
    if (length(parts) != 3L) stop("Expected --option=value: ", arg, call. = FALSE)
    key <- chartr("-", "_", parts[2])
    if (!key %in% names(defaults)) stop("Unknown option: --", parts[2], call. = FALSE)
    defaults[[key]] <- parts[3]
  }
  defaults
}

# Check and convert whole-number options. An option that was not given stays missing.
integer_options <- function(opts, keys, min = 1L) {
  for (key in keys) {
    value <- opts[[key]]
    number <- suppressWarnings(as.integer(value))
    given <- !is.na(value) && nzchar(value)
    if (given && (!grepl("^[0-9]+$", value) || is.na(number) || number < min)) {
      stop("Invalid --", chartr("_", "-", key), call. = FALSE)
    }
    opts[[key]] <- number
  }
  opts
}

# Return TRUE when every run ID is a non-empty alphanumeric/underscore/hyphen token.
safe_run_ids <- function(ids) {
  !anyNA(ids) && all(grepl("^[A-Za-z0-9][A-Za-z0-9_-]*$", ids))
}

# Parse a comma-separated list of exactly three case-insensitively distinct safe run IDs in priority order.
three_source_runs <- function(value) {
  runs <- trimws(strsplit(value, ",", fixed = TRUE)[[1]])
  if (length(runs) != 3L || endsWith(value, ",") ||
      anyDuplicated(tolower(runs)) || !safe_run_ids(runs)) {
    stop("Exactly three distinct safe source runs required, in priority order", call. = FALSE)
  }
  runs
}

# Files and run directories
############################################################

# A missing input stops the run before anything is recorded under its ID.
file_sha256 <- function(path) {
  missing <- path[!file.exists(path)]
  if (length(missing)) stop("File not found: ", toString(missing), call. = FALSE)
  unname(tools::sha256sum(path))
}

# Serialise an R object to compact deterministic JSON for structural comparison and SHA-256 digests.
json_key <- function(x) {
  as.character(jsonlite::toJSON(x, auto_unbox = TRUE, null = "null", digits = NA))
}

# Write JSON with unboxed scalars, explicit nulls, and full numeric precision.
write_json_file <- function(x, path, pretty = TRUE) {
  jsonlite::write_json(x, path, pretty = pretty, auto_unbox = TRUE, null = "null", digits = NA)
}

# Resume only sees the completed record, even if a writer stops midway.
write_json_atomic <- function(x, path, pretty = TRUE) {
  tmp <- tempfile(tmpdir = dirname(path))
  on.exit(unlink(tmp))
  write_json_file(x, tmp, pretty)
  if (!file.rename(tmp, path)) stop("Could not save ", path, call. = FALSE)
}

# A response cut short by a hard kill is reported by name, so it can be deleted
# and its batch rerun.
read_batch_response <- function(path) {
  tryCatch(
    jsonlite::read_json(path, simplifyVector = FALSE),
    error = \(e) stop("Unreadable response ", path, ": ", conditionMessage(e),
                      ". Delete it and resume.", call. = FALSE)
  )
}

# A corpus digest, when recorded, must match the current corpus byte for byte.
check_run_corpus <- function(info, corpus_sha, run) {
  recorded <- info[["corpus_sha256"]]
  if (!is.null(recorded) && !identical(recorded, corpus_sha)) {
    stop("Run used a different corpus: ", run, call. = FALSE)
  }
}

# Create a run directory, or check that an existing one was made with the same settings.
# `info` is compared on resume and `record` is only stored. A field that an earlier
# run did not record matches only an empty value.
init_run_dir <- function(run_dir, info, record = list(), version_field = NULL) {
  info_path <- file.path(run_dir, "run_info.json")
  run <- basename(run_dir)
  if (file.exists(info_path)) {
    stored <- jsonlite::read_json(info_path)
    differs <- !vapply(names(info), \(field) {
      identical(json_key(stored[[field]] %||% ""), json_key(info[[field]] %||% ""))
    }, logical(1))
    if (any(differs)) {
      stop("Run ", run, " already exists with different settings: ",
           toString(names(info)[differs]), ". Use a new --run-id.", call. = FALSE)
    }
    logger::log_info("Resuming run {run}")
    return(invisible(stored))
  }

  if (length(list.files(run_dir, all.files = TRUE, no.. = TRUE))) {
    stop("Directory ", run_dir, " holds files but no run_info.json. Use a new --run-id.",
         call. = FALSE)
  }
  if (!is.null(version_field)) record[[version_field]] <- cli_version(info$tool)
  stored <- c(info, record, list(created_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%S%z")))
  dir.create(run_dir, recursive = TRUE, showWarnings = FALSE)
  write_json_atomic(stored, info_path)
  logger::log_info("Created run {run} in {run_dir}")
  invisible(stored)
}

# Articles and batch inputs
############################################################

# Article text as the model receives it. Missing fields become empty strings.
read_corpus_articles <- function(path) {
  corpus <- arrow::read_parquet(path) |>
    as.data.frame() |>
    tibble::as_tibble() |>
    dplyr::transmute(
      file,
      article_id = stringr::str_remove(file, "\\.docx$"),
      source = dplyr::coalesce(source, ""),
      date = dplyr::coalesce(format(as.Date(date), "%Y-%m-%d"), ""),
      heading = dplyr::coalesce(heading, ""),
      body = dplyr::coalesce(body, "")
    )
  stopifnot(!anyDuplicated(corpus$article_id))
  corpus
}

# Render one article record in the <article> prompt block format expected by classifier/extractor prompts.
format_article <- function(article_id, source, date, heading, body) {
  glue::glue(
    "<article>\n",
    "article_id: {article_id}\n",
    "source: {source}\n",
    "date: {date}\n",
    "headline: {heading}\n",
    "body:\n{body}\n",
    "</article>"
  )
}

batch_path <- function(config, dir, batch, ext) {
  file.path(config$run_dir, dir, sprintf("batch_%03d.%s", batch, ext))
}

# Assign the articles to batches in a seeded random order and write each batch input.
# A resumed run reuses its saved manifest and inputs, which its cached responses answered.
build_manifest <- function(config, articles) {
  manifest_path <- file.path(config$run_dir, "manifest.parquet")
  if (file.exists(manifest_path)) return(tibble::as_tibble(arrow::read_parquet(manifest_path)))

  set.seed(config$seed)
  manifest <- tibble::tibble(article_id = sample(articles$article_id)) |>
    dplyr::mutate(
      batch = (dplyr::row_number() - 1L) %/% config$batch_size + 1L,
      position = (dplyr::row_number() - 1L) %% config$batch_size + 1L
    ) |>
    dplyr::left_join(dplyr::select(articles, article_id, file), by = "article_id")

  manifest |>
    dplyr::left_join(articles, by = c("article_id", "file")) |>
    dplyr::group_by(batch) |>
    dplyr::group_walk(\(rows, key) {
      text <- c(
        sprintf(config$batch_instruction, nrow(rows)),
        purrr::pmap_chr(
          dplyr::select(rows, article_id, source, date, heading, body),
          format_article
        )
      )
      writeLines(text, batch_path(config, "input", key$batch, "txt"), sep = "\n\n", useBytes = TRUE)
    })

  arrow::write_parquet(manifest, manifest_path)
  logger::log_info("Wrote manifest: {nrow(manifest)} articles in {max(manifest$batch)} batches")
  manifest
}

# Standardise quotation marks, dashes and whitespace before comparing a quote with its article.
normalise_text <- function(x) {
  x |>
    stringr::str_replace_all("[‘’‚′]", "'") |>
    stringr::str_replace_all("[“”„″]", "\"") |>
    stringr::str_replace_all("[–—−]", "-") |>
    stringr::str_replace_all("[\\s\u00a0]+", " ") |>
    stringr::str_trim()
}

# CLI calls
############################################################

# Disable agentic/interactive host tools so Codex runs as a deterministic read-only
# structured-output call; codex_args() re-enables code_mode_host only when web_search = TRUE.
CODEX_DISABLED_FEATURES <- c(
  "shell_tool", "unified_exec", "multi_agent", "multi_agent_v2", "view_image",
  "apps", "plugins", "skill_search", "image_generation", "computer_use",
  "browser_use", "hooks", "memories", "tool_suggest", "goals", "sleep_tool",
  "code_mode_host", "request_permissions_tool"
)

cli_version <- function(tool) {
  processx::run(tool, "--version")$stdout |> stringr::str_trim()
}

# Build stateless, tool-free Claude CLI flags with strict JSON Schema output.
claude_args <- function(config) {
  c(
    "-p",
    "--model", config$model,
    "--effort", config$effort,
    "--system-prompt", paste(readLines(config$prompt_path, warn = FALSE), collapse = "\n"),
    "--json-schema", paste(readLines(config$schema_path, warn = FALSE), collapse = "\n"),
    "--tools", "",
    "--strict-mcp-config",
    "--safe-mode",
    "--no-session-persistence",
    "--output-format", "json"
  )
}

# Codex uses a temporary home and a separate CODEX_HOME containing its login link.
setup_codex_isolation <- function() {
  root <- file.path(tempdir(), "codex_isolated")
  home <- file.path(root, "home")
  codex_home <- file.path(root, "codex_home")
  purrr::walk(c(home, codex_home), dir.create, recursive = TRUE, showWarnings = FALSE)

  auth <- file.path(Sys.getenv("CODEX_HOME", path.expand("~/.codex")), "auth.json")
  if (!file.exists(auth)) stop("Codex login not found at ", auth, call. = FALSE)
  link <- file.path(codex_home, "auth.json")
  if (!file.exists(link)) file.symlink(auth, link)

  list(home = home, codex_home = codex_home)
}

# With a last-message file, Codex writes its final answer there as well as to the event stream.
# Web search and page opening run through the code-mode host, so `web_search` enables both.
codex_args <- function(config, workdir, last_message_file = NULL, web_search = FALSE) {
  overrides <- c(
    glue::glue('model_reasoning_effort="{config$effort}"'),
    glue::glue('model_instructions_file="{config$prompt_path}"'),
    "project_doc_max_bytes=0",
    "include_permissions_instructions=false",
    "include_environment_context=false",
    "include_apps_instructions=false",
    "include_collaboration_mode_instructions=false",
    "skills.bundled.enabled=false",
    if (!web_search) 'web_search="disabled"'
  )
  disabled <- setdiff(CODEX_DISABLED_FEATURES, if (web_search) "code_mode_host")
  c(
    if (web_search) "--search",
    "exec",
    "--ephemeral",
    "--skip-git-repo-check",
    "--ignore-user-config",
    "--ignore-rules",
    "-s", "read-only",
    "-C", workdir,
    "-m", config$model,
    as.vector(rbind("-c", overrides)),
    as.vector(rbind("--disable", disabled)),
    "--output-schema", config$schema_path,
    "--json",
    if (!is.null(last_message_file)) c("-o", last_message_file),
    "-"
  )
}

# The Claude arguments and the Codex isolation are built once for a session.
tool_command <- function(config) {
  if (config$tool == "claude") {
    return(list(args = claude_args(config), env = "current"))
  }
  iso <- setup_codex_isolation()
  list(home = iso$home, env = c("current", HOME = iso$home, CODEX_HOME = iso$codex_home))
}

# Launch one background model CLI process with isolated temp stdout/stderr files.
start_batch <- function(config, batch, command, last_message = FALSE) {
  job <- list(
    batch = batch,
    stdout = tempfile(fileext = ".json"),
    stderr = tempfile(fileext = ".txt"),
    started = Sys.time()
  )
  args <- command$args
  if (config$tool == "codex") {
    if (last_message) job$last_message <- tempfile(fileext = ".json")
    args <- codex_args(config, command$home, job$last_message)
  }
  job$proc <- processx::process$new(
    config$tool, args,
    stdin = batch_path(config, "input", batch, "txt"),
    stdout = job$stdout,
    stderr = job$stderr,
    env = command$env,
    cleanup = TRUE
  )
  job
}

# Batch scheduling
############################################################

# Return uncached batch IDs; --max-batches caps by batch number (<= max_batches), not remaining count.
pending_batches <- function(config, manifest) {
  done <- file.exists(batch_path(config, "raw", seq_len(max(manifest$batch)), "json"))
  pending <- which(!done)
  if (!is.na(config$max_batches)) {
    pending <- pending[pending <= config$max_batches]
  }
  logger::log_info("{sum(done)} batches already valid, {length(pending)} to run")
  pending
}

# Run the pending batches with up to config$workers calls at a time. `finish_batch`
# checks one finished call and saves either its response or a numbered invalid record.
run_batches <- function(config, manifest, pending, finish_batch, last_message = FALSE) {
  if (length(pending) == 0) return(invisible(NULL))

  command <- tool_command(config)
  # Attempt numbers continue across resumes, so earlier invalid records are not overwritten.
  history <- list.files(file.path(config$run_dir, "raw", "invalid"))
  previous <- vapply(seq_len(max(manifest$batch)), function(batch) {
    pattern <- sprintf("^batch_%03d_attempt_([0-9]+)[.]json$", batch)
    max(c(0L, as.integer(sub(pattern, "\\1", grep(pattern, history, value = TRUE)))))
  }, integer(1))
  attempts <- previous
  queue <- pending
  active <- list()

  while (length(queue) > 0 || length(active) > 0) {
    while (length(active) < config$workers && length(queue) > 0) {
      batch <- queue[1]
      queue <- queue[-1]
      attempts[batch] <- attempts[batch] + 1L
      active[[length(active) + 1]] <- start_batch(config, batch, command, last_message)
    }

    Sys.sleep(2)

    still_active <- list()
    for (job in active) {
      elapsed <- as.numeric(difftime(Sys.time(), job$started, units = "secs"))
      if (job$proc$is_alive() && elapsed < config$timeout_sec) {
        still_active[[length(still_active) + 1]] <- job
        next
      }
      if (job$proc$is_alive()) {
        job$proc$kill()
        logger::log_warn("Batch {job$batch} timed out after {round(elapsed)} s")
      }
      ok <- finish_batch(config, job, manifest, attempts[job$batch])
      tried <- attempts[job$batch] - previous[job$batch]
      if (!ok && tried < config$max_attempts) {
        queue <- c(queue, job$batch)
      } else if (!ok) {
        logger::log_error("Batch {job$batch} failed after {tried} attempts")
      }
    }
    active <- still_active
  }
  failed <- pending[!file.exists(batch_path(config, "raw", pending, "json"))]
  if (length(failed)) {
    stop("Unresolved batches after retries: ", toString(failed), ". Resume this run.",
         call. = FALSE)
  }
}
