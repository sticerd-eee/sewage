# Run offline from the project root with rv run --no-sync tests/test_lexis_nexis_adjudication_batches.R.
source(here::here("scripts/R/03_data_enrichment/adjudicate_lexis_nexis_extractions.R"))
fixture_runs <- c("extraction_a", "extraction_b", "extraction_c")
sources_arg <- paste0("--source-runs=", paste(fixture_runs, collapse = ","))
expect_error <- function(expr, pattern) {
  result <- tryCatch(force(expr), error = identity)
  stopifnot(inherits(result, "error"), grepl(pattern, conditionMessage(result)))
}
for (option in c("batch-size", "workers", "max-input-tokens")) {
  expect_error(parse_args(c("--mode=fresh", sources_arg, "--labels=labels.parquet", "--run-id=test", "--seed=1", paste0("--", option, "=0"))), "Invalid")
}
packed <- pack_adjudication_batches(as.list(c(40, 40, 95, 20)), 5L, 100, 10)
stopifnot(identical(packed$batches, list(1:2, 4L)), identical(packed$oversized, 3L))
stopifnot(!length(pack_adjudication_batches(list(), 5L, 100, 10)$batches))
value <- list(adjudications = list(list(article_id = "b"), list(article_id = "a")))
stopifnot(split_adjudication_batch(value, c("a", "b"))$a$article_id == "a")
value$adjudications[[3]] <- list(article_id = "a")
stopifnot(inherits(split_adjudication_batch(value, c("a", "b"))$a, "error"),
          !inherits(split_adjudication_batch(value, c("a", "b"))$b, "error"))
value$adjudications[[3]] <- list(article_id = "unrequested")
stopifnot(all(vapply(split_adjudication_batch(value, c("a", "b")), inherits, logical(1), "error")))

local({
  scratch <- tempfile("batch-integration-")
  dir.create(scratch)
  on.exit(unlink(scratch, recursive = TRUE))
  # The fake subprocess returns fixture decisions through the real scheduler.
  runner <- new.env(parent = globalenv())
  sys.source(here::here("scripts/R/03_data_enrichment/adjudicate_lexis_nexis_extractions.R"), runner)
  cfg <- runner$CONFIG
  cfg$runs_dir <- file.path(scratch, "runs")
  old_dir <- setwd(scratch)
  on.exit(setwd(old_dir), add = TRUE, after = FALSE)
  cfg$output_root <- "runs"
  cfg$examples_path <- file.path(scratch, "examples.md")
  writeLines("Synthetic worked examples.", cfg$examples_path)
  cfg$corpus_path <- file.path(scratch, "corpus.parquet")
  cfg$log_file <- file.path(scratch, "test.log")
  ids <- sprintf("%03d", 1:23)
  text <- "A sewer burst at Main Street."
  corpus <- tibble::tibble(file = paste0(ids, ".docx"), heading = "", body = text)
  arrow::write_parquet(corpus, cfg$corpus_path)
  cfg$labels_path <- file.path(scratch, "labels.parquet")
  arrow::write_parquet(tibble::tibble(article_id = ids, sewage_pollution_coverage = 1L), cfg$labels_path)
  event <- list(event_kind = "incident", pathway = list("other"), operator = NULL,
    polluter_type = "unknown", period_text = NULL, non_uk = 0L,
    evidence_quote = text, mentions = list())
  for (k in 1:3) {
    path <- file.path(cfg$runs_dir, fixture_runs[k])
    dir.create(path, recursive = TRUE)
    if (k == 3L) event$event_kind <- "background"
    records <- lapply(ids, function(id) list(article_id = id, reason = "Sewer burst.", events = list(event),
      review_flags = list(), base_candidate = "A", event_provenance = list(), mention_provenance = list(), override_reasons = list()))
    save_adjudication(records, tibble::tibble(article_id = ids, status = "accepted"), path)
    arts <- arrow::read_parquet(file.path(path, "extractions.parquet")); arts$n_events <- arts$event_count
    evs <- arrow::read_parquet(file.path(path, "events.parquet")); evs$n_mentions <- 0L
    arrow::write_parquet(arts, file.path(path, "extractions.parquet"))
    arrow::write_parquet(evs, file.path(path, "events.parquet"))
  }
  submitted <- list()
  processes <- list()
  peak <- 0L
  first_run <- TRUE
  fake_start <- function(config, input_path, raw_path) {
    # Codex reads these paths from its isolated working directory.
    stopifnot(all(startsWith(c(config$schema_path, config$prompt_path, input_path, raw_path), "/")))
    stopifnot(config$model == "fixture-adjudicator", identical(jsonlite::read_json(config$schema_path),
      adjudication_batch_schema(jsonlite::read_json(CONFIG$schema_path))),
      any(grepl("Never transfer evidence", readLines(config$prompt_path))))
    request <- jsonlite::read_json(input_path)
    request_ids <- vapply(request$articles, function(a) a$article$article_id, character(1))
    submitted[[length(submitted) + 1L]] <<- request_ids
    responses <- lapply(request$articles, function(a) {
      # Select the majority event kind regardless of randomized labels.
      candidate <- Filter(function(c) c$extraction$events[[1]]$event_kind == "incident", a$candidates)[[1]]
      result <- auto_adjudication(candidate)
      if (first_run && result$article_id == "002") result$events[[1]]$evidence_quote <- "Invented quote"
      if (result$article_id == "005") result$review_flags <- list(list(kind = "missed_place",
        reason = "Located place omitted", proposed_extraction = "Main Street", evidence_quote = text))
      result
    })
    if (first_run) {
      responses <- Filter(function(r) r$article_id != "003", responses)
      duplicate <- Filter(function(r) r$article_id == "004", responses)
      responses <- c(responses, duplicate)
    }
    response_path <- paste0(raw_path, ".last_response")
    write_json_file(list(adjudications = rev(responses)), response_path)
    # Different completion times exercise out-of-order delivery and slot refill.
    duration <- if (length(submitted) == 1L) "0.4" else "0.15"
    proc <- processx::process$new("sleep", duration, cleanup = TRUE)
    processes[[length(processes) + 1L]] <<- proc
    peak <<- max(peak, sum(vapply(processes, function(p) p$is_alive(), logical(1))))
    list(proc = proc, response = response_path)
  }
  args <- c("--mode=fresh", sources_arg, paste0("--labels=", cfg$labels_path),
    "--run-id=batched", "--model=fixture-adjudicator", "--seed=1", "--max-articles=21")
  first <- runner$main(args, cfg, start_request = fake_start)
  stopifnot(identical(lengths(submitted), c(5L, 5L, 5L, 5L, 1L)), peak == 4L,
    sum(first$status$status == "accepted") == 17L,
    sum(first$status$status == "error") == 3L,
    first$status$status[5] == "pending_human_review",
    all(tail(first$status$status, 2) == "awaiting_adjudication"))
  out_dir <- file.path(cfg$runs_dir, "batched")
  stopifnot(length(list.files(file.path(out_dir, "raw"), pattern = "json$")) == 18L,
    length(list.files(file.path(out_dir, "batches"), pattern = "last_response$")) == 5L)
  first_run <- FALSE
  submitted <- list()
  second <- runner$main(args, cfg, start_request = fake_start)
  stopifnot(identical(unname(unlist(submitted)), ids[c(2:4, 22:23)]),
    sum(second$status$status == "accepted") == 22L,
    second$status$status[5] == "pending_human_review",
    identical(arrow::read_parquet(file.path(out_dir, "extractions.parquet"))$article_id, ids[-5]))
  submitted <- list()
  no_call <- function(...) stop("Should not call on a complete cache")
  runner$main(args, cfg, start_request = no_call)
  # Worker count, time-outs and the token ceiling may change between resumes. The batch size may not.
  runner$main(c(args, "--workers=2", "--max-input-tokens=70000", "--timeout-min=30"), cfg, start_request = no_call)
  expect_error(runner$main(c(args, "--batch-size=2"), cfg, fake_start), "different settings: batch_size")
})

# Process/startup/parse/timeout failures do not stop other requests.
local({
  scratch <- tempfile("batch-failures-"); dir.create(scratch)
  dir.create(file.path(scratch, "batches"))
  on.exit(unlink(scratch, recursive = TRUE))
  jobs <- lapply(1:5, function(i) list(payload = list(id = i)))
  processes <- list()
  received <- list()
  fake_start <- function(config, input_path, raw_path) {
    id <- jsonlite::read_json(input_path)$articles[[1]]$id
    if (id == 1) stop("startup failure")
    response <- paste0(raw_path, ".last_response")
    if (id == 2) {
      proc <- processx::process$new("sh", c("-c", "exit 2"), cleanup = TRUE)
    } else {
      writeLines(if (id == 3) "bad json" else '{"adjudications":[]}', response)
      proc <- processx::process$new("sleep", if (id == 4) "5" else "0.01", cleanup = TRUE)
    }
    processes[[length(processes) + 1L]] <<- proc
    list(proc = proc, response = response)
  }
  run_adjudication_batches(as.list(1:5), jobs, list(), scratch, 4L, 0.01,
    function(indexes, value) received[[as.character(indexes)]] <<- value, fake_start)
  stopifnot(all(vapply(received[as.character(1:4)], inherits, logical(1), "error")),
    grepl("timed out", conditionMessage(received[["4"]])),
    !inherits(received[["5"]], "error"),
    !any(vapply(processes, function(p) p$is_alive(), logical(1))))
})
cat("Batch packing, concurrent requests, partial validation, resume and failure isolation passed.\n")
