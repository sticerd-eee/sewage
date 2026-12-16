# Run from the project root with rv run --no-sync tests/test_lexis_nexis_extraction.R.
source(here::here("scripts/R/03_data_enrichment/extract_lexis_nexis_events.R"))
opts <- parse_args(c("--run-id=test", "--seed=1", "--labels=labels.parquet"))
stopifnot(identical(opts$labels_path, "labels.parquet"))
no_labels <- tryCatch(parse_args(c("--run-id=test", "--seed=1")), error = identity)
stopifnot(inherits(no_labels, "error"), grepl("--labels", conditionMessage(no_labels)))
stopifnot(inherits(tryCatch(parse_args(c("--run-id=test", "--seed=1", "--labels=labels.parquet", "--prompt-version=v3")), error = identity), "error"))
schema <- jsonlite::read_json(here::here("scripts/prompts/lexis_nexis/extraction_schema.json"))
config <- list(schema = schema)
event <- list(event_kind = "incident", pathway = list("other"), operator = NULL,
              polluter_type = "unknown", period_text = NULL, non_uk = 0L,
              evidence_quote = "A burst sewer flooded a street.", mentions = list())
record <- list(article_id = "0001", reason = "One reported burst sewer.", events = list(event))
validate_record <- function(row) validate_output(config, list(n_input = 1L, extractions = list(row)), row$article_id)
stopifnot(length(validate_record(record)) == 0)
for (bad in list(NULL, list(), "other", list("other", "other"),
                 list("unknown"), list(route = "other"), list("storm_overflow", "unspecified"))) {
  invalid <- record
  invalid$events[[1]]$pathway <- bad
  stopifnot(length(validate_record(invalid)) > 0L)
}
record$events[[1]]$pathway <- list("storm_overflow", "other")
stopifnot(length(validate_record(record)) == 0)
cat("Pathway validation and default tests passed.\n")

# Exercise selection, JSON collection, parquet persistence and diagnostic mismatches.
local({
  scratch <- tempfile("lexis-extraction-")
  dir.create(file.path(scratch, "raw"), recursive = TRUE)
  on.exit(unlink(scratch, recursive = TRUE))
  config <- list(
    run_id = "test", prompt_commit = "0123456789abcdef", run_dir = scratch, article_ids_path = "",
    labels_path = file.path(scratch, "classified.parquet"), runs_dir = scratch
  )
  labels <- tibble::tibble(file = c("0001.docx", "0002.docx", "0003.docx"),
                          sewage_pollution_coverage = c(1L, 1L, 0L),
                          storm_overflow_coverage = c(1L, 0L, 0L))
  arrow::write_parquet(labels, config$labels_path)
  stopifnot(identical(covered_files(config), labels$file[1:2]))
  articles <- tibble::tibble(article_id = c("0001", "0002"), heading = "",
                            body = "A burst sewer flooded a street.")
  manifest <- tibble::tibble(article_id = articles$article_id,
                            file = labels$file[1:2], batch = 1L)
  ev <- event
  ev$pathway <- list("other")
  rows <- list(
    list(article_id = "0001", reason = "One burst sewer.", events = list(ev)),
    list(article_id = "0002", reason = "One mixed aggregate.", events = list(
      within(ev, {event_kind <- "aggregate"; pathway <- list("storm_overflow", "other")})))
  )
  save_rows <- function(rows) {
    jsonlite::write_json(list(batch_attempt = 1L, models = "fixture",
                             structured_output = list(n_input = length(rows), extractions = rows)),
                        file.path(scratch, "raw", "batch_001.json"), auto_unbox = TRUE, null = "null")
  }
  save_rows(rows)
  result <- collect_results(config, manifest, articles)
  stopifnot(identical(result$events$pathway, c("other", "storm_overflow;other")),
            nrow(result$mentions) == 0,
            identical(result$pathway_diagnostics$mismatch, c(TRUE, TRUE)),
            identical(result$extractions$extracted_storm_overflow, c(0L, 1L)))
  persisted <- arrow::read_parquet(file.path(scratch, "events.parquet"))
  stopifnot(identical(persisted$pathway, result$events$pathway),
            identical(persisted$article_id, c("0001", "0002")))

  # Existing run metadata must reject both a same-version schema edit and new labels.
  config$prompt_path <- here::here("scripts", "prompts", "lexis_nexis", "extraction.md")
  config$schema_path <- file.path(scratch, "schema.json")
  file.copy(here::here("scripts", "prompts", "lexis_nexis", "extraction_schema.json"), config$schema_path)
  config$corpus_path <- config$labels_path
  original_info <- build_run_info(config)
  # A run recorded before article_ids_sha256 was always written resumes when no selection is given.
  earlier <- original_info[names(original_info) != "article_ids_sha256"]
  jsonlite::write_json(earlier, file.path(scratch, "run_info.json"), auto_unbox = TRUE, null = "null")
  init_run_dir(scratch, original_info)
  cat("\n", file = config$schema_path, append = TRUE)
  err <- tryCatch(init_run_dir(scratch, build_run_info(config)), error = identity)
  stopifnot(inherits(err, "error"), grepl("schema_sha256", conditionMessage(err)))
  changed <- labels
  changed$storm_overflow_coverage[1] <- 0L
  arrow::write_parquet(changed, config$labels_path)
  stopifnot(original_info$classification_sha256 != build_run_info(config)$classification_sha256)
  arrow::write_parquet(labels, config$labels_path)

  # An article-ID selection is identified by its sorted IDs. A run without one records an empty value.
  stopifnot(original_info$article_ids_sha256 == "")
  config$article_ids_path <- file.path(scratch, "ids.txt")
  writeLines(c("0002", "", "0001 "), config$article_ids_path)
  stopifnot(identical(requested_ids(config), c("0002", "0001")))
  selected_info <- build_run_info(config)
  writeLines(c("0001", "0002"), config$article_ids_path)
  stopifnot(identical(selected_info$article_ids_sha256, build_run_info(config)$article_ids_sha256))
  writeLines("0001", config$article_ids_path)
  stopifnot(selected_info$article_ids_sha256 != build_run_info(config)$article_ids_sha256)
  err <- tryCatch(init_run_dir(scratch, selected_info), error = identity)
  stopifnot(inherits(err, "error"), grepl("article_ids_sha256", conditionMessage(err)))
  config$article_ids_path <- ""

  # Codex receives the prompt as its instructions and runs from the isolated home.
  config$effort <- "low"
  config$model <- "gpt-6-astra"
  args <- codex_args(config, "/isolated/home", "last.json")
  stopifnot(args[which(args == "-C") + 1] == "/isolated/home",
            any(grepl("^model_instructions_file=", args)),
            "project_doc_max_bytes=0" %in% args, "--ignore-rules" %in% args,
            !file.path(scratch, "input") %in% args, args[length(args)] == "-")

  # A full batch with no events must still retain both articles and typed empty tables.
  rows <- lapply(rows, function(r) {r$events <- list(); r})
  save_rows(rows)
  empty <- collect_results(config, manifest, articles)
  stopifnot(nrow(empty$extractions) == 2, nrow(empty$events) == 0,
            nrow(empty$mentions) == 0, all(empty$extractions$n_events == 0),
            identical(empty$pathway_diagnostics$mismatch, c(TRUE, FALSE)))
})
cat("Selection, collection and empty-output tests passed.\n")

for (bad in c('{"extractions":[]}', '{"n_input":1.9,"extractions":[]}',
              '{"n_input":1,"extractions":[1]}', '{"n_input":1,"extractions":[{"article_id":"0001","reason":"None","events":{}}]}')) {
  stopifnot(length(validate_output(config, jsonlite::parse_json(bad), "0001")) > 0L)
}

# Verify the historical worked examples when their private input is installed.
examples_path <- Sys.getenv("LEXIS_NEXIS_EXTRACTION_EXAMPLES",
                            here::here("data/processed/lexis_nexis/extraction_examples.md"))
if (file.exists(examples_path) || nzchar(Sys.getenv("LEXIS_NEXIS_EXTRACTION_EXAMPLES"))) {
  lines <- readLines(examples_path, warn = FALSE)
  examples <- split(lines, cumsum(startsWith(lines, "### Example ")))
  examples[["0"]] <- NULL
  rows <- lapply(examples, function(lines) {
    text <- paste(lines, collapse = "\n")
    article <- stringr::str_match(text, "(?s)<article>\n(.*?)\n</article>")[, 2]
    json <- stringr::str_match(text, "(?s)```json\n(.*?)\n```")[, 2]
    row <- jsonlite::parse_json(json)
    stopifnot(length(validate_record(row)) == 0L)
    for (event in row$events) {
      stopifnot(grepl(event$evidence_quote, article, fixed = TRUE),
                is.null(event$period_text) || grepl(event$period_text, article, fixed = TRUE))
      for (mention in event$mentions) {
        stopifnot(grepl(mention$name, mention$quote, fixed = TRUE),
                  grepl(mention$quote, article, fixed = TRUE))
      }
    }
    row
  })
  stopifnot(identical(unname(vapply(rows, `[[`, character(1), "article_id")),
                      c("1053", "0736", "0590", "0598", "0276")),
            sum(lengths(lapply(rows, `[[`, "events"))) == 10L,
            sum(vapply(rows, function(row) sum(lengths(lapply(row$events, `[[`, "mentions"))), integer(1))) == 36L)
  cat("Five private examples passed production validation and exact quotation checks.\n")
} else {
  cat("Private worked examples unavailable. Synthetic extraction checks passed.\n")
}
