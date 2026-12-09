# Run offline from the project root with rv run --no-sync tests/test_lexis_nexis_adjudication.R.
source(here::here("scripts/R/03_data_enrichment/adjudicate_lexis_nexis_extractions.R"))
fixture_runs <- c("extraction_a", "extraction_b", "extraction_c")
sources_arg <- paste0("--source-runs=", paste(fixture_runs, collapse = ","))
labels_arg <- "--labels=labels.parquet"
# Batching defaults and stable article boundaries, independent of model calls.
defaults <- parse_args(c("--mode=fresh", sources_arg, labels_arg, "--run-id=batch-test", "--seed=1"))
stopifnot(identical(defaults$batch_size, 5L), identical(defaults$workers, 4L))
packed <- pack_adjudication_batches(as.list(rep(10, 12)), 5L, 100, 10)
stopifnot(identical(lengths(packed$batches), c(5L, 5L, 2L)), !length(packed$oversized))
expect_error <- function(expr, pattern = ".") {
  e <- tryCatch(force(expr), error = identity)
  stopifnot(inherits(e, "error"), grepl(pattern, conditionMessage(e)))
}
schema <- jsonlite::read_json(CONFIG$schema_path)
text <- "The River Lea received sewage. A sewer burst. London was affected."
m <- list(name = "The River Lea", type = "water_body", role = "affected_place", quote = "The River Lea received sewage.")
e <- list(event_kind = "incident", pathway = list("other"), operator = NULL,
  polluter_type = "unknown", period_text = NULL, non_uk = 0L,
  evidence_quote = "A sewer burst.", mentions = list(m))
r <- list(article_id = "001", reason = "A burst sewer.", events = list(e))
empty <- r; empty$events <- list()
records <- rep(list(r), 3)
votes <- article_votes(records)
stopifnot(votes$event_count$majority == "1", votes$event_count$unanimous,
          article_outcomes(r)$finest_place_type == "water_body")
two <- r; two$events <- list(e, e)
three_way <- article_votes(list(empty, r, two))
stopifnot(three_way$event_count$three_way_split, is.null(three_way$event_count$majority),
          three_way$any_event$majority == "1")
variant <- r; variant$reason <- "Different explanation"; variant$events[[1]]$evidence_quote <- "A sewer burst"
variant$events[[1]]$mentions[[1]]$name <- "river lea"
stopifnot(identical(extraction_key(r), extraction_key(variant)))
# Duplicate multiplicity matters; ordering does not.
stopifnot(!identical(extraction_key(r), extraction_key(two)))
e2 <- e; e2$event_kind <- "recurring"; e2$mentions <- list()
x <- r; x$events <- list(e, e2); y <- x; y$events <- rev(y$events)
stopifnot(identical(extraction_key(x), extraction_key(y)))
y <- x; y$events[[2]]$mentions <- y$events[[1]]$mentions; y$events[[1]]$mentions <- list()
stopifnot(!identical(extraction_key(x), extraction_key(y)))
for (field in c("event_kind", "operator", "polluter_type", "period_text", "non_uk", "pathway")) {
  changed <- r
  changed$events[[1]][[field]] <- switch(field, event_kind = "aggregate", operator = "Operator", polluter_type = "other", period_text = "2020", non_uk = 1L, pathway = list("storm_overflow"))
  stopifnot(route_article(list(r, r, changed), text)$route == "adjudicate")
}
invalid <- r; invalid$events[[1]]$evidence_quote <- "Fabricated quotation"
stopifnot(route_article(list(invalid, r, r), text)$chosen == 2L,
          route_article(rep(list(invalid), 3), text)$route == "adjudicate",
          route_article(records, text)$chosen == 1L)
bad_name <- r; bad_name$events[[1]]$mentions[[1]]$name <- "Elsewhere"
stopifnot(!quotes_valid(bad_name, text))
b <- blind_candidates(records, fixture_runs, 123)
stopifnot(identical(b, blind_candidates(records, fixture_runs, 123)),
          !any(vapply(fixture_runs, function(run) grepl(run, json_key(b$candidates), fixed = TRUE), logical(1))))
out <- auto_adjudication(b$candidates[[1]])
validate_adjudication(out, b$candidates, text, votes, schema)
# An exact quote does not make an uncited place an existing candidate.
unseen_place <- out
unseen_place$events[[1]]$mentions[[1]]$name <- "River Thames"
unseen_place$events[[1]]$mentions[[1]]$quote <- "River Thames received sewage."
expect_error(validate_adjudication(
  unseen_place, b$candidates, paste(text, "River Thames received sewage."), votes, schema
), "Place name does not match")
name_variant <- out
name_variant$events[[1]]$mentions[[1]]$name <- "River Lea"
validate_adjudication(name_variant, b$candidates, text, votes, schema)
for (value in c("Z:E1", "A:E99")) {
  bad <- out; bad$event_provenance[[1]]$candidate_event_ids <- list(value)
  expect_error(validate_adjudication(bad, b$candidates, text, votes, schema), "refs")
}
bad <- out; bad$event_provenance <- c(bad$event_provenance, bad$event_provenance)
expect_error(validate_adjudication(bad, b$candidates, text, votes, schema), "duplicate")
bad <- out; bad$mention_provenance <- list()
expect_error(validate_adjudication(bad, b$candidates, text, votes, schema), "Incomplete")
bad <- out; bad$events[[1]]$non_uk <- 3L
expect_error(validate_adjudication(bad, b$candidates, text, votes, schema), "enum")
# Removing events is legal with computed override explanations.
dropped <- auto_adjudication(blind_candidates(rep(list(empty), 3), fixture_runs, 1)$candidates[[1]])
expect_error(validate_adjudication(dropped, b$candidates, text, votes, schema), "override")
dropped$override_reasons <- lapply(c("any_event", "event_count", "finest_place_type"), function(field) list(field = field, reason = "The candidates are mistaken."))
validate_adjudication(dropped, b$candidates, text, votes, schema)
review <- out; review$review_flags <- list(list(kind = "missed_place", reason = "Missed location", proposed_extraction = "London affected_place settlement", evidence_quote = "London was affected."))
validate_adjudication(review, b$candidates, text, votes, schema)
review_bad <- review; review_bad$review_flags[[1]]$evidence_quote <- "Imaginary"
expect_error(validate_adjudication(review_bad, b$candidates, text, votes, schema), "review evidence")
# Empty articles must serialize arrays, never null.
b0 <- blind_candidates(rep(list(empty), 3), fixture_runs, 1)
out0 <- auto_adjudication(b0$candidates[[1]])
validate_adjudication(jsonlite::fromJSON(json_key(out0), simplifyVector = FALSE), b0$candidates, text, article_votes(rep(list(empty), 3)), schema)
stopifnot(is.list(b0$candidates[[1]]$mention_ids))
local({
  scratch <- tempfile("adjudication-test-"); dir.create(scratch)
  on.exit(unlink(scratch, recursive = TRUE))
  info <- list(model = "fixture", settings = list(seed = "1"))
  init_run_dir(scratch, info); init_run_dir(scratch, info)
  changed <- info; changed$settings$seed <- "2"
  expect_error(init_run_dir(scratch, changed), "different settings: settings")
  status <- tibble::tibble(article_id = c("001", "002"), status = c("accepted", "pending_human_review"), error = NA_character_)
  review$article_id <- "002"
  save_adjudication(list(out, review), status, scratch)
  stopifnot(nrow(arrow::read_parquet(file.path(scratch, "extractions.parquet"))) == 1,
            nrow(arrow::read_parquet(file.path(scratch, "events.parquet"))) == 1)
  save_adjudication(list(out0), status[1, ], scratch)
  stopifnot(nrow(arrow::read_parquet(file.path(scratch, "events.parquet"))) == 0,
            nrow(arrow::read_parquet(file.path(scratch, "mentions.parquet"))) == 0)
  # Fixture parquet loader validates counts and orphan joins.
  source_run <- file.path(scratch, "source"); dir.create(source_run)
  save_adjudication(list(out), status[1, ], source_run)
  a <- arrow::read_parquet(file.path(source_run, "extractions.parquet")); a$n_events <- a$event_count
  ev <- arrow::read_parquet(file.path(source_run, "events.parquet")); ev$n_mentions <- 1L
  arrow::write_parquet(a, file.path(source_run, "extractions.parquet")); arrow::write_parquet(ev, file.path(source_run, "events.parquet"))
  es <- jsonlite::read_json(CONFIG$extraction_schema)$properties$extractions$items
  loaded <- read_extraction_run(source_run, es)
  stopifnot(identical(extraction_key(loaded[[1]]), extraction_key(r)))
  # Source indices are parent keys. A fractional value must never be rounded into a valid link.
  mentions_path <- file.path(source_run, "mentions.parquet")
  places <- arrow::read_parquet(mentions_path)
  places$mention_index <- 1.5
  arrow::write_parquet(places, mentions_path)
  expect_error(read_extraction_run(source_run, es), "count/index")
  arrow::write_parquet(places[0, ], mentions_path)
  ev$event_index <- 1.5
  ev$n_mentions <- 0L
  arrow::write_parquet(ev, file.path(source_run, "events.parquet"))
  expect_error(read_extraction_run(source_run, es), "count/index")
  ev$event_index <- 1L
  ev$n_mentions <- 2L; arrow::write_parquet(ev, file.path(source_run, "events.parquet"))
  expect_error(read_extraction_run(source_run, es), "count/index")
})
expect_error(parse_args(character()), "Choose --mode")
expect_error(parse_args(c("--mode=replay", "--run-id=test")), "requires --decision-run")
expect_error(parse_args(c("--mode=fresh", sources_arg, "--run-id=test", "--seed=1")), "--labels is required")
expect_error(parse_args(c("--mode=fresh", labels_arg, "--run-id=test", "--seed=1")), "three distinct")
expect_error(parse_args(c("--mode=fresh", labels_arg, "--run-id=test", "--seed=1",
  "--source-runs=x,x,z")), "three distinct")
expect_error(parse_args(c("--mode=fresh", sources_arg, "--run-id=../bad", "--seed=1")), "Safe")
expect_error(parse_args(c("--mode=fresh", sources_arg, labels_arg, "--run-id=okay", "--seed=1", "--prepare-only=yes")), "prepare-only must be true or false")
cat("Adjudication voting, multiset routing, priority, blinding, provenance, review, resume and parquet tests passed.\n")

# Exercise the full offline runner, disk caches, pending review and resume guard.
local({
  scratch <- tempfile("adjudication-main-")
  dir.create(scratch)
  on.exit(unlink(scratch, recursive = TRUE))
  cfg <- CONFIG
  cfg$log_file <- file.path(scratch, "test.log")
  cfg$runs_dir <- file.path(scratch, "runs")
  cfg$output_root <- cfg$runs_dir
  cfg$examples_path <- file.path(scratch, "examples.md")
  writeLines("Synthetic worked examples.", cfg$examples_path)
  cfg$corpus_path <- file.path(scratch, "corpus.parquet")
  cfg$adjudication_prompt <- file.path(scratch, "adjudication.md")
  file.copy(CONFIG$adjudication_prompt, cfg$adjudication_prompt)
  ids <- c("001", "002", "003")
  corpus <- tibble::tibble(file = paste0(ids, ".docx"), heading = "", body = text, source = "Fixture", date = "2026-01-01")
  arrow::write_parquet(corpus, cfg$corpus_path)
  cfg$labels_path <- file.path(scratch, "labels.parquet")
  arrow::write_parquet(tibble::tibble(article_id = ids, sewage_pollution_coverage = 1L), cfg$labels_path)
  for (k in seq_along(fixture_runs)) {
    path <- file.path(cfg$runs_dir, fixture_runs[k])
    dir.create(path, recursive = TRUE)
    a <- out
    second <- out; second$article_id <- "002"
    if (k == 3L) second$events[[1]]$event_kind <- "aggregate"
    third <- out0; third$article_id <- "003"
    save_adjudication(list(a, second, third), tibble::tibble(article_id = ids, status = "accepted"), path)
    arts <- arrow::read_parquet(file.path(path, "extractions.parquet"))
    arts$n_events <- arts$event_count
    origin <- if (k == 1L) "original_merged_part" else fixture_runs[k]
    arts$source_run <- origin
    evs <- arrow::read_parquet(file.path(path, "events.parquet")); evs$n_mentions <- 1L
    evs$source_run <- origin
    ms <- arrow::read_parquet(file.path(path, "mentions.parquet")); ms$source_run <- origin
    arrow::write_parquet(arts, file.path(path, "extractions.parquet"))
    arrow::write_parquet(evs, file.path(path, "events.parquet"))
    arrow::write_parquet(ms, file.path(path, "mentions.parquet"))
  }
  args <- c("--mode=fresh", sources_arg, paste0("--labels=", cfg$labels_path),
    "--run-id=offline", "--model=fixture-judge", "--seed=1", "--prepare-only=true")
  # A second export of one original reading must not count twice in an article vote.
  third_dir <- file.path(cfg$runs_dir, fixture_runs[3])
  for (table in c("extractions", "events", "mentions")) {
    path <- file.path(third_dir, paste0(table, ".parquet"))
    rows <- arrow::read_parquet(path)
    rows$source_run[rows$article_id == "002"] <- "original_merged_part"
    arrow::write_parquet(rows, path)
  }
  expect_error(main(args, cfg), "Three distinct extraction sources required for article 002")
  for (table in c("extractions", "events", "mentions")) {
    path <- file.path(third_dir, paste0(table, ".parquet"))
    rows <- arrow::read_parquet(path)
    rows$source_run <- fixture_runs[3]
    arrow::write_parquet(rows, path)
    if (table != "mentions") expect_error(main(args, cfg), "differs between article and child")
  }
  # Three mutually aligned partial runs cannot stand in for the full covered sample.
  labels <- arrow::read_parquet(cfg$labels_path)
  extra <- tibble::tibble(article_id = "004", sewage_pollution_coverage = 1L)
  arrow::write_parquet(dplyr::bind_rows(labels, extra), cfg$labels_path)
  expect_error(main(args, cfg), "Covered article IDs differ")
  arrow::write_parquet(labels, cfg$labels_path)
  result <- main(args, cfg)
  stopifnot(identical(result$status$status, c("accepted", "awaiting_adjudication", "accepted")))
  out_dir <- file.path(cfg$runs_dir, "offline")
  key <- digest::digest("002", algo = "sha256", serialize = FALSE)
  payload <- jsonlite::read_json(file.path(out_dir, "input", paste0(key, ".json")))
  stopifnot(is.numeric(payload$majority$event_count), !grepl("original_merged_part|ext_full_", json_key(payload)))
  mapping <- jsonlite::read_json(file.path(out_dir, "mappings", paste0(key, ".json")))
  stopifnot(mapping$source_lineage[[1]]$events[[1]]$event_index == 1L,
            mapping$source_lineage[[1]]$mentions[[1]]$mention_index == 1L,
            mapping$source_lineage[[1]]$events[[1]]$source_run == "original_merged_part")
  cached <- auto_adjudication(payload$candidates[[1]])
  cached$review_flags <- review$review_flags
  raw_path <- file.path(out_dir, "raw", paste0(key, ".json"))
  write_json_file(cached, raw_path, pretty = FALSE)
  cached_hash <- tools::sha256sum(raw_path)
  resumed <- main(args, cfg)
  stopifnot(identical(tools::sha256sum(raw_path), cached_hash),
            resumed$status$status[2] == "pending_human_review",
            nrow(arrow::read_parquet(file.path(out_dir, "extractions.parquet"))) == 2L,
            file.exists(file.path(out_dir, "proposed", paste0(key, ".json"))))
  # Rebuild from this saved run with its own model and inputs.
  replay_args <- c("--mode=replay", "--run-id=rebuilt", paste0("--decision-run=", out_dir),
    paste0("--runs-dir=", cfg$runs_dir), paste0("--output-root=", cfg$output_root),
    paste0("--corpus=", cfg$corpus_path), paste0("--labels=", cfg$labels_path))
  main(replay_args, cfg)
  rebuilt <- file.path(cfg$output_root, "rebuilt")
  for (table in c("article_status", "extractions", "events", "mentions", "routing", "votes", "split_diagnostics")) {
    table <- paste0(table, ".parquet")
    stopifnot(identical(arrow::read_parquet(file.path(rebuilt, table)), arrow::read_parquet(file.path(out_dir, table))))
  }
  replay_info <- jsonlite::read_json(file.path(rebuilt, "replay_info.json"))
  stopifnot(replay_info$model == "fixture-judge", replay_info$decision_run == normalizePath(out_dir))
  # A saved decision that is unreadable or no longer validates stops the run and stays in place.
  valid_copy <- file.path(scratch, "valid_decision.json")
  file.copy(raw_path, valid_copy)
  cached$events[[1]]$evidence_quote <- "Bad quote"
  write_json_file(cached, raw_path)
  expect_error(main(args, cfg), "Saved decision for article 002 is invalid: Invalid exact quote")
  writeLines("{", raw_path)
  expect_error(main(args, cfg), "Saved decision for article 002 is invalid")
  stopifnot(file.exists(raw_path))
  file.copy(valid_copy, raw_path, overwrite = TRUE)
  cat("\nDraft change", file = cfg$adjudication_prompt, append = TRUE)
  expect_error(main(args, cfg), "different settings: instructions_sha256")
  file.copy(CONFIG$adjudication_prompt, cfg$adjudication_prompt, overwrite = TRUE)
  corpus$body[1] <- paste(text, "More text.")
  arrow::write_parquet(corpus, cfg$corpus_path)
  expect_error(main(args, cfg), "different settings: corpus_sha256")
  unrelated <- file.path(cfg$runs_dir, "unrelated"); dir.create(unrelated)
  writeLines("existing", file.path(unrelated, "keep.txt"))
  expect_error(init_run_dir(unrelated, list(version = 1L)), "holds files but no run_info.json")
})
cat("Offline main integration, lineage, saved decisions, pending review and changed settings passed.\n")

# Linked mentions can move between events; combining candidates preserves multiple refs.
linked <- r
linked$events <- list(e, e2)
linked_candidates <- blind_candidates(rep(list(linked), 3), fixture_runs, 7)$candidates
moved <- auto_adjudication(linked_candidates[[1]])
moved$events[[2]]$mentions <- moved$events[[1]]$mentions
moved$events[[1]]$mentions <- list()
moved$mention_provenance[[1]]$event_index <- 2L
validate_adjudication(moved, linked_candidates, text, article_votes(rep(list(linked), 3)), schema)
combined <- auto_adjudication(linked_candidates[[1]])
combined$events <- combined$events[1]
combined$event_provenance <- combined$event_provenance[1]
combined$event_provenance[[1]]$candidate_event_ids <- list("A:E1", "A:E2")
combined$override_reasons <- list(list(field = "event_count", reason = "Both describe the same incident."))
validate_adjudication(combined, linked_candidates, text, article_votes(rep(list(linked), 3)), schema)
combined$event_provenance[[1]]$candidate_event_ids <- list("A:E1", "A:E1")
expect_error(validate_adjudication(combined, linked_candidates, text, article_votes(rep(list(linked), 3)), schema), "refs")
pathways <- r; pathways$events[[1]]$pathway <- list("other", "storm_overflow")
reordered <- pathways; reordered$events[[1]]$pathway <- rev(reordered$events[[1]]$pathway)
stopifnot(identical(extraction_key(pathways), extraction_key(reordered)))
runtime <- list(model = "gpt-6-astra", effort = "medium", prompt_path = "/fixture/instructions.md", schema_path = "/fixture/schema.json")
args <- codex_args(runtime, "/fixture/home", "/fixture/output.json")
stopifnot("--ignore-user-config" %in% args, "--ignore-rules" %in% args,
          'model_reasoning_effort="medium"' %in% args, "project_doc_max_bytes=0" %in% args,
          "gpt-6-astra" %in% args, args[length(args)] == "-")
cat("Moved-link, combined-event, pathway-order and isolated-runtime tests passed.\n")

# Reuse across final events is an inspection signal, including pending proposals.
split <- moved
split$event_provenance[[2]]$candidate_event_ids <- list("A:E1", "B:E2")
split$review_flags <- list(list(kind = "missed_event"))
diagnostic <- split_diagnostics(list(split))
stopifnot(nrow(diagnostic) == 1L, diagnostic$candidate_event_id == "A:E1",
          diagnostic$n_final_events == 2L, diagnostic$final_event_indexes == "1;2",
          nrow(split_diagnostics(list())) == 0L,
          nrow(split_diagnostics(list(combined))) == 0L)
cat("Split reuse diagnostic tests passed.\n")
