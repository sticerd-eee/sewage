# Run from the project root with Rscript tests/test_lexis_nexis_classification.R.
stage <- here::here("scripts", "R", "03_data_enrichment")
classifier <- new.env()
source(file.path(stage, "classify_lexis_nexis_articles.R"), local = classifier)
source(file.path(stage, "combine_lexis_nexis_classifications.R"), local = TRUE)

expect_error <- function(expr, pattern) {
  message <- tryCatch({ force(expr); "" }, error = conditionMessage)
  stopifnot(grepl(pattern, message, fixed = TRUE))
}

# Article 0001: only the third run matches both majority labels. No pathway has
# two votes, so its Sewage-Pollution Coverage takes the unspecified pathway.
source_runs <- c("vote_a", "vote_b", "vote_c")
articles <- tibble::tibble(article_id = c("0001", "0002"))
votes <- tibble::tibble(
  run_id = rep(source_runs, 2),
  article_id = rep(articles$article_id, each = 3),
  prompt_version = "v3",
  sewage_pollution_coverage = c(0L, 1L, 1L, 0L, 0L, 0L),
  storm_overflow_specific = c(0L, 1L, 0L, 0L, 0L, 0L),
  pathway_evidence = c("", "storm_overflow", "other", "", "", ""),
  needs_review = c(1L, 0L, 0L, 0L, 0L, 0L),
  reason = paste("Fixture decision", 1:6),
  supporting_quote = c(NA, "first excerpt", "second excerpt", NA, NA, NA)
)
combined <- combine_runs(votes, articles, source_runs)
stopifnot(
  identical(combined$sewage_pollution_coverage, c(1L, 0L)),
  identical(combined$storm_overflow_coverage, c(0L, 0L)),
  identical(combined$review_votes, c(1L, 0L)),
  identical(combined$split_vote, c(TRUE, FALSE)),
  identical(combined$pathway_evidence, c("unspecified", "")),
  identical(combined$pathway_fallback, c(TRUE, FALSE)),
  identical(combined$reason_run_id, source_runs[c(3, 1)]),
  identical(combined$reason, votes$reason[c(3, 4)]),
  identical(combined$supporting_quote, c("second excerpt", NA_character_))
)
expect_error(combine_runs(votes[-1, ], articles, source_runs), "each_run_complete")
expect_error(combine_runs(votes[c(1, 1:6), ], articles, source_runs), "anyDuplicated")
invalid <- votes
invalid$storm_overflow_specific[1] <- 1L
expect_error(combine_runs(invalid, articles, source_runs), "storm_overflow_specific")

# Run the combiner on a new corpus, three exports and the monthly search hits.
local({
  root <- tempfile("coverage-cli-")
  dir.create(root)
  on.exit(unlink(root, recursive = TRUE))
  corpus <- tibble::tibble(file = paste0(articles$article_id, ".docx"),
    date = as.Date("2026-03-01"), source = "Test", heading = "Fixture", body = "Fixture article",
    year = 2026L, month = 3L, month_id = 1L, qtr_id = 1L)
  corpus_path <- file.path(root, "articles.parquet")
  monthly_path <- file.path(root, "months.parquet")
  arrow::write_parquet(corpus, corpus_path)
  months <- dplyr::count(corpus, year, month, month_id, qtr_id, name = "article_count")
  arrow::write_parquet(months, monthly_path)
  for (run in source_runs) {
    path <- file.path(root, run)
    dir.create(path)
    arrow::write_parquet(dplyr::filter(votes, run_id == run), file.path(path, "classifications.parquet"))
    jsonlite::write_json(list(run_id = run, model = "one-fixture-model",
      corpus_sha256 = unname(tools::sha256sum(corpus_path))), file.path(path, "run_info.json"), auto_unbox = TRUE)
  }
  output <- file.path(root, "combined")
  args <- c(paste0("--corpus=", corpus_path), paste0("--monthly=", monthly_path),
    paste0("--runs-dir=", root), paste0("--output-dir=", output),
    paste0("--source-runs=", paste(source_runs, collapse = ",")))
  cfg <- utils::modifyList(CONFIG, list(log_file = file.path(root, "combine.log")))
  main(args, cfg)
  labels <- arrow::read_parquet(file.path(output, "article_coverage_labels.parquet"))
  metadata <- jsonlite::read_json(file.path(output, "run_info.json"))
  stopifnot(identical(labels$reason_run_id, combined$reason_run_id),
    identical(vapply(metadata$source_runs, `[[`, character(1), "run_id"), source_runs),
    file.exists(file.path(output, "monthly_coverage_counts.parquet")))
  info_path <- file.path(root, source_runs[1], "run_info.json")
  stopifnot(metadata$source_runs[[1]]$manifest_sha256 == unname(tools::sha256sum(info_path)))
  fresh_args <- c(args, paste0("--output-dir=", output, "2"))
  vote_path <- file.path(root, source_runs[1], "classifications.parquet")
  incomplete <- dplyr::select(arrow::read_parquet(vote_path), -prompt_version)
  arrow::write_parquet(incomplete, vote_path)
  expect_error(main(fresh_args, cfg), "Missing vote columns")
  expect_error(main(args, cfg), "unused --output-dir")
  expect_error(main(c(args, "--source-runs=vote_a,vote_a,vote_b"), cfg), "three distinct")
  corpus$body[1] <- "A different article under the same ID"
  arrow::write_parquet(corpus, corpus_path)
  expect_error(main(c(args, paste0("--output-dir=", output, "2")), cfg), "different corpus")
})

# Check arguments and the Codex command with no model, data or credentials.
required <- c("--run-id=test", "--seed=42")
expect_error(classifier$parse_args(character()), "--run-id and --seed")
expect_error(classifier$parse_args(c("--run-id=../bad", "--seed=42")), "--run-id may contain only")
expect_error(classifier$parse_args(required), "Choose --sample=hand_labels or --sample=all")
expect_error(classifier$parse_args(c(required, "--sample=other")), "Choose --sample")
expect_error(classifier$parse_args(c(required, "--sample=all", "--max-batches=three")), "max-batches")
stopifnot(classifier$parse_args(c(required, "--sample=hand_labels"))$sample == "hand_labels")
config <- classifier$parse_args(c(required, "--sample=all", "--tool=codex"))
args <- classifier$codex_args(config, tempdir())
stopifnot(args[match("-m", args) + 1L] == config$model,
          args[match("--output-schema", args) + 1L] == config$schema_path)

cat("Coverage classification checks passed.\n")
