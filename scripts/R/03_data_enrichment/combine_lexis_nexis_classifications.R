# ==============================================================================
# LexisNexis Majority Coverage Labels and Monthly Counts
# ==============================================================================
#
# Purpose: Take the 2-of-3 majority vote across three classification runs for
#          each coverage label and count articles by publication month. The
#          order of --source-runs breaks ties when selecting the published
#          reason and supporting_quote; --output-dir must be unused.
#
# Author: Jacopo Olivieri
# Date: 2026-10-17
# Date Modified: 2026-12-06
#
# Inputs:
#   - data/processed/lexis_nexis/article_corpus.parquet (override via --corpus)
#   - data/processed/lexis_nexis/monthly_search_hits.parquet (override via --monthly)
#   - <runs-dir>/<run-id>/classifications.parquet and optional run_info.json
#     for each of the three named --source-runs
#
# Outputs:
#   - <output-dir>/article_coverage_labels.parquet (one row per corpus article)
#   - <output-dir>/monthly_coverage_counts.parquet (observed months only)
#   - <output-dir>/run_info.json
#   - output/log/combine_lexis_nexis_classifications.log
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
  "logger",
  "jsonlite",
  "purrr",
  "stringr",
  "tibble",
  "tidyr"
)

LOG_FILE <- here::here("output", "log", "combine_lexis_nexis_classifications.log")

# Configuration
############################################################

LN_DIR <- here::here("data", "processed", "lexis_nexis")

PATHWAYS <- c("storm_overflow", "other", "unspecified")

CONFIG <- list(
  runs_dir = file.path(LN_DIR, "llm_runs"),
  corpus_path = file.path(LN_DIR, "article_corpus.parquet"),
  monthly_path = file.path(LN_DIR, "monthly_search_hits.parquet"),
  log_file = LOG_FILE
)

# Parse CLI options; require three distinct --source-runs in tie-break priority
# order and an unused --output-dir.
parse_args <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  opts <- lexis_options(args, list(
    source_runs = "",
    output_dir = "",
    runs_dir = config$runs_dir,
    corpus = config$corpus_path,
    monthly = config$monthly_path
  ))
  source_runs <- three_source_runs(opts$source_runs)
  if (!nzchar(opts$output_dir) || file.exists(opts$output_dir)) {
    stop("Choose an unused --output-dir", call. = FALSE)
  }
  utils::modifyList(config, list(
    source_runs = source_runs,
    output_dir = opts$output_dir,
    runs_dir = opts$runs_dir,
    corpus_path = opts$corpus,
    monthly_path = opts$monthly
  ))
}

# Sources
############################################################

# Load article metadata keyed by canonical article_id (DOCX filename without .docx).
read_articles <- function(path) {
  articles <- arrow::read_parquet(path) |>
    as.data.frame() |>
    tibble::as_tibble() |>
    dplyr::transmute(
      article_id = stringr::str_remove(file, "\\.docx$"),
      file, date, source, heading, year, month, month_id, qtr_id
    )

  stopifnot(nrow(articles) > 0L, !anyNA(articles$article_id), !anyDuplicated(articles$article_id))
  articles
}

# Read one classification run and verify all required vote columns exist.
read_vote_run <- function(path) {
  rows <- tibble::as_tibble(arrow::read_parquet(path))
  required <- c("run_id", "article_id", "prompt_version", "sewage_pollution_coverage",
    "storm_overflow_specific", "needs_review", "pathway_evidence", "reason", "supporting_quote")
  missing <- setdiff(required, names(rows))
  if (length(missing)) {
    stop("Missing vote columns in ", path, ": ", toString(missing), call. = FALSE)
  }
  rows
}

# The model and file digests of one classification run, for the combined run's record.
read_source_info <- function(run, path, corpus_sha) {
  info_path <- file.path(dirname(path), "run_info.json")
  info <- if (file.exists(info_path)) jsonlite::read_json(info_path) else list()
  check_run_corpus(info, corpus_sha, run)
  list(
    run_id = run,
    model = info[["model"]],
    path = normalizePath(path),
    sha256 = file_sha256(path),
    manifest_sha256 = if (file.exists(info_path)) file_sha256(info_path)
  )
}

# Article majority labels and supporting evidence
############################################################

# Retain each pathway named by at least two distinct runs for the article.
combine_pathways <- function(runs) {
  runs |>
    dplyr::select(run_id, article_id, pathway_evidence) |>
    dplyr::mutate(category = stringr::str_split(pathway_evidence, ";")) |>
    tidyr::unnest(category) |>
    dplyr::filter(category != "") |>
    dplyr::distinct(run_id, article_id, category) |>
    dplyr::count(article_id, category) |>
    dplyr::filter(n >= 2L) |>
    dplyr::group_by(article_id) |>
    dplyr::summarise(pathway_majority = paste(sort(category), collapse = ";"), .groups = "drop")
}

# Nested coverage labels ensure at least one source agrees with both majorities.
# Use the first agreeing run in --source-runs for the reason and quote.
pick_reason <- function(runs, labels, source_runs) {
  runs |>
    dplyr::inner_join(
      dplyr::select(labels, article_id, sewage_pollution_coverage, storm_overflow_coverage),
      by = c(
        "article_id", "sewage_pollution_coverage",
        "storm_overflow_specific" = "storm_overflow_coverage"
      )
    ) |>
    dplyr::mutate(priority = match(run_id, source_runs)) |>
    dplyr::arrange(article_id, priority) |>
    dplyr::distinct(article_id, .keep_all = TRUE) |>
    dplyr::select(article_id, reason, supporting_quote, reason_run_id = run_id)
}

# Combine three complete v3 classification runs via 2-of-3 majority vote per
# coverage label and per pathway, pick a matching run's reason/quote, and verify
# nested-label invariants (since each run satisfies storm_overflow <= coverage,
# componentwise majority votes preserve nesting and at least one run matches both).
combine_runs <- function(runs, articles, source_runs) {
  stopifnot(length(source_runs) == 3L, !anyDuplicated(source_runs))
  each_run_complete <- vapply(source_runs, \(run) {
    setequal(runs$article_id[runs$run_id == run], articles$article_id)
  }, logical(1))
  label_cols <- c("sewage_pollution_coverage", "storm_overflow_specific", "needs_review")
  stopifnot(
    setequal(runs$run_id, source_runs),
    !anyNA(runs[c("run_id", "article_id")]),
    !anyDuplicated(runs[c("run_id", "article_id")]),
    all(each_run_complete),
    all(runs$prompt_version == "v3"),
    !anyNA(runs[c(label_cols, "pathway_evidence")]),
    all(unlist(runs[label_cols]) %in% 0:1),
    all(runs$storm_overflow_specific <= runs$sewage_pollution_coverage)
  )

  # A covered article with no majority pathway receives "unspecified".
  labels <- runs |>
    dplyr::group_by(article_id) |>
    dplyr::summarise(
      sewage_pollution_coverage_votes = sum(sewage_pollution_coverage),
      storm_overflow_coverage_votes = sum(storm_overflow_specific),
      review_votes = sum(needs_review),
      .groups = "drop"
    ) |>
    dplyr::mutate(
      sewage_pollution_coverage = as.integer(sewage_pollution_coverage_votes >= 2L),
      storm_overflow_coverage = as.integer(storm_overflow_coverage_votes >= 2L),
      split_vote = !sewage_pollution_coverage_votes %in% c(0, length(source_runs)) |
        !storm_overflow_coverage_votes %in% c(0, length(source_runs))
    ) |>
    dplyr::left_join(combine_pathways(runs), by = "article_id") |>
    dplyr::mutate(
      pathway_fallback = sewage_pollution_coverage == 1 & is.na(pathway_majority),
      pathway_evidence = dplyr::if_else(
        pathway_fallback, "unspecified", dplyr::coalesce(pathway_majority, "")
      )
    )

  reasons <- pick_reason(runs, labels, source_runs)
  stopifnot(setequal(reasons$article_id, labels$article_id))

  out <- articles |>
    dplyr::left_join(labels, by = "article_id") |>
    dplyr::left_join(reasons, by = "article_id") |>
    dplyr::mutate(prompt_version = "v3")

  categories <- stringr::str_split(out$pathway_evidence, ";")
  has_storm_overflow <- purrr::map_lgl(categories, \(x) "storm_overflow" %in% x)
  stopifnot(
    nrow(out) == nrow(articles),
    !anyDuplicated(out$article_id),
    !anyNA(out$sewage_pollution_coverage),
    all(out$storm_overflow_coverage <= out$sewage_pollution_coverage),
    all(has_storm_overflow == (out$storm_overflow_coverage == 1)),
    all((out$pathway_evidence == "") == (out$sewage_pollution_coverage == 0)),
    all(unlist(categories) %in% c(PATHWAYS, ""))
  )
  out
}

# Monthly counts
############################################################

# Count all corpus articles in each observed month, including articles with neither label.
aggregate_monthly <- function(classified) {
  classified |>
    dplyr::group_by(year, month, month_id, qtr_id) |>
    dplyr::summarise(
      article_count = dplyr::n(),
      sewage_pollution_coverage_count = sum(sewage_pollution_coverage),
      storm_overflow_coverage_count = sum(storm_overflow_coverage),
      .groups = "drop"
    ) |>
    dplyr::arrange(year, month)
}

# Verify total monthly article counts reproduce Stage 02's monthly_search_hits.parquet exactly.
check_against_monthly_search_hits <- function(monthly, path) {
  existing <- arrow::read_parquet(path) |>
    as.data.frame() |>
    tibble::as_tibble()
  stopifnot(identical(
    dplyr::select(monthly, year, month, month_id, qtr_id, article_count),
    existing
  ))
  invisible(monthly)
}

# Main
############################################################

main <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  check_required_packages(REQUIRED_PACKAGES)
  config <- parse_args(args, config)
  setup_logging(config$log_file, console = TRUE)

  articles <- read_articles(config$corpus_path)
  corpus_sha <- file_sha256(config$corpus_path)
  paths <- file.path(config$runs_dir, config$source_runs, "classifications.parquet")
  sources <- purrr::map2(config$source_runs, paths, read_source_info, corpus_sha = corpus_sha)
  runs <- purrr::map(paths, read_vote_run) |> purrr::list_rbind()
  combined <- combine_runs(runs, articles, config$source_runs)
  monthly <- aggregate_monthly(combined)
  check_against_monthly_search_hits(monthly, config$monthly_path)

  classified <- dplyr::select(
    combined,
    article_id, file, date, source, heading, year, month, month_id, qtr_id,
    prompt_version, sewage_pollution_coverage, storm_overflow_coverage, pathway_evidence,
    sewage_pollution_coverage_votes, storm_overflow_coverage_votes, review_votes,
    split_vote, reason, supporting_quote, reason_run_id
  )
  run_info <- list(
    run_id = basename(config$output_dir),
    created_at = format(Sys.time(), "%FT%T%z"),
    prompt_version = "v3",
    source_runs = sources,
    corpus = normalizePath(config$corpus_path),
    corpus_sha256 = corpus_sha,
    monthly = normalizePath(config$monthly_path),
    monthly_sha256 = file_sha256(config$monthly_path)
  )
  dir.create(config$output_dir, recursive = TRUE)
  arrow::write_parquet(classified, file.path(config$output_dir, "article_coverage_labels.parquet"))
  arrow::write_parquet(monthly, file.path(config$output_dir, "monthly_coverage_counts.parquet"))
  jsonlite::write_json(
    run_info, file.path(config$output_dir, "run_info.json"),
    auto_unbox = TRUE, pretty = TRUE, null = "null"
  )

  logger::log_info("Runs combined: {toString(config$source_runs)} (prompt v3)")
  logger::log_info(
    "Articles: {nrow(classified)}; months with at least one article: {nrow(monthly)}"
  )
  logger::log_info(
    "Coverage = 1: {sum(classified$sewage_pollution_coverage)}; ",
    "storm-overflow coverage = 1: {sum(classified$storm_overflow_coverage)}"
  )
  logger::log_info("Split votes: {sum(classified$split_vote)}")
  review <- dplyr::count(classified, review_votes)
  purrr::pwalk(review, \(review_votes, n) logger::log_info("Review votes = {review_votes}: {n}"))
  logger::log_info("Pathway fallback to unspecified: {sum(combined$pathway_fallback)}")
  reason_runs <- dplyr::count(classified, reason_run_id)
  purrr::pwalk(reason_runs, \(reason_run_id, n) {
    logger::log_info("Reason from {reason_run_id}: {n}")
  })
  logger::log_info("Wrote {config$output_dir}")
}

if (sys.nframe() == 0L) main()
