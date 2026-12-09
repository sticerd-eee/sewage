# ==============================================================================
# LexisNexis Article Reference Labels Under Prompt v3
# ==============================================================================
#
# Purpose: Build one reference row per sampled article for the classifier benchmark.
#          Each row records sewage-pollution coverage, its storm-overflow subset
#          and the source of the decision.
#
# Author: Jacopo Olivieri
# Date: 2026-10-17
# Date Modified: 2026-12-05
#
# Inputs:
#   - data/processed/lexis_nexis/hand_labels.parquet (original article text and labels)
#   - data/processed/lexis_nexis/hand_label_checks_v3.csv
#   - data/processed/lexis_nexis/hand_label_review_v2.xlsx (completed copy of the
#     template written to review_template/ by build_lexis_nexis_review_workbook.R)
#   - data/processed/lexis_nexis/hand_label_review_v2_selection.parquet (companion
#     selection file promoted alongside the completed workbook)
#   - data/processed/lexis_nexis/llm_runs/v2_hand_run1/classifications.parquet
#   - data/processed/lexis_nexis/llm_runs/v2_hand_run2/classifications.parquet
#
# Outputs:
#   - data/processed/lexis_nexis/hand_labels_v3.parquet
#   - output/log/build_lexis_nexis_hand_labels.log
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

REQUIRED_PACKAGES <- c(
  "arrow",
  "dplyr",
  "logger",
  "purrr",
  "readxl",
  "stringr",
  "tibble"
)

LOG_FILE <- here::here("output", "log", "build_lexis_nexis_hand_labels.log")

# Configuration
############################################################

LN_DIR <- here::here("data", "processed", "lexis_nexis")

CONFIG <- list(
  hand_labels_path = file.path(LN_DIR, "hand_labels.parquet"),
  checks_path = file.path(LN_DIR, "hand_label_checks_v3.csv"),
  review_path = file.path(LN_DIR, "hand_label_review_v2.xlsx"),
  selection_path = file.path(LN_DIR, "hand_label_review_v2_selection.parquet"),
  v2_runs = c("v2_hand_run1", "v2_hand_run2"),
  output_path = file.path(LN_DIR, "hand_labels_v3.parquet")
)

# Sources
############################################################

# Read both adjudicate and blind workbook sheets as text to avoid Excel type coercion,
# and verify exact 1:1 coverage against the saved selection and nested 0/1 labels.
read_review <- function(review_path = CONFIG$review_path,
                        selection_path = CONFIG$selection_path) {
  review <- purrr::map(c("adjudicate", "blind"), \(sheet) {
    readxl::read_excel(review_path, sheet = sheet, col_types = "text")
  }) |>
    purrr::list_rbind()

  # An omitted review could let agreement between the v2 runs supply the reference label.
  selection <- arrow::read_parquet(selection_path)
  if (anyDuplicated(review$article_id) || anyDuplicated(selection$article_id) ||
      !setequal(review$article_id, selection$article_id)) {
    stop("Expected one workbook row per selected article.", call. = FALSE)
  }
  stopifnot(all(review$my_coverage %in% c("0", "1")),
            all(review$my_storm_overflow %in% c("0", "1")),
            all(review$my_storm_overflow <= review$my_coverage))

  dplyr::transmute(
    review,
    article_id,
    sewage_pollution_coverage = as.integer(my_coverage),
    storm_overflow_specific = as.integer(my_storm_overflow),
    note = my_note
  )
}

# Return articles where both v2 runs agree on both labels (lowest-priority fallback).
read_v2_agreed <- function(sample_ids) {
  runs <- purrr::map(CONFIG$v2_runs, \(run) {
    rows <- arrow::read_parquet(file.path(LN_DIR, "llm_runs", run, "classifications.parquet")) |>
      as.data.frame()
    stopifnot(identical(unique(rows$run_id), run), identical(unique(rows$prompt_version), "v2"),
              !anyDuplicated(rows$article_id), setequal(rows$article_id, sample_ids))
    dplyr::select(rows, article_id, sewage_pollution_coverage, storm_overflow_specific)
  })
  both <- dplyr::inner_join(runs[[1]], runs[[2]], by = "article_id", suffix = c("_1", "_2"))
  both |>
    dplyr::filter(
      sewage_pollution_coverage_1 == sewage_pollution_coverage_2,
      storm_overflow_specific_1 == storm_overflow_specific_2
    ) |>
    dplyr::transmute(
      article_id,
      sewage_pollution_coverage = sewage_pollution_coverage_1,
      storm_overflow_specific = storm_overflow_specific_1,
      note = NA_character_
    )
}

# Reference labels
############################################################

# Assemble one benchmark row per sampled article with precedence:
# v3_check > review_v2 > v2_runs_agreed.
build_labels <- function() {
  sample <- arrow::read_parquet(CONFIG$hand_labels_path) |>
    as.data.frame() |>
    tibble::as_tibble() |>
    dplyr::transmute(
      sample_id = article_id, # preserve legacy hand_labels ID; use filename stem as canonical article_id
      article_id = stringr::str_remove(file, "\\.docx$"),
      file, date, source, heading, body,
      relevant_old = relevant
    )

  checks <- utils::read.csv(CONFIG$checks_path, na.strings = "", colClasses = c(
    article_id = "character", sewage_pollution_coverage = "integer",
    storm_overflow_specific = "integer", note = "character"
  ))
  # Use a follow-up check when available, then a workbook review. Agreement
  # between the two v2 runs supplies both labels for the remaining articles.
  sources <- dplyr::bind_rows(
    v3_check = checks,
    review_v2 = read_review(),
    v2_runs_agreed = read_v2_agreed(sample$article_id),
    .id = "label_source"
  )
  stopifnot(!anyDuplicated(sources[c("label_source", "article_id")]),
            all(sources$article_id %in% sample$article_id))
  labels <- sources |>
    dplyr::distinct(article_id, .keep_all = TRUE) |>
    dplyr::relocate(label_source, .after = dplyr::last_col())
  out <- dplyr::left_join(sample, labels, by = "article_id")
  stopifnot(!anyNA(out$article_id), !anyDuplicated(out$article_id),
            all(out$sewage_pollution_coverage %in% 0:1),
            all(out$storm_overflow_specific %in% 0:1),
            all(out$storm_overflow_specific <= out$sewage_pollution_coverage))
  out
}

# Main
############################################################

main <- function() {
  check_required_packages(REQUIRED_PACKAGES)
  setup_logging(LOG_FILE, console = TRUE)

  labels <- build_labels()
  arrow::write_parquet(labels, CONFIG$output_path)

  counts <- dplyr::count(labels, label_source)
  purrr::pwalk(counts, \(label_source, n) logger::log_info("{label_source}: {n}"))
  logger::log_info(
    "Coverage = 1: {sum(labels$sewage_pollution_coverage)}; ",
    "storm overflow = 1: {sum(labels$storm_overflow_specific)}"
  )
  logger::log_info("Wrote {CONFIG$output_path}")
}

if (sys.nframe() == 0L) main()
