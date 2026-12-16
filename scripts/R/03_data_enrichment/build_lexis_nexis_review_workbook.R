# ==============================================================================
# LexisNexis Article Review Workbook Under Prompt v2
# ==============================================================================
#
# Purpose: Prepare a blank workbook for adjudicating v2 classifications and
#          auditing a blind sample of agreements. Save the selected article IDs
#          alongside the workbook so its completed copy can be checked. Refuses
#          to overwrite an existing template so manual reviews are never clobbered.
#
# Author: Jacopo Olivieri
# Date: 2026-10-15
# Date Modified: 2026-12-05
#
# Inputs:
#   - data/processed/lexis_nexis/llm_runs/v2_hand_run1/classifications.parquet
#   - data/processed/lexis_nexis/llm_runs/v2_hand_run2/classifications.parquet
#   - data/processed/lexis_nexis/article_corpus.parquet
#   - data/processed/lexis_nexis/hand_labels.parquet
#
# Outputs:
#   - data/processed/lexis_nexis/review_template/hand_label_review_v2_template.xlsx
#   - data/processed/lexis_nexis/review_template/hand_label_review_v2_selection.parquet
#   - output/log/build_lexis_nexis_review_workbook.log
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
  "glue",
  "logger",
  "openxlsx",
  "purrr",
  "stringr",
  "tibble"
)

LOG_FILE <- here::here("output", "log", "build_lexis_nexis_review_workbook.log")

# Configuration
############################################################

LN_DIR <- here::here("data", "processed", "lexis_nexis")

CONFIG <- list(
  run_ids = c("v2_hand_run1", "v2_hand_run2"),
  sample_seed = 20261018L,
  blind_per_cell = 8L,
  excel_cell_cap = 32000L, # leaves margin under Excel's 32,767-char cell limit for the truncation notice
  corpus_path = file.path(LN_DIR, "article_corpus.parquet"),
  hand_labels_path = file.path(LN_DIR, "hand_labels.parquet"),
  workbook_path = file.path(LN_DIR, "review_template", "hand_label_review_v2_template.xlsx"),
  selection_path = file.path(LN_DIR, "review_template", "hand_label_review_v2_selection.parquet")
)

GROUPS <- c(
  "1 Run disagreement",
  "2 Flagged in a run",
  "3 Unspecified-pathway audit",
  "4 Blind random check"
)

# Flags unspecified-pathway articles citing numeric spill counts/hours for Group 3 audit.
SPILL_FIGURE_PATTERN <- "[0-9][0-9,.]*\\s*(million\\s+)?(hours|spills|discharges|times)"

# Selection
############################################################

# Read one v2 classification run and rename columns for side-by-side comparison.
read_run <- function(run_id) {
  rows <- arrow::read_parquet(file.path(LN_DIR, "llm_runs", run_id, "classifications.parquet")) |>
    as.data.frame() |>
    tibble::as_tibble()
  stopifnot(identical(unique(rows$run_id), run_id), identical(unique(rows$prompt_version), "v2"))
  dplyr::select(
    rows,
    article_id, file,
    coverage = sewage_pollution_coverage,
    storm_overflow = storm_overflow_specific,
    pathway = pathway_evidence,
    review = needs_review,
    reason, quote = supporting_quote
  )
}

# Partition the hand-labelled sample into three full-review adjudication groups
# (disagreements, model-flagged, unspecified-pathway audits) plus a seeded blind
# random sample (blind_per_cell per label cell) from remaining confident agreements.
select_articles <- function(corpus, ana) {
  runs <- purrr::map(CONFIG$run_ids, read_run)
  both <- dplyr::inner_join(runs[[1]], runs[[2]], by = c("article_id", "file"), suffix = c("_1", "_2"))
  stopifnot(
    setequal(both$file, ana$file),
    !anyDuplicated(ana$file),
    !anyDuplicated(both$file),
    !anyDuplicated(corpus$file),
    all(both$file %in% corpus$file)
  )

  both <- both |>
    dplyr::left_join(dplyr::select(corpus, file, body), by = "file") |>
    dplyr::mutate(
      overflow_or_figures = stringr::str_detect(body, stringr::regex("overflow|\\bCSOs?\\b", ignore_case = TRUE)) |
        stringr::str_detect(body, stringr::regex(SPILL_FIGURE_PATTERN, ignore_case = TRUE)),
      cell = sprintf("coverage %d, storm overflow %d", coverage_1, storm_overflow_1),
      group = dplyr::case_when(
        coverage_1 != coverage_2 | storm_overflow_1 != storm_overflow_2 ~ GROUPS[1],
        review_1 == 1 | review_2 == 1 ~ GROUPS[2],
        coverage_1 == 1 & storm_overflow_1 == 0 &
          stringr::str_detect(pathway_1, "unspecified") &
          stringr::str_detect(pathway_2, "unspecified") &
          overflow_or_figures ~ GROUPS[3]
      )
    ) |>
    dplyr::select(-body, -overflow_or_figures)

  # Sample the remaining agreements within each combination of sewage-pollution
  # and storm-overflow labels. The blind sheet shows reviewers only the article details.
  set.seed(CONFIG$sample_seed)
  remaining <- dplyr::filter(both, is.na(group))
  blind <- remaining |>
    dplyr::group_by(cell) |>
    dplyr::mutate(cell_population = dplyr::n()) |>
    dplyr::slice_sample(n = CONFIG$blind_per_cell) |>
    dplyr::ungroup() |>
    dplyr::mutate(group = GROUPS[4])

  dplyr::bind_rows(dplyr::filter(both, !is.na(group)), blind)
}

# Join corpus text and legacy hand labels, truncating bodies above excel_cell_cap
# and ordering by review group.
attach_text <- function(selection, corpus, ana) {
  selection |>
    dplyr::left_join(corpus, by = "file") |>
    dplyr::left_join(ana, by = "file") |>
    dplyr::mutate(
      date = as.Date(date),
      body = dplyr::if_else(
        nchar(body) > CONFIG$excel_cell_cap,
        paste0(substr(body, 1, CONFIG$excel_cell_cap), " [TRUNCATED: full text is in article_corpus.parquet]"),
        body
      )
    ) |>
    dplyr::arrange(match(group, GROUPS), cell, article_id) |>
    dplyr::mutate(order = dplyr::row_number())
}

# Workbook
############################################################

INSTRUCTIONS <- c(
  "Review of the Hand-Labelled Sample under classification prompt v2.",
  "",
  "Enter two labels per row in the yellow columns, using the v2 definitions below:",
  "  my_coverage: 1 if the article substantively covers environmental sewage pollution, otherwise 0.",
  "  my_storm_overflow: 1 if that coverage substantively involves discharges through a storm overflow/CSO, otherwise 0. It cannot be 1 when my_coverage is 0; such rows turn red.",
  "",
  "Sheet `adjudicate` shows both model runs. Groups: 1 = the runs disagree on a label, 2 = flagged for review in at least one run,",
  "3 = both runs say coverage with an unspecified pathway, but the text mentions an overflow, a CSO or spill figures (check whether these should count as storm-overflow evidence).",
  "Sheet `blind` is a random sample of confident agreements. Model output is hidden there on purpose, so label from the text alone.",
  "",
  "ana_relevant_old is Ana's label under the older, broader definition, shown for context only.",
  "Article text is the corpus text the model saw. Bodies over 32,000 characters are cut off here; the full text is in the parquet."
)

entry_cols <- c("my_coverage", "my_storm_overflow", "my_note")

# Format one review tab: freeze panes past yellow entry columns, attach 0/1
# dropdowns, and highlight invalid storm_overflow = 1 & coverage = 0 rows in red.
write_sheet <- function(wb, name, data, widths) {
  n <- nrow(data)
  openxlsx::addWorksheet(wb, name)
  openxlsx::writeData(
    wb, name, data,
    headerStyle = openxlsx::createStyle(textDecoration = "bold", fgFill = "#DDDDDD", wrapText = TRUE)
  )
  entry_idx <- match(entry_cols, names(data))
  openxlsx::freezePane(wb, name, firstActiveRow = 2, firstActiveCol = max(entry_idx) + 1)
  openxlsx::setColWidths(wb, name, cols = seq_along(data), widths = widths)
  openxlsx::addStyle(
    wb, name, openxlsx::createStyle(wrapText = TRUE, valign = "top"),
    rows = 2:(n + 1), cols = seq_along(data), gridExpand = TRUE
  )
  openxlsx::addStyle(
    wb, name, openxlsx::createStyle(fgFill = "#FFF2CC", wrapText = TRUE, valign = "top"),
    rows = 2:(n + 1), cols = entry_idx, gridExpand = TRUE, stack = FALSE
  )
  openxlsx::setRowHeights(wb, name, rows = 2:(n + 1), heights = 150)
  for (col in entry_idx[1:2]) {
    openxlsx::dataValidation(wb, name, cols = col, rows = 2:(n + 1), type = "list", value = '"0,1"')
  }
  cov_col <- openxlsx::int2col(entry_idx[1])
  so_col <- openxlsx::int2col(entry_idx[2])
  openxlsx::conditionalFormatting(
    wb, name, cols = entry_idx[1:2], rows = 2:(n + 1), type = "expression",
    rule = glue::glue("AND(${so_col}2=1,${cov_col}2=0)"),
    style = openxlsx::createStyle(bgFill = "#F4CCCC")
  )
}

# Assemble the instructions, adjudicate, and blind sheets (hiding model columns
# on blind) and save without overwriting.
build_workbook <- function(review) {
  adjudicate <- review |>
    dplyr::filter(group != GROUPS[4]) |>
    dplyr::transmute(
      order, group, article_id,
      my_coverage = NA_integer_, my_storm_overflow = NA_integer_, my_note = NA_character_,
      run1_coverage = coverage_1, run1_storm_overflow = storm_overflow_1,
      run1_pathway = pathway_1, run1_review = review_1,
      run2_coverage = coverage_2, run2_storm_overflow = storm_overflow_2,
      run2_pathway = pathway_2, run2_review = review_2,
      run1_reason = reason_1, run2_reason = reason_2, run1_quote = quote_1,
      ana_relevant_old, ana_note, date, source, heading, body
    )
  blind <- review |>
    dplyr::filter(group == GROUPS[4]) |>
    dplyr::transmute(
      order, article_id,
      my_coverage = NA_integer_, my_storm_overflow = NA_integer_, my_note = NA_character_,
      date, source, heading, body
    )

  wb <- openxlsx::createWorkbook()
  openxlsx::addWorksheet(wb, "instructions")
  openxlsx::writeData(wb, "instructions", INSTRUCTIONS)
  openxlsx::setColWidths(wb, "instructions", cols = 1, widths = 160)
  write_sheet(
    wb, "adjudicate", adjudicate,
    widths = c(6, 22, 9, 11, 11, 30, 9, 9, 16, 8, 9, 9, 16, 8, 50, 50, 40, 9, 25, 11, 18, 40, 100)
  )
  write_sheet(wb, "blind", blind, widths = c(6, 9, 11, 11, 30, 11, 18, 40, 100))
  openxlsx::saveWorkbook(wb, CONFIG$workbook_path, overwrite = FALSE)
}

# Main
############################################################

main <- function() {
  check_required_packages(REQUIRED_PACKAGES)
  setup_logging(LOG_FILE, console = TRUE)

  # Fail closed so manual edits in an existing workbook are never overwritten.
  if (file.exists(CONFIG$workbook_path)) {
    stop("Review workbook already exists: ", CONFIG$workbook_path, call. = FALSE)
  }
  dir.create(dirname(CONFIG$workbook_path), recursive = TRUE, showWarnings = FALSE)

  corpus <- arrow::read_parquet(CONFIG$corpus_path) |>
    as.data.frame() |>
    dplyr::select(file, date, source, heading, body)
  ana <- arrow::read_parquet(CONFIG$hand_labels_path) |>
    as.data.frame() |>
    dplyr::select(file, ana_relevant_old = relevant, ana_note = note)
  review <- select_articles(corpus, ana) |> attach_text(corpus, ana)
  build_workbook(review)

  review |>
    dplyr::select(order, article_id, file, group, cell, cell_population) |>
    arrow::write_parquet(CONFIG$selection_path)

  counts <- dplyr::count(review, group)
  purrr::pwalk(counts, \(group, n) logger::log_info("{group}: {n}"))
  logger::log_info("Blind sample per cell: {CONFIG$blind_per_cell}; populations: {toString(unique(paste(review$cell, review$cell_population)[!is.na(review$cell_population)]))}")
  logger::log_info("Truncated bodies: {sum(stringr::str_detect(review$body, stringr::fixed('[TRUNCATED')))}")
  logger::log_info("Wrote {CONFIG$workbook_path} with {nrow(review)} rows")
}

if (sys.nframe() == 0L) main()
