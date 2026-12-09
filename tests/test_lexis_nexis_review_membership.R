# Run from the project root with Rscript tests/test_lexis_nexis_review_membership.R.
source(here::here("scripts", "R", "03_data_enrichment", "build_lexis_nexis_hand_labels.R"))

selection_path <- tempfile(fileext = ".parquet")
review_path <- tempfile(fileext = ".xlsx")
selected <- data.frame(article_id = c("a", "b", "c"))
arrow::write_parquet(selected, selection_path)

review <- data.frame(article_id = selected$article_id, my_coverage = 1L,
                     my_storm_overflow = 0L, my_note = "")
sheets <- list(adjudicate = review[1, ], blind = review[2:3, ])
openxlsx::write.xlsx(sheets, review_path)
stopifnot(identical(read_review(review_path, selection_path)$article_id, selected$article_id))

# An omitted article could inherit a model label. Conflicting reviews of the
# same article would let workbook row order decide its label.
for (blind_rows in list(review[2, ], review[c(2, 3, 3), ])) {
  sheets$blind <- blind_rows
  openxlsx::write.xlsx(sheets, review_path, overwrite = TRUE)
  error <- tryCatch(read_review(review_path, selection_path), error = conditionMessage)
  stopifnot(identical(error, "Expected one workbook row per selected article."))
}

cat("Review membership checks passed.\n")
