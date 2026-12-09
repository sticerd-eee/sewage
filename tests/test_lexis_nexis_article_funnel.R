# A repeated place mention can advance an article once. A repeated article label
# would inflate every stage it reaches and must be rejected.
source(here::here("scripts", "R", "09_analysis", "01_descriptive", "lexis_nexis_article_funnel.R"))
suppressPackageStartupMessages(library(dplyr))

directory <- tempfile()
dir.create(directory)
config <- list(labels = file.path(directory, "labels.parquet"), export_dir = directory,
               last_month = "2020-12")
labels <- tibble(article_id = c("A", "B"), date = as.Date("2020-02-01"), year = 2020L,
                 sewage_pollution_coverage = 1L)
mentions <- tibble(article_id = c("A", "A"), identity_acceptance = "accepted",
                   event_location_acceptance = "accepted", event_locality_scope = "england")
arrow::write_parquet(mentions, file.path(directory, "mention_decisions.parquet"))
arrow::write_parquet(labels, config$labels)
stages <- read_article_stages(config, 2020L)
stopifnot(nrow(stages) == 2L, sum(stages$england) == 1L)

arrow::write_parquet(bind_rows(labels, labels[1, ]), config$labels)
error <- tryCatch(read_article_stages(config, 2020L), error = identity)
stopifnot(inherits(error, "error"), grepl("one row per article", conditionMessage(error)))
cat("Distinct-article funnel counts and duplicate-label checks passed.\n")
