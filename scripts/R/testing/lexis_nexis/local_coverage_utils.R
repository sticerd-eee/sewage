# ==============================================================================
# Local Coverage Exploration Helpers
# ==============================================================================
#
# Purpose: Load the district coverage, district lookup and repeat-property
#          samples shared by the exploratory regressions of the near-far price
#          gap on local newspaper coverage.
#
# Author: Jacopo Olivieri
# Date: 2026-12-08
#
# Inputs:
#   - data/processed/lexis_nexis/district_month.parquet
#   - scripts/R/09_analysis/05_news/did_attention_repeat_local_coverage.R
#
# ==============================================================================

data.table::setDTthreads(1)

LOCAL_COVERAGE_OUTPUT_DIR <- here::here("temp", "lexis_nexis_explorations")

# Sourced into its own environment so its CONFIG does not mask the caller's.
local_coverage_env <- local({
  env <- new.env(parent = globalenv())
  sys.source(
    here::here("scripts", "R", "09_analysis", "05_news",
               "did_attention_repeat_local_coverage.R"),
    envir = env, keep.source = FALSE
  )
  env
})

# A district is covered from the month of its first article. month_index counts
# months from January 1989 (= 1).
load_district_coverage <- function() {
  coverage <- data.table::as.data.table(arrow::read_parquet(
    local_coverage_env$CONFIG$panel, col_select = c("LAD25CD", "month", "own_count")
  ))
  data.table::setorder(coverage, LAD25CD, month)
  coverage[, month_index := (data.table::year(month) - 1989L) * 12L + data.table::month(month)]
  coverage[, `:=`(
    ever_covered = as.integer(cumsum(own_count) > 0L),
    first_month = month[which(own_count > 0L)[1L]]
  ), by = LAD25CD]
  coverage[, .(LAD25CD, month_index, ever_covered, first_month)]
}

# Pruned repeat-property sample (0-1000m vs 1000-2000m): sales 1995-2024 or
# rentals 2014-2023.
load_repeat_sample <- function(market) {
  sample <- c(sales = "sales_full", rentals = "rentals")[[market]]
  dat <- local_coverage_env$build_attention_repeat_samples(sample)[[1L]]
  dat[, month_index := (year - 1989L) * 12L + data.table::month(date)]
  dat
}

# Attach each transaction's district and drop transactions whose LSOA is not in
# the English lookup.
attach_district <- function(dat, districts) {
  dat[, LAD25CD := districts$LAD25CD[match(lsoa, districts$lsoa)]]
  cat(sprintf("  %s transactions outside the English district lookup dropped\n",
              format(sum(is.na(dat$LAD25CD)), big.mark = ",")))
  dat[!is.na(LAD25CD)]
}
