# ==============================================================================
# LexisNexis District-Month Coverage
# ==============================================================================
#
# Purpose: Build a balanced district-by-month panel of cumulative LexisNexis
#          sewage-pollution coverage for English local authority districts,
#          separating each district's own coverage from coverage elsewhere.
#
# Author: Jacopo Olivieri
# Date: 2026-12-08
#
# Inputs:
#   - data/processed/lexis_nexis/article_coverage_labels.parquet
#   - data/processed/lexis_nexis/article_districts.parquet
#   - data/raw/shapefiles/local_authorities_uk_bgc/LAD_MAY_2025_UK_BGC_V2.shp
#
# Outputs:
#   - data/processed/lexis_nexis/district_month.parquet
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.", call. = FALSE)
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "lexis_nexis_runs.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "dplyr",
  "lubridate",
  "sf",
  "tidyr"
)

# Configuration
############################################################

CONFIG <- list(
  labels = here::here("data", "processed", "lexis_nexis", "article_coverage_labels.parquet"),
  assignments = here::here("data", "processed", "lexis_nexis", "article_districts.parquet"),
  districts = here::here(
    "data", "raw", "shapefiles", "local_authorities_uk_bgc", "LAD_MAY_2025_UK_BGC_V2.shp"
  ),
  output = here::here("data", "processed", "lexis_nexis", "district_month.parquet")
)

# District-month panel
############################################################

# Balanced district-by-month panel of month-end log(1 + count) coverage stocks.
# Each covered article counts once per assigned district (`own`); `elsewhere`
# counts all covered articles not assigned to that district.
district_month_panel <- function(labels, assignments, districts) {
  if (anyNA(labels$article_id) || anyDuplicated(labels$article_id)) {
    stop("Coverage labels require one row per article ID.", call. = FALSE)
  }

  labels <- mutate(labels, month = lubridate::make_date(year, month))
  covered <- filter(labels, sewage_pollution_coverage == 1L) |>
    select(article_id, month)
  stopifnot(all(assignments$article_id %in% covered$article_id))

  own <- assignments |>
    inner_join(covered, by = "article_id") |>
    count(LAD25CD, month, name = "own_count")
  national <- count(covered, month, name = "national_count")

  # Span all classified months so quiet and trailing edge months carry stocks
  # forward. Subtracting own_count from national_count keeps unlocated articles
  # and avoids double-counting multi-district articles.
  tidyr::expand_grid(
    LAD25CD = districts,
    month = seq(min(labels$month), max(labels$month), by = "month")
  ) |>
    left_join(own, by = c("LAD25CD", "month")) |>
    left_join(national, by = "month") |>
    mutate(across(c(own_count, national_count), \(n) coalesce(n, 0L))) |>
    arrange(LAD25CD, month) |>
    mutate(
      own = log1p(cumsum(own_count)),
      elsewhere = log1p(cumsum(national_count - own_count)),
      .by = LAD25CD
    )
}

# Main
############################################################

main <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  check_required_packages(REQUIRED_PACKAGES)
  suppressPackageStartupMessages(library(dplyr))
  config <- lexis_options(args, config)

  labels <- arrow::read_parquet(
    config$labels,
    col_select = c("article_id", "year", "month", "sewage_pollution_coverage")
  )
  assignments <- arrow::read_parquet(
    config$assignments,
    col_select = c("article_id", "LAD25CD")
  )
  districts <- sf::st_read(config$districts, quiet = TRUE)$LAD25CD

  # Restrict the UK boundary file to English local authority districts ("E*").
  panel <- district_month_panel(
    labels, assignments, districts[startsWith(districts, "E")]
  )

  dir.create(dirname(config$output), recursive = TRUE, showWarnings = FALSE)
  arrow::write_parquet(panel, config$output)
  message(n_distinct(panel$LAD25CD), " districts by ", n_distinct(panel$month), " months.")
}

if (sys.nframe() == 0L) main()
