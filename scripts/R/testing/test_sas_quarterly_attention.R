# ==============================================================================
# Validate the quarterly SAS attention measures and the regression formulas
# ==============================================================================
# Run from the root with Rscript in the rv environment. Needs the parquets in
# data/processed/sas from clean_sas_alerts.R and ssrs_site_group_link.R.

suppressPackageStartupMessages(library(dplyr))

news_dir <- here::here("scripts", "R", "09_analysis", "05_news")
source(file.path(news_dir, "extensive_margin_news_utils.R"), local = TRUE)
source(file.path(news_dir, "sas_local_attention_utils.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)

spec <- new.env()
sys.source(file.path(news_dir, "sas_spec_utils.R"), envir = spec)

sas_dir <- here::here("data", "processed", "sas")
nat_path <- file.path(sas_dir, "sas_national_monthly.parquet")

# 1. National series: brute-force sums over months of quarters before q ---------
nat <- arrow::read_parquet(nat_path) |> filter(scope == "england")
nat$notif_qtr <- (nat$month_id - 1L) %/% 3L + 1L
q <- spec$load_sas_national_quarterly(nat_path)
brute <- function(Q, from) sum(nat$notif_count[nat$notif_qtr >= from & nat$notif_qtr < Q])
stopifnot(
  identical(q$qtr_id, 2:16),
  isTRUE(all.equal(q$log_cum_notif, log(vapply(q$qtr_id, brute, 0, from = 1L)))),
  # The 2022 Q3 stock stops at June 2022
  q$log_cum_notif[q$qtr_id == 7L] == log(sum(nat$notif_count[nat$month_id %in% 1:18]))
)
for (w in spec$SAS_WINDOWS) {
  col <- q[[paste0("log_notif_", w, "q")]]
  full <- q$qtr_id > w
  stopifnot(
    all(is.na(col[!full])),
    isTRUE(all.equal(col[full], log(vapply(q$qtr_id[full], function(Q) brute(Q, Q - w), 0))))
  )
}

# 2. Local series equals build_quarterly_article_series() per location ----------
for (window in list(NULL, 4L)) {
  local <- load_sas_overflow_link(sas_dir, end_qtr_id = 16L, window = window)
  counts <- arrow::read_parquet(file.path(sas_dir, "sas_notifications.parquet"),
                                col_select = c("location_key", "month_id")) |>
    filter(location_key %in% unique(local$cum$location_key), month_id >= 1L, month_id <= 48L) |>
    count(location_key, month_id, name = "article_count")
  col <- if (is.null(window)) "cumulative_articles" else paste0("articles_", window, "q")
  for (loc in unique(local$cum$location_key)) {
    monthly <- tibble::tibble(month_id = 1:48) |>
      left_join(filter(counts, location_key == loc), by = "month_id") |>
      transmute(year = 2021L + (month_id - 1L) %/% 12L, month = (month_id - 1L) %% 12L + 1L,
                article_count = coalesce(article_count, 0L))
    ref <- build_quarterly_article_series(monthly, as.Date("2021-01-01"), as.Date("2024-12-01"),
                                          windows = 4L)
    # Locations with no notification yet have no positive stock rows in ref
    got <- filter(local$cum, location_key == loc)
    both <- inner_join(got, ref, by = "qtr_id")
    stopifnot(
      all(got$qtr_id >= local$first_qtr_id),
      all(both$cum_notif == both[[col]]),
      all(got$cum_notif[!got$qtr_id %in% ref$qtr_id] == 0)
    )
  }
}

# 3. Trend and calendar variables ----------------------------------------------
tx <- tibble::tibble(lsoa = "Leeds 001A", month_id = 1:48, qtr_id = (1:48 - 1L) %/% 3L + 1L)
tv <- spec$add_time_vars(tx)
stopifnot(
  identical(tv$quarter[c(1, 3, 4, 12, 13)], c(1L, 1L, 2L, 4L, 1L)),
  identical(as.character(tv$lad[1]), "Leeds"),
  all(tv$trend == (tv$qtr_id - 1) / 4),
  tv$trend[1] == 0
)

# 4. Regression formulas --------------------------------------------------------
fixed_effects <- function(formula) sub("^[^|]*", "", deparse(formula, width.cutoff = 500L))
has_trend <- function(formula) "trend" %in% all.vars(formula)
main <- spec$layout_formulas("near_bin", "main", year_trend = TRUE)$sales
grid <- spec$grid_formulas("near_bin")$rentals
stopifnot(
  identical(unname(vapply(main, fixed_effects, "")),
            c("", "", "| msoa", "| msoa + quarter", "| msoa + year")),
  identical(unname(vapply(main, has_trend, NA)), c(FALSE, FALSE, TRUE, TRUE, TRUE)),
  !has_trend(spec$layout_formulas("near_bin")$sales$main_5),
  identical(names(spec$headline_formulas("near_bin")$sales), c("main_5", "lsoa_5")),
  length(grid) == 12L,
  all(vapply(grid, has_trend, NA)),
  identical(fixed_effects(grid[["lsoa_lad^year + quarter"]]), "| lsoa + lad^year + quarter")
)

cat("All quarterly SAS attention checks passed.\n")
