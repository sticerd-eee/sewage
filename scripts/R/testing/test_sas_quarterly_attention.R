# ==============================================================================
# Validate the quarterly SAS attention measures and the FE column layout
# ==============================================================================
# Run from the root with Rscript in the rv environment. Needs the parquets in
# data/processed/sas from clean_sas_alerts.R and ssrs_site_group_link.R.

suppressPackageStartupMessages(library(dplyr))

news_dir <- here::here("scripts", "R", "09_analysis", "05_news")
source(file.path(news_dir, "extensive_margin_news_utils.R"), local = TRUE)
source(file.path(news_dir, "sas_local_attention_utils.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)

# time_fe_setting() refuses year_quarter while output/ is the shared folder, so
# the year-quarter layout is checked with the setting stubbed
load_spec_utils <- function(setting = time_fe_setting) {
  env <- new.env()
  env$build_quarterly_article_series <- build_quarterly_article_series
  env$time_fe_setting <- setting
  sys.source(file.path(news_dir, "sas_spec_utils.R"), envir = env)
  env
}
spec <- load_spec_utils()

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
tv <- spec$add_time_vars(tx, 48L)
stopifnot(
  identical(tv$quarter[c(1, 3, 4, 12, 13)], c(1L, 1L, 2L, 4L, 1L)),
  identical(as.character(tv$lad[1]), "Leeds"),
  # Same as near_trend in did_attention_cross_trend.R (peak_qtr_id = 7)
  all(tv$t_c == (tv$qtr_id - 7L) / 4),
  tv$t_c[tv$month_id == 20L] == 0
)

# 4. Column layout under each time FE setting ----------------------------------
fe_strings <- function(env) vapply(env$MAIN_COLUMNS, env$column_fe, "")
stopifnot(
  identical(fe_strings(spec), c("", "", "| msoa", "| lsoa", "| lsoa + lad^year",
                                "| lsoa + quarter + lad^year"))
)
spec_yq <- load_spec_utils(function() "year_quarter")
stopifnot(identical(fe_strings(spec_yq)[6], "| lsoa + yq + lad^year"))

cat("All quarterly SAS attention checks passed.\n")
