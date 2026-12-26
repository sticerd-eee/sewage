# ==============================================================================
# Validate windowed LexisNexis article-count construction
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop(
    "Package `here` is required to run this validation. ",
    "Install project dependencies first with `rv sync`.",
    call. = FALSE
  )
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "dplyr",
  "here",
  "tibble"
)

check_required_packages(REQUIRED_PACKAGES)

source(
  here::here("scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"),
  local = TRUE
)

ARTICLE_PATH <- here::here(
  "data", "processed", "lexis_nexis", "monthly_search_hits.parquet"
)
END_MONTH_ID <- 48L

raw_articles <- arrow::read_parquet(ARTICLE_PATH)

# Zero-filled monthly calendar from January 2020, with month_id 1 = January 2021.
monthly <- tibble::tibble(
  date = seq(as.Date("2020-01-01"), as.Date("2024-12-01"), by = "month"),
  year = as.integer(format(date, "%Y")),
  month = as.integer(format(date, "%m"))
) |>
  dplyr::left_join(
    dplyr::mutate(
      raw_articles,
      year = as.integer(.data$year),
      month = as.integer(.data$month)
    ) |>
      dplyr::select("year", "month", "article_count"),
    by = c("year", "month")
  ) |>
  dplyr::mutate(
    article_count = dplyr::coalesce(as.numeric(.data$article_count), 0),
    month_id = (.data$year - 2021L) * 12L + .data$month,
    cumulative_articles = cumsum(dplyr::if_else(.data$month_id >= 1L, .data$article_count, 0)),
    articles_3m = as.numeric(stats::filter(.data$article_count, rep(1, 3L), sides = 1L)),
    articles_6m = as.numeric(stats::filter(.data$article_count, rep(1, 6L), sides = 1L)),
    articles_12m = as.numeric(stats::filter(.data$article_count, rep(1, 12L), sides = 1L))
  )

month_1 <- dplyr::filter(monthly, .data$month_id == 1L)
month_3 <- dplyr::filter(monthly, .data$month_id == 3L)
stopifnot(
  nrow(month_1) == 1L,
  nrow(month_3) == 1L,
  identical(as.integer(month_1$articles_3m), 6L),
  identical(as.integer(month_3$articles_3m), 7L)
)

legacy_articles <- load_articles_data(
  path = ARTICLE_PATH,
  start_month_id = 1L,
  end_month_id = 36L
)
stopifnot(isTRUE(all.equal(
  as.numeric(legacy_articles$cumulative_articles),
  monthly$cumulative_articles[monthly$month_id %in% legacy_articles$month_id],
  tolerance = 0
)))

# A transaction quarter takes the stock and windows ending with the last month
# of the previous quarter.
quarterly <- load_quarterly_articles_data(ARTICLE_PATH, origin = as.Date("2021-01-01"))
quarter_end_months <- monthly |>
  dplyr::filter(
    .data$month_id >= 3L,
    .data$month_id <= END_MONTH_ID - 3L,
    .data$month_id %% 3L == 0L
  )
stopifnot(
  identical(quarterly$qtr_id, 2:16),
  identical(quarterly$qtr_id, as.integer(quarter_end_months$month_id %/% 3L + 1L)),
  isTRUE(all.equal(
    quarterly$cumulative_articles,
    quarter_end_months$cumulative_articles,
    tolerance = 0
  )),
  isTRUE(all.equal(quarterly$articles_1q, quarter_end_months$articles_3m, tolerance = 0)),
  isTRUE(all.equal(quarterly$articles_2q, quarter_end_months$articles_6m, tolerance = 0)),
  isTRUE(all.equal(quarterly$articles_4q, quarter_end_months$articles_12m, tolerance = 0)),
  quarterly$articles_1q[quarterly$qtr_id == 2L] == 7,
  all(quarterly$articles_4q >= quarterly$articles_2q),
  all(quarterly$articles_2q >= quarterly$articles_1q),
  all(is.finite(quarterly$log_cumulative_articles)),
  all(is.finite(quarterly$log_articles_1q)),
  all(is.finite(quarterly$log_articles_2q)),
  all(is.finite(quarterly$log_articles_4q))
)

expected_columns <- c(
  "year_quarter",
  "qtr_id",
  "cumulative_articles",
  "log_cumulative_articles",
  "articles_1q", "log_articles_1q",
  "articles_2q", "log_articles_2q",
  "articles_4q", "log_articles_4q"
)
stopifnot(identical(names(quarterly), expected_columns))

long_run <- load_quarterly_articles_data(ARTICLE_PATH, origin = as.Date("1989-03-01"))
article_months <- as.Date(sprintf("%04d-%02d-01", raw_articles$year, raw_articles$month))
quarter_starts <- as.Date(sprintf(
  "%04d-%02d-01", long_run$year_quarter %/% 4L, (long_run$year_quarter %% 4L) * 3L + 1L
))
stopifnot(
  min(article_months) == as.Date("1989-03-01"),
  long_run$year_quarter[[1L]] == date_year_quarter(as.Date("1989-04-01")),
  isTRUE(all.equal(
    long_run$cumulative_articles,
    vapply(
      seq_along(quarter_starts),
      function(i) {
        sum(as.numeric(raw_articles$article_count[article_months < quarter_starts[[i]]]))
      },
      numeric(1)
    )
  ))
)

cat("Windowed article-count validation passed.\n")
cat(sprintf("  Rows returned: %d\n", nrow(quarterly)))
cat(
  "  Columns: ",
  paste(expected_columns, collapse = ", "),
  "\n",
  sep = ""
)
