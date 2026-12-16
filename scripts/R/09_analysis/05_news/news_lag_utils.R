# ==============================================================================
# Shared News-Lag Utilities
# ==============================================================================
#
# Purpose: Provide margin-agnostic helpers for lagged public-attention
#          analyses of sewage spills and property prices.
#
# Author: Jacopo Olivieri
# Date: 2026-08-06
#
# ==============================================================================

#' Construct a lag-shifted post-peak indicator
#'
#' @param qtr_id Numeric vector of transaction quarter identifiers.
#' @param peak_qtr_id Integer quarter identifier of the attention peak.
#' @param lag Non-negative integer lag in quarters.
#' @return Integer vector equal to one from `peak_qtr_id + lag` onward.
shifted_post_indicator <- function(qtr_id, peak_qtr_id, lag) {
  if (!is.numeric(qtr_id)) {
    stop("`qtr_id` must be numeric.", call. = FALSE)
  }
  if (
    length(peak_qtr_id) != 1L ||
      !is.numeric(peak_qtr_id) ||
      is.na(peak_qtr_id) ||
      !is.finite(peak_qtr_id) ||
      peak_qtr_id != as.integer(peak_qtr_id)
  ) {
    stop("`peak_qtr_id` must be a finite integer scalar.", call. = FALSE)
  }
  if (
    length(lag) != 1L ||
      !is.numeric(lag) ||
      is.na(lag) ||
      !is.finite(lag) ||
      lag < 0 ||
      lag != as.integer(lag)
  ) {
    stop("`lag` must be a non-negative integer scalar.", call. = FALSE)
  }

  as.integer(qtr_id >= as.integer(peak_qtr_id) + as.integer(lag))
}

#' Join cumulative article measures at a lagged quarter
#'
#' @param sample Data frame containing transaction `qtr_id`.
#' @param articles Data frame containing unique quarterly `qtr_id`,
#'   `cumulative_articles`, and `log_cumulative_articles` values.
#' @param lag Non-negative integer lag in quarters.
#' @param start_qtr_id Integer first quarter with article-measure support.
#' @return Input sample restricted to supported lagged quarters and joined to
#'   the lagged cumulative article measures, with `lagged_qtr_id` retained.
join_lagged_cumulative_articles <- function(
  sample,
  articles,
  lag,
  start_qtr_id
) {
  if (!is.data.frame(sample) || !"qtr_id" %in% names(sample)) {
    stop("`sample` must be a data frame containing `qtr_id`.", call. = FALSE)
  }

  required_article_columns <- c(
    "qtr_id",
    "cumulative_articles",
    "log_cumulative_articles"
  )
  if (
    !is.data.frame(articles) ||
      !all(required_article_columns %in% names(articles))
  ) {
    stop(
      "`articles` must be a data frame containing `qtr_id`, ",
      "`cumulative_articles`, and `log_cumulative_articles`.",
      call. = FALSE
    )
  }
  if (anyDuplicated(articles$qtr_id)) {
    stop("`articles$qtr_id` must uniquely identify article rows.", call. = FALSE)
  }
  if (
    length(lag) != 1L ||
      !is.numeric(lag) ||
      is.na(lag) ||
      !is.finite(lag) ||
      lag < 0 ||
      lag != as.integer(lag)
  ) {
    stop("`lag` must be a non-negative integer scalar.", call. = FALSE)
  }
  if (
    length(start_qtr_id) != 1L ||
      !is.numeric(start_qtr_id) ||
      is.na(start_qtr_id) ||
      !is.finite(start_qtr_id) ||
      start_qtr_id != as.integer(start_qtr_id)
  ) {
    stop("`start_qtr_id` must be a finite integer scalar.", call. = FALSE)
  }

  sample |>
    dplyr::mutate(lagged_qtr_id = .data$qtr_id - as.integer(lag)) |>
    dplyr::filter(.data$lagged_qtr_id >= as.integer(start_qtr_id)) |>
    dplyr::inner_join(
      dplyr::select(articles, dplyr::all_of(required_article_columns)),
      by = c("lagged_qtr_id" = "qtr_id")
    )
}

#' Restrict observations to the common cumulative-article sample
#'
#' @param sample Data frame containing transaction `qtr_id`.
#' @param start_qtr_id Integer first quarter with article-measure support.
#' @param max_lag Non-negative integer maximum lag in the comparison.
#' @return Input sample restricted to quarters supported at every compared lag.
restrict_to_common_sample <- function(sample, start_qtr_id, max_lag) {
  if (!is.data.frame(sample) || !"qtr_id" %in% names(sample)) {
    stop("`sample` must be a data frame containing `qtr_id`.", call. = FALSE)
  }
  if (
    length(start_qtr_id) != 1L ||
      !is.numeric(start_qtr_id) ||
      is.na(start_qtr_id) ||
      !is.finite(start_qtr_id) ||
      start_qtr_id != as.integer(start_qtr_id)
  ) {
    stop("`start_qtr_id` must be a finite integer scalar.", call. = FALSE)
  }
  if (
    length(max_lag) != 1L ||
      !is.numeric(max_lag) ||
      is.na(max_lag) ||
      !is.finite(max_lag) ||
      max_lag < 0 ||
      max_lag != as.integer(max_lag)
  ) {
    stop("`max_lag` must be a non-negative integer scalar.", call. = FALSE)
  }

  sample |>
    dplyr::filter(
      .data$qtr_id >= as.integer(start_qtr_id) + as.integer(max_lag)
    )
}

#' Run lightweight sanity checks for the shared lag mechanics
#'
#' @return Invisibly returns `TRUE`; aborts if a lag contract is violated.
run_news_lag_sanity_checks <- function() {
  stopifnot(
    shifted_post_indicator(7, 7, 0) == 1L,
    shifted_post_indicator(10, 7, 4) == 0L,
    shifted_post_indicator(11, 7, 4) == 1L
  )

  sample <- data.frame(
    row_id = seq_len(15L),
    qtr_id = seq_len(15L)
  )
  articles <- data.frame(
    qtr_id = seq_len(15L),
    cumulative_articles = cumsum(seq_len(15L)),
    log_cumulative_articles = log1p(cumsum(seq_len(15L)))
  )

  contemporaneous <- join_lagged_cumulative_articles(
    sample, articles, lag = 0L, start_qtr_id = 1L
  )
  direct <- dplyr::inner_join(sample, articles, by = "qtr_id")
  stopifnot(
    identical(contemporaneous$row_id, direct$row_id),
    identical(contemporaneous$qtr_id, direct$qtr_id),
    identical(
      contemporaneous$cumulative_articles,
      direct$cumulative_articles
    ),
    identical(
      contemporaneous$log_cumulative_articles,
      direct$log_cumulative_articles
    )
  )

  lagged <- join_lagged_cumulative_articles(
    sample, articles, lag = 1L, start_qtr_id = 1L
  )
  stopifnot(
    nrow(lagged) == nrow(sample) - 1L,
    min(lagged$qtr_id) == 2L,
    all(lagged$lagged_qtr_id == lagged$qtr_id - 1L)
  )

  common <- restrict_to_common_sample(
    sample, start_qtr_id = 2L, max_lag = 4L
  )
  stopifnot(
    min(common$qtr_id) == 6L,
    all(common$row_id %in% sample$row_id),
    nrow(common) < nrow(sample)
  )

  invisible(TRUE)
}
