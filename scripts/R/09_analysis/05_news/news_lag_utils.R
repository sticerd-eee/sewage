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
