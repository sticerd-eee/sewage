# ==============================================================================
# Windowed Article Analysis Specification Catalog
# ==============================================================================

windowed_article_salience_cols <- c(
  Cumulative = "log_cumulative_articles",
  `3m` = "log_articles_3m",
  `6m` = "log_articles_6m",
  `12m` = "log_articles_12m"
)

windowed_article_measure_slugs <- c(
  Cumulative = "cumulative",
  `3m` = "3m",
  `6m` = "6m",
  `12m` = "12m"
)

windowed_article_quarterly_windows <- c(1L, 2L, 4L)

windowed_article_quarterly_salience_cols <- c(
  Cumulative = "log_cumulative_articles",
  `1q` = "log_articles_1q",
  `2q` = "log_articles_2q",
  `4q` = "log_articles_4q"
)

windowed_article_quarterly_measure_slugs <- c(
  Cumulative = "cumulative",
  `1q` = "1q",
  `2q` = "2q",
  `4q` = "4q"
)

windowed_article_intensive_radii <- c(
  `250m` = 250L,
  `500m` = 500L,
  `1000m` = 1000L
)

windowed_article_extensive_comparisons <- list(
  `250 vs 250-1000` = list(
    comparison_id = "250_vs_250_1000",
    comparison_label = "0-250m vs 250-1000m",
    near_min = 0L,
    near_max = 250L,
    far_min = 250L,
    far_max = 1000L
  ),
  `250 vs 500-1000` = list(
    comparison_id = "250_vs_500_1000",
    comparison_label = "0-250m vs 500-1000m",
    near_min = 0L,
    near_max = 250L,
    far_min = 500L,
    far_max = 1000L
  ),
  `500 vs 500-2000` = list(
    comparison_id = "500_vs_500_2000",
    comparison_label = "0-500m vs 500-2000m",
    near_min = 0L,
    near_max = 500L,
    far_min = 500L,
    far_max = 2000L
  ),
  `500 vs 1000-2000` = list(
    comparison_id = "500_vs_1000_2000",
    comparison_label = "0-500m vs 1000-2000m",
    near_min = 0L,
    near_max = 500L,
    far_min = 1000L,
    far_max = 2000L
  ),
  `1000 vs 1000-2000` = list(
    comparison_id = "1000_vs_1000_2000",
    comparison_label = "0-1000m vs 1000-2000m",
    near_min = 0L,
    near_max = 1000L,
    far_min = 1000L,
    far_max = 2000L
  )
)
