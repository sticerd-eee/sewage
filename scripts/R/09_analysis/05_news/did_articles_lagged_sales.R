# ==============================================================================
# Lagged Cumulative Articles DiD (Intensive Margin)
# ==============================================================================
#
# Purpose: Test whether the effect of sewage spills on house prices varies with
#          cumulative news coverage at lags of up to four quarters.
#
# Author: Jacopo Olivieri
# Date: 2026-08-06
#
# Inputs:
#   - data/processed/lexis_nexis/monthly_search_hits.parquet
#   - data/processed/transactions/sales.parquet
#   - data/processed/transactions/rentals.parquet
#   - data/processed/analysis_datasets/cross_section/sales/prior_to_sale/
#   - data/processed/analysis_datasets/cross_section/rentals/prior_to_rental/
#
# Outputs:
#   - output/tables/did_articles_lagged_sales_grid.tex
#   - output/tables/did_articles_lagged_sales_effect_sizes.csv
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop(
    "Package `here` is required to run this script. ",
    "Install project dependencies first with `rv sync`.",
    call. = FALSE
  )
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "dplyr",
  "fixest",
  "here",
  "modelsummary",
  "tibble"
)

check_required_packages(REQUIRED_PACKAGES)

source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)

source(
  here::here(
    "scripts", "R", "09_analysis", "05_news",
    "extensive_margin_news_utils.R"
  ),
  local = TRUE
)
source(
  here::here(
    "scripts", "R", "09_analysis", "05_news", "news_lag_utils.R"
  ),
  local = TRUE
)
source(
  here::here(
    "scripts", "R", "09_analysis", "05_news",
    "windowed_article_effect_size_utils.R"
  ),
  local = TRUE
)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  radii = c(250L, 500L, 1000L),
  lags = c(0L, 1L, 2L, 4L),
  # 2020 Q1, the quarter that lag 4 reaches from 2021 Q1 (qtr_id 1).
  article_start_qtr_id = -3L,
  articles_path = here::here(
    "data", "processed", "lexis_nexis", "monthly_search_hits.parquet"
  ),
  sales_path = here::here("data", "processed", "transactions", "sales.parquet"),
  rental_path = here::here(
    "data", "processed", "transactions", "rentals.parquet"
  ),
  sales_cross_section_path = here::here(
    "data", "processed", "analysis_datasets", "cross_section", "sales", "prior_to_sale"
  ),
  rental_cross_section_path = here::here(
    "data", "processed", "analysis_datasets", "cross_section", "rentals", "prior_to_rental"
  ),
  output_path = here::here(
    "output", "tables", "did_articles_lagged_sales_grid.tex"
  ),
  effect_size_output_path = here::here(
    "output", "tables", "did_articles_lagged_sales_effect_sizes.csv"
  ),
  table_label = "tbl:did-articles-lagged-sales-grid"
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

load_articles <- function() {
  articles <- load_quarterly_articles_data(
    path = CONFIG$articles_path, origin = as.Date("1989-03-01")
  ) |>
    dplyr::filter(.data$qtr_id >= CONFIG$article_start_qtr_id) |>
    dplyr::select(
      "qtr_id", "cumulative_articles", "log_cumulative_articles"
    )

  cat(sprintf(
    "Loaded %d article quarters; cumulative count ranges from %d to %d.\n",
    nrow(articles), min(articles$cumulative_articles),
    max(articles$cumulative_articles)
  ))
  articles
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

# Both markets use the headline column of the main tables: property controls,
# MSOA effects, and year effects.
estimate_sales_model <- function(dat) {
  fixest::feols(
    log_price ~ spill_count_weekly_avg + log_cumulative_articles +
      spill_count_weekly_avg:log_cumulative_articles +
      property_type + old_new + duration | msoa + year,
    data = dat,
    vcov = spatial_vcov(),
    lean = TRUE
  )
}

estimate_rental_model <- function(dat) {
  fixest::feols(
    log_price ~ spill_count_weekly_avg + log_cumulative_articles +
      spill_count_weekly_avg:log_cumulative_articles +
      property_type + bedrooms + bathrooms | msoa + year,
    data = dat,
    vcov = spatial_vcov(),
    lean = TRUE
  )
}

prepare_lagged_articles <- function(base_sample, articles, market, radius, lag) {
  joined <- join_lagged_cumulative_articles(
    base_sample, articles, lag, start_qtr_id = CONFIG$article_start_qtr_id
  )
  n_supported <- sum(base_sample$qtr_id - lag >= CONFIG$article_start_qtr_id)
  log_sample_step(
    market, radius, "prior", paste("within article history at lag", lag),
    nrow(base_sample), n_supported
  )
  log_sample_step(
    market, radius, "prior", paste("article quarter joined at lag", lag),
    n_supported, nrow(joined)
  )
  sample <- dplyr::filter(joined, is.finite(.data$log_cumulative_articles))
  log_sample_step(
    market, radius, "prior", paste("log_cumulative_articles finite at lag", lag),
    nrow(joined), nrow(sample)
  )
  sample
}

estimate_sales_lag_path <- function(base_sample, articles, radius) {
  models <- vector("list", length(CONFIG$lags))
  names(models) <- paste0("lag_", CONFIG$lags)

  for (lag in CONFIG$lags) {
    dat <- prepare_lagged_articles(base_sample, articles, "sales", radius, lag)

    models[[paste0("lag_", lag)]] <- estimate_sales_model(dat)
    cat(sprintf(
      "  Sales %dm lag %2d: N = %s\n",
      radius, lag, format(nrow(dat), big.mark = ",")
    ))
  }

  models
}

estimate_rental_benchmark <- function(base_sample, articles, radius) {
  dat <- prepare_lagged_articles(base_sample, articles, "rentals", radius, lag = 0L)
  model <- estimate_rental_model(dat)
  cat(sprintf(
    "  Rentals %dm contemporaneous benchmark: N = %s\n",
    radius, format(stats::nobs(model), big.mark = ",")
  ))
  model
}


# ==============================================================================
# 4. Table and Results Export
# ==============================================================================

format_grid_cell <- function(row) {
  paste0(
    "\\shortstack{",
    sprintf("%.3f", row$estimate), significance_stars(row$p_value),
    " \\\\ ", sprintf("(%.3f)", row$std_error),
    "}"
  )
}

export_grid_table <- function(component_results) {
  cell_for <- function(market, radius, lag) {
    row <- component_results |>
      dplyr::filter(
        .data$market == .env$market,
        .data$radius == .env$radius,
        .data$lag == .env$lag
      )
    if (nrow(row) == 0L) return("--")
    stopifnot(nrow(row) == 1L)
    format_grid_cell(row)
  }

  body <- character()
  for (market in c("sales", "rentals")) {
    market_label <- if (market == "sales") "House sales" else "House rentals"
    for (radius in CONFIG$radii) {
      cells <- vapply(
        CONFIG$lags,
        function(lag) cell_for(market, radius, lag),
        FUN.VALUE = character(1)
      )
      body <- c(
        body,
        paste(c(market_label, paste0(radius, "m"), cells), collapse = " & ")
      )
    }
  }
  body <- paste0(body, " \\\\")

  notes <- paste0(
    "\\textit{Notes:} ",
    "This table is the intensive-margin extension. Cells report the coefficient ",
    "on weekly-average spill count $\\times$ log cumulative articles. ",
    spatial_se_note(),
    " Log cumulative articles count UK LexisNexis sewage coverage from March ",
    "1989 to the end of the quarter before the transaction quarter, shifted back ",
    "by $L$ quarters. The sample covers 2021--2024 for sales at every lag and ",
    "2021--2023 for rentals, which are contemporaneous benchmarks only. All ",
    "models include property controls, MSOA fixed effects, year fixed effects, and the ",
    "article-measure main effect where the time effects do not absorb it. Exposure is ",
    "missing and observations are excluded when annual returns are reported NA ",
    "and later absent. *** $p<0.01$, ** $p<0.05$, * $p<0.1$."
  )

  latex <- c(
    "\\begin{table}[H]",
    "\\centering",
    "\\caption{Lagged Cumulative Articles and Property Values: Intensive-Margin Extension}",
    paste0("\\label{", CONFIG$table_label, "}"),
    "\\begin{tabular}{llcccc}",
    "\\toprule",
    "Market & Radius & Lag 0 & Lag 1 & Lag 2 & Lag 4 \\\\ ",
    "\\midrule",
    body[1:3],
    "\\addlinespace",
    body[4:6],
    "\\bottomrule",
    "\\end{tabular}",
    "\\par\\medskip",
    "\\begin{minipage}{0.97\\linewidth}",
    "\\footnotesize",
    notes,
    "\\end{minipage}",
    "\\end{table}"
  )

  dir.create(dirname(CONFIG$output_path), recursive = TRUE, showWarnings = FALSE)
  writeLines(latex, CONFIG$output_path)
  cat(sprintf("Grid table exported to: %s\n", CONFIG$output_path))
  invisible(CONFIG$output_path)
}


# ==============================================================================
# 5. Execution
# ==============================================================================

main <- function() {
  articles <- load_articles()
  transactions <- load_intensive_transactions(
    sales_path = CONFIG$sales_path,
    rental_path = CONFIG$rental_path
  )
  results_by_radius <- vector("list", length(CONFIG$radii))
  names(results_by_radius) <- paste0(CONFIG$radii, "m")

  for (radius in CONFIG$radii) {
    cat(sprintf("\n================ Radius: %dm ================\n", radius))

    # Build each radius's sample once and reuse the sales one at every lag.
    sales_base <- prepare_intensive_sales_base(
      radius,
      transactions$sales,
      cross_section_path = CONFIG$sales_cross_section_path
    )
    rental_base <- prepare_intensive_rental_base(
      radius,
      transactions$rentals,
      cross_section_path = CONFIG$rental_cross_section_path
    )
    results_by_radius[[paste0(radius, "m")]] <- list(
      sales_models = estimate_sales_lag_path(sales_base, articles, radius),
      rental_model = estimate_rental_benchmark(rental_base, articles, radius)
    )
  }

  component_results <- build_intensive_lag_results(
    results_by_radius,
    radii = CONFIG$radii,
    lags = CONFIG$lags,
    term = "spill_count_weekly_avg:log_cumulative_articles",
    measure = "articles"
  )
  export_grid_table(component_results)
  export_lag_results(component_results, CONFIG$effect_size_output_path)

  cat("\nScript completed successfully.\n")
  invisible(list(
    results_by_radius = results_by_radius,
    component_results = component_results,
    table_path = CONFIG$output_path,
    effect_size_path = CONFIG$effect_size_output_path
  ))
}

if (sys.nframe() == 0L) {
  main()
}
