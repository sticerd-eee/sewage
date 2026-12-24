# ==============================================================================
# Lagged Google Trends Peak DiD (Intensive Margin)
# ==============================================================================
#
# Purpose: Test whether the effect of sewage spills on house prices changes after
#          the August 2022 peak in public attention at lags of up to four
#          quarters.
#
# Author: Jacopo Olivieri
# Date: 2026-08-06
#
# Inputs:
#   - data/raw/google_trends/google_trends_uk.xlsx
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/cross_section/sales/prior_to_sale/
#   - data/processed/cross_section/rentals/prior_to_rental/
#
# Outputs:
#   - output/tables/did_trends_lagged_sales_grid.tex
#   - output/tables/did_trends_lagged_sales_effect_sizes.csv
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
  "forcats",
  "here",
  "modelsummary",
  "readxl",
  "tibble"
)

check_required_packages(REQUIRED_PACKAGES)

source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)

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
  analysis_start_month_id = 1L,
  sales_end_month_id = 48L,
  # December 2023, because no 2024 rental data are available.
  rental_end_month_id = 36L,
  base_year = 2021L,
  google_trends_sheet = "united_kingdom",
  google_trends_path = here::here(
    "data", "raw", "google_trends", "google_trends_uk.xlsx"
  ),
  sales_path = here::here("data", "processed", "house_price.parquet"),
  rental_path = here::here(
    "data", "processed", "zoopla", "zoopla_rentals.parquet"
  ),
  sales_cross_section_path = here::here(
    "data", "processed", "cross_section", "sales", "prior_to_sale"
  ),
  rental_cross_section_path = here::here(
    "data", "processed", "cross_section", "rentals", "prior_to_rental"
  ),
  output_path = here::here(
    "output", "tables", "did_trends_lagged_sales_grid.tex"
  ),
  effect_size_output_path = here::here(
    "output", "tables", "did_trends_lagged_sales_effect_sizes.csv"
  ),
  table_label = "tbl:did-trends-lagged-sales-grid"
)


# ==============================================================================
# 2. Estimation
# ==============================================================================

# Both markets use the headline column of the main tables: property controls,
# MSOA effects, and year effects.
estimate_sales_lag_path <- function(base_sample, peak_qtr_id, radius) {
  models <- vector("list", length(CONFIG$lags))
  names(models) <- paste0("lag_", CONFIG$lags)

  for (lag in CONFIG$lags) {
    dat <- base_sample |>
      dplyr::mutate(
        post = shifted_post_indicator(.data$qtr_id, peak_qtr_id, lag)
      )

    post_start <- peak_qtr_id + lag
    # When Post starts in the first quarter of a year, it is constant within
    # each year. The year effects absorb its main effect, so the formula omits
    # it.
    post_term <- if ((post_start - 1L) %% 4L == 0L) "" else "post + "
    models[[paste0("lag_", lag)]] <- fixest::feols(
      stats::as.formula(paste0(
        "log_price ~ spill_count_weekly_avg + ", post_term,
        "spill_count_weekly_avg:post + property_type + old_new + duration | msoa + year"
      )),
      data = dat,
      vcov = spatial_vcov(),
      lean = TRUE
    )

    cat(sprintf(
      "  Sales %dm lag %2d: post starts at qtr_id %d, N = %s\n",
      radius, lag, post_start, format(nrow(dat), big.mark = ",")
    ))
  }

  models
}

estimate_rental_benchmark <- function(base_sample, peak_qtr_id, radius) {
  dat <- base_sample |>
    dplyr::mutate(
      post = shifted_post_indicator(.data$qtr_id, peak_qtr_id, lag = 0L)
    )

  model <- fixest::feols(
    log_price ~ spill_count_weekly_avg + post + spill_count_weekly_avg:post +
      property_type + bedrooms + bathrooms | msoa + year,
    data = dat,
    vcov = spatial_vcov(),
    lean = TRUE
  )

  cat(sprintf(
    "  Rentals %dm contemporaneous benchmark: post starts at qtr_id %d, N = %s\n",
    radius, peak_qtr_id, format(nrow(dat), big.mark = ",")
  ))
  model
}


# ==============================================================================
# 3. Table and Results Export
# ==============================================================================

format_grid_cell <- function(row) {
  paste0(
    "\\shortstack{",
    sprintf("%.3f", row$estimate), significance_stars(row$p_value),
    " \\\\ ", sprintf("(%.3f)", row$std_error),
    "}"
  )
}

export_grid_table <- function(component_results, peak_info) {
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
    "on weekly-average spill count $\\times$ Post. ",
    spatial_se_note(),
    " Post begins in the quarter containing the Google Trends peak in ",
    peak_info$peak_date,
    " (2022 Q3); sales lag $L$ shifts that threshold forward by $L$ quarters. Models use ",
    "2021 Q1--2024 Q4 for sales and 2021 Q1--2023 Q4 for ",
    "rentals, include property controls, MSOA fixed ",
    "effects, year fixed effects, and the Post main effect where the time effects ",
    "do not absorb it. Lag 4 has six sales post quarters. Rentals are contemporaneous ",
    "benchmarks only. Exposure is missing and observations are excluded when annual returns ",
    "are reported NA and later absent. *** $p<0.01$, ** $p<0.05$, * $p<0.1$."
  )

  latex <- c(
    "\\begin{table}[H]",
    "\\centering",
    "\\caption{Lagged Public Attention and Property Values: Intensive-Margin Extension}",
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
# 4. Execution
# ==============================================================================

main <- function() {
  peak_info <- load_google_trends_peak(
    path = CONFIG$google_trends_path,
    sheet = CONFIG$google_trends_sheet,
    base_year = CONFIG$base_year
  )
  # The table note names 2022 Q3 and counts the post quarters at lag 4.
  stopifnot(peak_info$peak_qtr_id == 7L)
  cat(sprintf(
    "Google Trends peak: %s (month_id = %d, qtr_id = %d)\n",
    peak_info$peak_date, peak_info$peak_month_id, peak_info$peak_qtr_id
  ))

  transactions <- load_intensive_transactions(
    sales_path = CONFIG$sales_path,
    rental_path = CONFIG$rental_path,
    start_month_id = CONFIG$analysis_start_month_id,
    sales_end_month_id = CONFIG$sales_end_month_id,
    rental_end_month_id = CONFIG$rental_end_month_id,
    base_year = CONFIG$base_year
  )
  results_by_radius <- vector("list", length(CONFIG$radii))
  names(results_by_radius) <- paste0(CONFIG$radii, "m")

  for (radius in CONFIG$radii) {
    cat(sprintf("\n================ Radius: %dm ================\n", radius))

    # Build each radius's sample once and reuse the sales one at every lag.
    sales_base <- prepare_intensive_sales_base(
      radius,
      transactions$sales,
      cross_section_path = CONFIG$sales_cross_section_path,
      start_month_id = CONFIG$analysis_start_month_id,
      end_month_id = CONFIG$sales_end_month_id,
      drop_missing_msoa = TRUE
    )
    rental_base <- prepare_intensive_rental_base(
      radius,
      transactions$rentals,
      cross_section_path = CONFIG$rental_cross_section_path,
      start_month_id = CONFIG$analysis_start_month_id,
      end_month_id = CONFIG$rental_end_month_id,
      drop_missing_msoa = TRUE
    )
    results_by_radius[[paste0(radius, "m")]] <- list(
      sales_models = estimate_sales_lag_path(
        sales_base, peak_info$peak_qtr_id, radius
      ),
      rental_model = estimate_rental_benchmark(
        rental_base, peak_info$peak_qtr_id, radius
      )
    )
  }

  component_results <- build_intensive_lag_results(
    results_by_radius,
    radii = CONFIG$radii,
    lags = CONFIG$lags,
    term = "spill_count_weekly_avg:post",
    measure = "post"
  )
  export_grid_table(component_results, peak_info)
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
