# ==============================================================================
# Extensive-Margin Public Attention by Salience Group
# ==============================================================================
#
# Purpose: Estimate whether public attention changes the price gap between
#          properties nearer to versus farther from bathing water, coastal, and
#          inland overflows.
#
# Author: Jacopo Olivieri
# Date: 2026-09-02
#
# Inputs:
#   - data/processed/transactions/sales.parquet
#   - data/processed/transactions/rentals.parquet
#   - data/processed/sites/site_group_characteristics.parquet
#   - data/processed/proximity/sales_site_group_pairs_within_10km.parquet
#   - data/processed/proximity/rentals_site_group_pairs_within_10km.parquet
#   - data/processed/lexis_nexis/monthly_search_hits.parquet
#
# Outputs:
#   - output/tables/did_{articles,trends}_prior_extensive_salience_groups.tex
#   - output/regs/did_{articles,trends}_prior_extensive_salience_groups.rds
#   - output/logs/did_{articles,trends}_prior_extensive_salience_groups_{results,cell_counts}.csv
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.",
       call. = FALSE)
}
source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
REQUIRED_PACKAGES <- c("arrow", "dplyr", "fixest", "forcats", "here", "modelsummary", "rio", "tibble")
check_required_packages(REQUIRED_PACKAGES)
source(here::here("scripts", "R", "utils", "salience_group_utils.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news",
                  "extensive_margin_news_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  coast_rule_m = 2000L,
  comparison = list(
    comparison_id = "1000_vs_1000_2000", comparison_label = "0-1000m vs 1000-2000m",
    near_min = 0L, near_max = 1000L, far_min = 1000L, far_max = 2000L
  ),
  groups = c("bathing", "coastal", "inland")
)

MEASURES <- list(
  articles = list(
    output_prefix = "did_articles_prior_extensive_salience_groups",
    title = "Extensive-Margin Cumulative Articles by Salience Group",
    attention = "log_cumulative_articles",
    articles_path = here::here("data", "processed", "lexis_nexis", "monthly_search_hits.parquet"),
    attention_label = "$\\log (\\text{Articles})$",
    attention_note = paste0(
      "$\\\\log (\\\\text{Articles})$ is the natural logarithm of cumulative UK news coverage ",
      "of sewage spills from LexisNexis from March 1989 through the end of the quarter ",
      "before the transaction quarter. "
    )
  ),
  trends = list(
    output_prefix = "did_trends_prior_extensive_salience_groups",
    title = "Extensive-Margin Post August 2022 by Salience Group",
    attention = "post",
    post_qtr_id = 7L,
    attention_label = "Post",
    attention_note = paste0(
      "Post is an indicator equal to one for transactions occurring in or after 2022 Q3, ",
      "the quarter containing August 2022, the peak month for Google Trends searches and ",
      "news coverage of sewage spills. "
    )
  )
)

MARKETS <- list(
  sales = list(
    id = "house_id", price = "price", end_month_id = 48L,
    controls = c("property_type", "old_new", "duration"),
    transactions = here::here("data", "processed", "transactions", "sales.parquet"),
    lookup = here::here("data", "processed", "proximity", "sales_site_group_pairs_within_10km.parquet")
  ),
  rentals = list(
    # December 2023, because no 2024 rental data are available.
    id = "rental_id", price = "listing_price", end_month_id = 36L,
    controls = c("property_type", "bedrooms", "bathrooms"),
    transactions = here::here("data", "processed", "transactions", "rentals.parquet"),
    lookup = here::here("data", "processed", "proximity", "rentals_site_group_pairs_within_10km.parquet")
  )
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

load_attention <- function(measure) {
  if (measure$attention == "post") {
    # Post starts in 2022 Q3, the quarter of the August 2022 Google Trends peak.
    return(tibble::tibble(qtr_id = 1:16, post = as.integer(qtr_id >= measure$post_qtr_id)))
  }
  load_quarterly_articles_data(
    measure$articles_path, origin = as.Date("1989-03-01")
  ) |>
    dplyr::select("qtr_id", "log_cumulative_articles")
}

prepare_analysis_data <- function(market, measure, attention_data, characteristics) {
  spec <- MARKETS[[market]]
  transactions <- if (market == "sales") load_sales_transactions(spec$transactions) else
    load_rental_transactions(spec$transactions)
  transactions <- transactions |>
    dplyr::select(dplyr::all_of(c(
      spec$id, spec$price, "region", "month_id", "qtr_id", "lsoa", "msoa", "latitude", "longitude",
      spec$controls
    ))) |>
    dplyr::filter(.data$month_id >= 1L, .data$month_id <= spec$end_month_id)
  nearest <- nearest_salience_sites(
    arrow::open_dataset(spec$lookup), characteristics, spec$id
  )
  data <- build_extensive_margin_sample(transactions, nearest, spec$id, CONFIG$comparison) |>
    dplyr::inner_join(attention_data, by = "qtr_id", relationship = "many-to-one") |>
    add_calendar_quarter() |>
    dplyr::mutate(log_price = log(.data[[spec$price]]), trend = (.data$qtr_id - 1) / 4) |>
    dplyr::filter(
      is.finite(.data$log_price), is.finite(.data[[measure$attention]]),
      dplyr::if_all(dplyr::all_of(c(
        "lsoa", "month_id", "latitude", "longitude", spec$controls
      )), ~ !is.na(.x))
    )
  data <- if (market == "sales") standardise_sales_estimation_data(data) else
    standardise_rental_estimation_data(data)
  classify_salience_groups(data, CONFIG$coast_rule_m)
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

fit_salience_extensive <- function(data, market, measure) {
  controls <- if (market == "sales") "property_type + old_new + duration" else
    "property_type + bedrooms + bathrooms"
  formula <- spec_formulas(
    "log_price",
    paste0("near_bin + ", measure$attention, " + near_bin:", measure$attention, " + near_bin:trend"),
    controls, year_trend = TRUE
  )[[HEADLINE_COLUMN]]
  fixest::feols(formula, data = data, vcov = spatial_vcov(), lean = TRUE)
}

estimate_groups <- function(data, market, measure) {
  counts <- audit_salience_groups(data, market)
  masks <- salience_group_masks(data)
  models <- lapply(CONFIG$groups, function(group) {
    # Greater London is excluded because the coast distance follows the tidal
    # Mean High Water line, which counts the Thames through London as coast.
    sample <- data[masks[[group]] & !data$london, ]
    cat(sprintf("  %s / %s: %s observations before estimator removals\n",
                market, group, format(nrow(sample), big.mark = ",")))
    fit_salience_extensive(sample, market, measure)
  })
  names(models) <- CONFIG$groups
  counts$nobs <- vapply(models, stats::nobs, numeric(1))
  counts$n_removed_by_estimator <- counts$n_estimation - counts$nobs
  results <- dplyr::bind_rows(lapply(names(models), function(group) {
    salience_group_results(models[[group]]) |>
      dplyr::filter(.data$term %in% c(
        "near_bin", paste0("near_bin:", measure$attention), "near_bin:trend", measure$attention
      )) |>
      dplyr::mutate(market = .env$market, group = .env$group, .before = 1L)
  }))
  list(models = models, counts = counts, results = results)
}


# ==============================================================================
# 4. Table and Model Export
# ==============================================================================

export_table <- function(result, measure) {
  coefficient_map <- c(near_bin = "Near bin")
  coefficient_map[paste0("near_bin:", measure$attention)] <- paste0(
    "{Near bin \\\\ $\\times$ ", measure$attention_label, "}"
  )
  coefficient_map["near_bin:trend"] <- "{Near bin \\\\ $\\times$ trend}"
  coefficient_map[measure$attention] <- measure$attention_label
  comparison <- validate_comparison_config(CONFIG$comparison, allow_adjacent = TRUE)
  notes <- paste0(
    "This table presents hedonic estimates of the relationship between proximity to sewage ",
    "overflows, public attention, and property values, estimated separately within each ",
    "salience group. The sample includes properties whose nearest mapped overflow lies either ",
    "within ", comparison$near_band_label, " (near bin) or ", comparison$far_band_label,
    " (far bin), excluding Greater London. The sample ",
    "covers 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental ",
    "data are available). Treatment is proximity to a mapped overflow rather than measured spill ",
    "activity, so annual reporting gaps do not affect treatment classification. ",
    salience_group_notes(CONFIG$coast_rule_m),
    "The dependent variable is the log transaction price for sales or the log weekly ",
    "asking rent for rentals. ",
    "Near bin is an indicator equal to one for properties in the ", comparison$near_band_label,
    " band and zero for properties in the ", comparison$far_band_label, " band. ",
    measure$attention_note,
    "Property controls include type (flat, semi-detached, terraced, other), new build status, ",
    "and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, ",
    "and bathrooms for rentals. ",
    spec_trend_note(), " ", near_trend_note(), " ",
    spatial_se_note(), " ",
    "Each column reports a separate regression; differences between groups are not tested. ",
    "*** $p<0.01$, ** $p<0.05$, * $p<0.1$."
  )
  export_salience_group_table(
    result$models, coefficient_map, measure$title, notes,
    here::here("output", "tables", paste0(measure$output_prefix, ".tex")),
    linear_trend = TRUE
  )
}

# Configuration saved with the results, without the table text.
saved_config <- function(measure) {
  table_text <- c("attention_label", "attention_note")
  c(CONFIG["coast_rule_m"], measure[setdiff(names(measure), table_text)], CONFIG[c("comparison", "groups")])
}


# ==============================================================================
# 5. Execution
# ==============================================================================

run_measure <- function(measure) {
  cat("\n", measure$title, "\n", sep = "")
  attention_data <- load_attention(measure)
  characteristics <- arrow::read_parquet(here::here(
    "data", "processed", "sites", "site_group_characteristics.parquet"
  ))
  output <- lapply(names(MARKETS), function(market) {
    data <- prepare_analysis_data(market, measure, attention_data, characteristics)
    estimate_groups(data, market, measure)
  })
  names(output) <- names(MARKETS)
  result <- list(
    models = lapply(output, function(x) x$models),
    counts = dplyr::bind_rows(lapply(output, function(x) x$counts)),
    results = dplyr::bind_rows(lapply(output, function(x) x$results)),
    settings = list(config = saved_config(measure), london = "excluded", groups_overlap = TRUE,
                    created_at = Sys.time(), r_version = R.version.string)
  )
  export_table(result, measure)
  export_results(result, measure$output_prefix)
}

main <- function() {
  results <- lapply(MEASURES, function(measure) {
    result <- run_measure(measure)
    invisible(gc())
    result
  })
  invisible(results)
}

if (sys.nframe() == 0L) {
  main()
}
