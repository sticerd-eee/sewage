# ==============================================================================
# Intensive-Margin Public Attention by Salience Group
# ==============================================================================
#
# Purpose: Estimate whether public attention changes the capitalization of
#          sewage spill exposure into property values near bathing water,
#          coastal, and inland overflows.
#
# Author: Jacopo Olivieri
# Date: 2026-09-03
#
# Inputs:
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/cross_section/sales/prior_to_sale/
#   - data/processed/cross_section/rentals/prior_to_rental/
#   - data/processed/site_characteristics/site_group_characteristics.parquet
#   - data/processed/spill_house_lookup.parquet
#   - data/processed/zoopla/spill_rental_lookup.parquet
#   - data/processed/lexis_nexis/monthly_search_hits.parquet
#
# Outputs:
#   - output/tables/did_{articles,trends}_prior_salience_groups.tex
#   - output/regs/did_{articles,trends}_prior_salience_groups.rds
#   - output/logs/did_{articles,trends}_prior_salience_groups_{results,cell_counts}.csv
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.",
       call. = FALSE)
}
source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
REQUIRED_PACKAGES <- c("arrow", "dplyr", "fixest", "forcats", "here", "modelsummary", "tibble")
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
  radius = 1000L,
  coast_rule_m = 2000L,
  groups = c("bathing", "coastal", "inland")
)

MEASURES <- list(
  articles = list(
    output_prefix = "did_articles_prior_salience_groups",
    title = "Intensive-Margin Cumulative Articles by Salience Group",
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
    output_prefix = "did_trends_prior_salience_groups",
    title = "Intensive-Margin Post August 2022 by Salience Group",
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
    id = "house_id",
    transactions = here::here("data", "processed", "house_price.parquet"),
    lookup = here::here("data", "processed", "spill_house_lookup.parquet"),
    exposure = here::here("data", "processed", "cross_section", "sales", "prior_to_sale")
  ),
  rentals = list(
    id = "rental_id",
    transactions = here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
    lookup = here::here("data", "processed", "zoopla", "spill_rental_lookup.parquet"),
    exposure = here::here("data", "processed", "cross_section", "rentals", "prior_to_rental")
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

prepare_salience_intensive <- function(transactions, exposure, attention_data, market, measure) {
  id_col <- if (market == "sales") "house_id" else "rental_id"
  price_col <- if (market == "sales") "price" else "listing_price"
  # Rentals end in December 2023 because no 2024 rental data are available.
  end_month <- if (market == "sales") 48L else 36L
  controls <- if (market == "sales") c("property_type", "old_new", "duration") else
    c("property_type", "bedrooms", "bathrooms")
  factors <- if (market == "sales") controls else "property_type"
  transactions <- transactions |>
    dplyr::select(dplyr::all_of(c(
      id_col, price_col, "region", "month_id", "qtr_id", "lsoa", "msoa", "latitude", "longitude", controls
    ))) |>
    dplyr::mutate(dplyr::across(dplyr::all_of(factors), forcats::as_factor))
  exposure |>
    dplyr::filter(.data$radius == CONFIG$radius, .data$n_spill_sites > 0L) |>
    dplyr::select(dplyr::all_of(c(id_col, "spill_count_weekly_avg"))) |>
    dplyr::collect() |>
    dplyr::inner_join(transactions, by = id_col, relationship = "one-to-one") |>
    dplyr::inner_join(attention_data, by = "qtr_id", relationship = "many-to-one") |>
    dplyr::mutate(log_price = log(.data[[price_col]])) |>
    dplyr::filter(
      .data$month_id >= 1L, .data$month_id <= .env$end_month,
      # Exposure is NA when any nearby Site Group has unknown spill evidence.
      !is.na(.data$spill_count_weekly_avg), is.finite(.data[[measure$attention]]),
      is.finite(.data$log_price),
      dplyr::if_all(dplyr::all_of(c("lsoa", "qtr_id", "latitude", "longitude", controls)),
                    ~ !is.na(.x))
    ) |>
    add_calendar_quarter() |>
    dplyr::mutate(
      msoa = forcats::fct_drop(forcats::as_factor(.data$msoa)),
      dplyr::across(dplyr::all_of(factors), forcats::fct_drop)
    )
}

prepare_analysis_data <- function(market, measure, attention_data, characteristics) {
  spec <- MARKETS[[market]]
  data <- prepare_salience_intensive(
    arrow::read_parquet(spec$transactions), arrow::open_dataset(spec$exposure),
    attention_data, market, measure
  )
  nearest <- nearest_salience_sites(
    arrow::open_dataset(spec$lookup), characteristics, spec$id
  )
  data |>
    dplyr::left_join(dplyr::select(nearest, -"min_distance"), by = spec$id,
                     relationship = "many-to-one") |>
    classify_salience_groups(CONFIG$coast_rule_m)
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

fit_salience_intensive <- function(data, market, measure) {
  controls <- if (market == "sales") "property_type + old_new + duration" else
    "property_type + bedrooms + bathrooms"
  terms <- c("spill_count_weekly_avg", paste0("spill_count_weekly_avg:", measure$attention))
  formula <- spec_formulas(
    "log_price", paste(c(terms, measure$attention), collapse = " + "), controls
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
    fit_salience_intensive(sample, market, measure)
  })
  names(models) <- CONFIG$groups
  counts$nobs <- vapply(models, stats::nobs, numeric(1))
  counts$n_removed_by_estimator <- counts$n_estimation - counts$nobs
  results <- dplyr::bind_rows(lapply(names(models), function(group) {
    salience_group_results(models[[group]]) |>
      dplyr::filter(.data$term %in% c(
        "spill_count_weekly_avg", paste0("spill_count_weekly_avg:", measure$attention),
        measure$attention
      )) |>
      dplyr::mutate(market = .env$market, group = .env$group, .before = 1L)
  }))
  list(models = models, counts = counts, results = results)
}


# ==============================================================================
# 4. Table and Model Export
# ==============================================================================

export_table <- function(result, measure) {
  coefficient_map <- c(spill_count_weekly_avg = "Spills per week (avg.)")
  coefficient_map[paste0("spill_count_weekly_avg:", measure$attention)] <- paste0(
    "{Spills per week (avg.) \\\\ $\\times$ ", measure$attention_label, "}"
  )
  coefficient_map[measure$attention] <- measure$attention_label
  notes <- paste0(
    "This table presents hedonic estimates of the relationship between sewage spill exposure, ",
    "public attention, and property values, estimated separately within each salience group. ",
    "The sample includes all properties within ", CONFIG$radius, "m of a storm overflow in England, excluding ",
    "Greater London, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are ",
    "available). Properties are excluded where any overflow within the radius has an ",
    "incomplete spill record over the exposure window, since measured spill exposure would ",
    "otherwise be understated. ",
    salience_group_notes(CONFIG$coast_rule_m),
    "The dependent variable is the log transaction price for sales or the log weekly ",
    "asking rent for rentals. ",
    "Spill exposure is measured as the average number of spill events per week (12/24 count) ",
    "recorded across all overflows within ", CONFIG$radius, "m from January 2021 to the transaction date. ",
    measure$attention_note,
    "Property controls include type (flat, semi-detached, terraced, other), new build status, ",
    "and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, ",
    "and bathrooms for rentals. ",
    spatial_se_note(), " ",
    "Each column reports a separate regression; differences between groups are not tested. ",
    "*** $p<0.01$, ** $p<0.05$, * $p<0.1$."
  )
  export_salience_group_table(
    result$models, coefficient_map, measure$title, notes,
    here::here("output", "tables", paste0(measure$output_prefix, ".tex"))
  )
}

# Configuration saved with the results, without the table text.
saved_config <- function(measure) {
  table_text <- c("attention_label", "attention_note")
  c(CONFIG[c("radius", "coast_rule_m")], measure[setdiff(names(measure), table_text)], CONFIG["groups"])
}


# ==============================================================================
# 5. Execution
# ==============================================================================

run_measure <- function(measure) {
  cat("\n", measure$title, "\n", sep = "")
  attention_data <- load_attention(measure)
  characteristics <- arrow::read_parquet(here::here(
    "data", "processed", "site_characteristics", "site_group_characteristics.parquet"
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
