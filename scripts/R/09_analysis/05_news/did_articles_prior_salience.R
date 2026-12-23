# ==============================================================================
# Intensive-Margin Cumulative Articles by Salience Group
# ==============================================================================
#
# Purpose: Estimate the selected paper specification for All Bathing, All Coastal,
#          and All Inland, separately for sales and rentals. These groups overlap.
#
# Inputs:
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/cross_section/{sales,rentals}/prior_to_{sale,rental}/
#   - data/processed/site_characteristics/site_group_characteristics.parquet
#   - data/processed/spill_house_lookup.parquet
#   - data/processed/zoopla/spill_rental_lookup.parquet
#   - data/processed/lexis_nexis/monthly_search_hits.parquet
#
# Outputs:
#   - output/tables/did_articles_prior_salience_groups.tex
#   - output/regs/did_articles_prior_salience_groups.rds
#   - output/logs/did_articles_prior_salience_groups_{results,cell_counts}.csv
#
# Run from the repository root with Rscript in the rv environment (R 4.6.0).
# Full exploration: docs/reports/2026-09-03-003-heterogeneity-by-salience-report.qmd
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
  output_prefix = "did_articles_prior_salience_groups",
  title = "Intensive-Margin Cumulative Articles by Salience Group",
  attention = "log_cumulative_articles",
  articles_path = here::here("data", "processed", "lexis_nexis", "monthly_search_hits.parquet"),
  groups = c("bathing", "coastal", "inland")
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

load_attention <- function() {
  load_quarterly_articles_data(
    CONFIG$articles_path, origin = as.Date("1989-03-01")
  ) |>
    dplyr::select("qtr_id", "log_cumulative_articles")
}

prepare_salience_intensive <- function(
  transactions, exposure, attention_data, market = c("sales", "rentals"),
  attention = c("post", "log_cumulative_articles")
) {
  market <- match.arg(market)
  attention <- match.arg(attention)
  id_col <- if (market == "sales") "house_id" else "rental_id"
  price_col <- if (market == "sales") "price" else "listing_price"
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
      !is.na(.data$spill_count_weekly_avg), is.finite(.data[[attention]]),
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

prepare_analysis_data <- function(market, attention_data, characteristics) {
  spec <- MARKETS[[market]]
  data <- prepare_salience_intensive(
    arrow::read_parquet(spec$transactions), arrow::open_dataset(spec$exposure),
    attention_data, market, CONFIG$attention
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

fit_salience_intensive <- function(
  data, market = c("sales", "rentals"),
  attention = c("post", "log_cumulative_articles")
) {
  market <- match.arg(market)
  attention <- match.arg(attention)
  controls <- if (market == "sales") "property_type + old_new + duration" else
    "property_type + bedrooms + bathrooms"
  terms <- c("spill_count_weekly_avg", paste0("spill_count_weekly_avg:", attention))
  formula <- spec_formulas(
    "log_price", paste(c(terms, attention), collapse = " + "), controls
  )[[HEADLINE_COLUMN]]
  model <- fixest::feols(formula, data = data, vcov = spatial_vcov(), lean = TRUE)
  if (any(!is.finite(stats::coef(model)[terms])) || any(!is.finite(fixest::se(model)[terms]))) {
    stop("Unidentified spill/attention effect: ", market, " / ", attention, call. = FALSE)
  }
  model
}

estimate_groups <- function(data, market) {
  counts <- audit_salience_groups(data, market)
  masks <- salience_group_masks(data)
  models <- lapply(CONFIG$groups, function(group) {
    sample <- data[masks[[group]] & !data$london, ]
    cat(sprintf("  %s / %s: %s observations before estimator removals\n",
                market, group, format(nrow(sample), big.mark = ",")))
    fit_salience_intensive(sample, market, CONFIG$attention)
  })
  names(models) <- CONFIG$groups
  counts$nobs <- vapply(models, stats::nobs, numeric(1))
  counts$n_removed_by_estimator <- counts$n_estimation - counts$nobs
  results <- dplyr::bind_rows(lapply(names(models), function(group) {
    salience_group_results(models[[group]]) |>
      dplyr::filter(.data$term %in% c(
        "spill_count_weekly_avg", paste0("spill_count_weekly_avg:", CONFIG$attention),
        CONFIG$attention
      )) |>
      dplyr::mutate(market = .env$market, group = .env$group, .before = 1L)
  }))
  list(models = models, counts = counts, results = results)
}


# ==============================================================================
# 4. Table and Model Export
# ==============================================================================

export_table <- function(result) {
  coefficient_map <- c(spill_count_weekly_avg = "Spills per week (avg.)")
  coefficient_map[paste0("spill_count_weekly_avg:", CONFIG$attention)] <- "{Spills per week (avg.) \\\\ $\\times$ $\\log (\\text{Articles})$}"
  coefficient_map[CONFIG$attention] <- "$\\log (\\text{Articles})$"
  notes <- paste0(
    "This table presents hedonic estimates of the relationship between sewage spill exposure, ",
    "public attention, and property values, estimated separately within each salience group. ",
    "The sample includes all properties within ", CONFIG$radius, "m of a storm overflow in England, excluding ",
    "Greater London, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are ",
    "available). Properties are excluded where any overflow within the radius has an ",
    "incomplete spill record over the exposure window, since measured spill exposure would ",
    "otherwise be understated. ",
    salience_group_notes("nearest", CONFIG$coast_rule_m),
    "The dependent variable is the log transaction price for sales or the log weekly ",
    "asking rent for rentals. ",
    "Spill exposure is measured as the average number of spill events per week (12/24 count) ",
    "recorded across all overflows within ", CONFIG$radius, "m from January 2021 to the transaction date. ",
    "$\\\\log (\\\\text{Articles})$ is the natural logarithm of cumulative UK news coverage ",
    "of sewage spills from LexisNexis from March 1989 through the end of the quarter ",
    "before the transaction quarter. ",
    "Property controls include type (flat, semi-detached, terraced, other), new build status, ",
    "and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, ",
    "and bathrooms for rentals. ",
    spatial_se_note(), " ",
    "Each column reports a separate regression; differences between groups are not tested. ",
    "*** $p<0.01$, ** $p<0.05$, * $p<0.1$."
  )
  export_salience_group_table(
    result$models, coefficient_map, CONFIG$title, notes,
    here::here("output", "tables", paste0(CONFIG$output_prefix, ".tex"))
  )
}

export_results <- function(result) {
  export_table(result)
  for (folder in c("regs", "logs")) {
    dir.create(here::here("output", folder), recursive = TRUE, showWarnings = FALSE)
  }
  saveRDS(result, here::here("output", "regs", paste0(CONFIG$output_prefix, ".rds")))
  utils::write.csv(result$counts, here::here(
    "output", "logs", paste0(CONFIG$output_prefix, "_cell_counts.csv")
  ), row.names = FALSE)
  utils::write.csv(result$results, here::here(
    "output", "logs", paste0(CONFIG$output_prefix, "_results.csv")
  ), row.names = FALSE)
  invisible(result)
}


# ==============================================================================
# 5. Execution
# ==============================================================================

main <- function() {
  attention_data <- load_attention()
  characteristics <- arrow::read_parquet(here::here(
    "data", "processed", "site_characteristics", "site_group_characteristics.parquet"
  ))
  output <- lapply(names(MARKETS), function(market) {
    data <- prepare_analysis_data(market, attention_data, characteristics)
    estimate_groups(data, market)
  })
  names(output) <- names(MARKETS)
  result <- list(
    models = lapply(output, function(x) x$models),
    counts = dplyr::bind_rows(lapply(output, function(x) x$counts)),
    results = dplyr::bind_rows(lapply(output, function(x) x$results)),
    settings = list(config = CONFIG, london = "excluded", groups_overlap = TRUE,
                    created_at = Sys.time(), r_version = R.version.string)
  )
  export_results(result)
}

if (sys.nframe() == 0L) {
  if (length(commandArgs(trailingOnly = TRUE))) {
    stop("This paper script accepts no arguments. Run the QMD for exploratory/reproduction analyses.",
         call. = FALSE)
  }
  main()
}
