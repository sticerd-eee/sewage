# ==============================================================================
# Across-Property Attention DiD with a Near-Specific Linear Trend
# ==============================================================================
#
# Purpose: Test whether the across-property near-far attention estimates
#          (0-500m vs 1000-2000m) survive a Near-specific linear trend in
#          years since the August 2022 Google Trends peak.
#
# Author: Jacopo Olivieri
# Date: 2026-12-01
#
# Inputs:
#   - data/raw/google_trends/google_trends_uk.xlsx
#   - data/processed/lexis_nexis/search1_monthly.parquet
#   - data/processed/house_price.parquet
#   - data/processed/spill_house_lookup.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/zoopla/spill_rental_lookup.parquet
#   - scripts/R/09_analysis/05_news/did_trends_prior_extensive.R
#
# Outputs:
#   - output/tables/linear_trends_cross_post.tex
#   - output/tables/linear_trends_cross_cumulative.tex
#   - output/tables/linear_trends_cross_post_full.tex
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
  "purrr",
  "readxl",
  "tibble"
)

check_required_packages(REQUIRED_PACKAGES)

source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  base_year = 2021L,
  article_start = as.Date("2021-01-01"),
  article_end = as.Date("2024-12-01"),
  google_trends_sheet = "united_kingdom",
  expected_rows = c(sales = 1957690L, rentals = 549318L),
  comparison = list(
    comparison_id = "500_vs_1000_2000",
    comparison_label = "0-500m vs 1000-2000m",
    near_min = 0L,
    near_max = 500L,
    far_min = 1000L,
    far_max = 2000L
  ),
  controls = c(
    sales = "property_type + old_new + duration",
    rentals = "property_type + bedrooms + bathrooms"
  ),
  google_trends_path = here::here(
    "data", "raw", "google_trends", "google_trends_uk.xlsx"
  ),
  article_path = here::here(
    "data", "processed", "lexis_nexis", "search1_monthly.parquet"
  ),
  sample_builder_path = here::here(
    "scripts", "R", "09_analysis", "05_news", "did_trends_prior_extensive.R"
  ),
  output_dir = here::here("output", "tables")
)


# ==============================================================================
# 2. Setup
# ==============================================================================

initialise_environment <- function() {
  invisible(lapply("dplyr", function(pkg) {
    suppressPackageStartupMessages(library(pkg, character.only = TRUE))
  }))
}

# Sourced into its own environment so its CONFIG does not mask this one.
load_sample_builder <- function() {
  builder <- new.env(parent = globalenv())
  sys.source(CONFIG$sample_builder_path, envir = builder, keep.source = FALSE)
  builder$initialise_environment()
  builder
}


# ==============================================================================
# 3. Data Preparation
# ==============================================================================

# Log cumulative articles from January 2021. Absent months count as zero.
build_article_calendar <- function() {
  monthly <- as.data.frame(arrow::read_parquet(
    CONFIG$article_path,
    col_select = c("year", "month", "article_count")
  ))
  stopifnot(
    !anyDuplicated(monthly[c("year", "month")]),
    !anyNA(monthly$article_count)
  )

  calendar <- tibble::tibble(
    date = seq(CONFIG$article_start, CONFIG$article_end, by = "month"),
    year = as.integer(format(date, "%Y")),
    month = as.integer(format(date, "%m"))
  ) |>
    left_join(monthly, by = c("year", "month")) |>
    mutate(
      articles = coalesce(as.numeric(.data$article_count), 0),
      log_articles = log(cumsum(.data$articles)),
      month_id = (.data$year - CONFIG$base_year) * 12L + .data$month
    )
  stopifnot(all(is.finite(calendar$log_articles)))

  select(calendar, "month_id", "log_articles")
}

prepare_market_data <- function(market, builder, comparison, peak_info, calendar) {
  dat <- if (market == "sales") {
    builder$prepare_sales_analysis_data(comparison, peak_info)
  } else {
    builder$prepare_rental_analysis_data(comparison, peak_info)
  }
  stopifnot(nrow(dat) == CONFIG$expected_rows[[market]])

  dat <- dat |>
    mutate(
      log_articles = calendar$log_articles[match(.data$month_id, calendar$month_id)],
      near_trend = .data$near_bin * (.data$month_id - peak_info$peak_month_id) / 12
    )
  stopifnot(!anyNA(dat$log_articles), all(is.finite(dat$near_trend)))

  as.data.frame(dat)
}


# ==============================================================================
# 4. Specifications
# ==============================================================================

specifications <- function(measure) {
  main_specs <- tibble::tibble(
    specification = c("msoa_original", "msoa_trend", "lsoa_original", "lsoa_trend"),
    location = c("msoa", "msoa", "lsoa", "lsoa"),
    controls = TRUE,
    linear_trend = c(FALSE, TRUE, FALSE, TRUE)
  )
  if (measure == "cumulative") {
    return(main_specs)
  }

  bind_rows(
    main_specs,
    tibble::tibble(
      specification = c(
        "none_no_controls_trend", "none_controls_trend",
        "msoa_no_controls_trend", "lsoa_no_controls_trend"
      ),
      location = c("none", "none", "msoa", "lsoa"),
      controls = c(FALSE, TRUE, FALSE, FALSE),
      linear_trend = TRUE
    )
  )
}

attention_variable <- function(measure) {
  if (measure == "post") "post" else "log_articles"
}

model_formula <- function(market, measure, spec) {
  attention <- attention_variable(measure)
  interaction <- paste0("near_bin:", attention)

  # Year-month fixed effects absorb the attention main effect.
  rhs <- if (spec$location == "none") {
    paste("near_bin +", attention, "+", interaction)
  } else {
    paste("near_bin +", interaction)
  }
  if (spec$controls) rhs <- paste(rhs, "+", CONFIG$controls[[market]])
  if (spec$linear_trend) rhs <- paste(rhs, "+ near_trend")

  fixed_effects <- if (spec$location == "none") "" else {
    paste(" |", spec$location, "+ month_id")
  }

  stats::as.formula(paste0("log_price ~ ", rhs, fixed_effects))
}


# ==============================================================================
# 5. Estimation
# ==============================================================================

estimate_market <- function(dat, market) {
  purrr::map_dfr(c("post", "cumulative"), function(measure) {
    specs <- specifications(measure)

    purrr::map_dfr(seq_len(nrow(specs)), function(index) {
      spec <- specs[index, ]
      cat(sprintf("  Fitting %s %s %s\n", market, measure, spec$specification))

      model <- fixest::feols(
        model_formula(market, measure, spec),
        data = dat,
        vcov = spatial_vcov(),
        fixef.rm = "perfect_fit",
        mem.clean = TRUE
      )
      stopifnot(
        all(model$iterations < model$fixef.iter),
        max(abs(colMeans(model$scores))) < 1e-6
      )

      terms <- paste0("near_bin:", attention_variable(measure))
      if (spec$linear_trend) terms <- c(terms, "near_trend")
      coef_table <- fixest::coeftable(model)
      stopifnot(all(terms %in% rownames(coef_table)))

      tibble::tibble(
        market = market,
        measure = measure,
        specification = spec$specification,
        term = terms,
        estimate = unname(coef_table[terms, "Estimate"]),
        std_error = unname(coef_table[terms, "Std. Error"]),
        p_value = unname(coef_table[terms, "Pr(>|t|)"]),
        nobs = stats::nobs(model),
        adj_r2 = fixest::fitstat(model, "ar2")[[1L]]
      )
    })
  })
}


# ==============================================================================
# 6. Table Export
# ==============================================================================

significance_stars <- function(p_value) {
  ifelse(p_value < 0.01, "***", ifelse(p_value < 0.05, "**", ifelse(p_value < 0.1, "*", "")))
}

# Attention-coefficient cells, sales columns then rentals.
table_cells <- function(results, measure, specs, statistic) {
  attention_term <- paste0("near_bin:", attention_variable(measure))

  unlist(lapply(c("sales", "rentals"), function(market_name) {
    vapply(specs, function(specification_name) {
      row <- results[
        results$market == market_name &
          results$measure == measure &
          results$specification == specification_name &
          results$term == attention_term,
      ]
      stopifnot(nrow(row) == 1L)
      switch(
        statistic,
        estimate = sprintf("\\num{%.3f}%s", row$estimate, significance_stars(row$p_value)),
        std_error = sprintf("(\\num{%.3f})", row$std_error),
        nobs = sprintf("\\num{%d}", as.integer(row$nobs)),
        adj_r2 = sprintf("\\num{%.3f}", row$adj_r2)
      )
    }, character(1))
  }), use.names = FALSE)
}

table_row <- function(label, values) {
  paste0(paste(c(label, values), collapse = " & "), " \\\\")
}

write_table <- function(rows, file_name) {
  path <- file.path(CONFIG$output_dir, file_name)
  dir.create(CONFIG$output_dir, recursive = TRUE, showWarnings = FALSE)
  writeLines(rows, path)
  cat(sprintf("LaTeX table exported to: %s\n", path))
  invisible(path)
}

write_main_table <- function(results, measure) {
  specs <- c("msoa_original", "msoa_trend", "lsoa_original", "lsoa_trend")
  cells <- function(statistic) table_cells(results, measure, specs, statistic)
  attention_label <- if (measure == "post") {
    "Near $\\times$ Post"
  } else {
    "Near $\\times$ log(Articles)"
  }

  rows <- c(
    "\\begin{tabular}{l*{8}{c}}",
    "\\toprule",
    " & \\multicolumn{4}{c}{House Sales} & \\multicolumn{4}{c}{House Rentals} \\\\",
    "\\cmidrule(lr){2-5}\\cmidrule(lr){6-9}",
    paste0(
      " & \\multicolumn{2}{c}{MSOA} & \\multicolumn{2}{c}{LSOA}",
      " & \\multicolumn{2}{c}{MSOA} & \\multicolumn{2}{c}{LSOA} \\\\"
    ),
    "\\cmidrule(lr){2-3}\\cmidrule(lr){4-5}\\cmidrule(lr){6-7}\\cmidrule(lr){8-9}",
    table_row("", rep(c("Original", "+ trend"), 4L)),
    table_row("", sprintf("(%d)", 1:8)),
    "\\midrule",
    table_row(attention_label, cells("estimate")),
    table_row("", cells("std_error")),
    table_row("Near $\\times$ trend", rep(c("No", "Yes"), 4L)),
    table_row("Property controls", rep("Yes", 8L)),
    table_row("Year-month FE", rep("Yes", 8L)),
    table_row("Observations", cells("nobs")),
    table_row("Adj. $R^2$", cells("adj_r2")),
    "\\bottomrule",
    "\\end{tabular}"
  )

  write_table(rows, paste0("linear_trends_cross_", measure, ".tex"))
}

write_full_table <- function(results) {
  specs <- c(
    "none_no_controls_trend", "none_controls_trend",
    "msoa_no_controls_trend", "msoa_trend",
    "lsoa_no_controls_trend", "lsoa_trend"
  )
  cells <- function(statistic) table_cells(results, "post", specs, statistic)
  location_headers <- rep(
    paste0("\\multicolumn{2}{c}{", c("None", "MSOA + year-month", "LSOA + year-month"), "}"),
    2L
  )

  rows <- c(
    "\\begin{tabular}{l*{12}{c}}",
    "\\toprule",
    " & \\multicolumn{6}{c}{House Sales} & \\multicolumn{6}{c}{House Rentals} \\\\",
    "\\cmidrule(lr){2-7}\\cmidrule(lr){8-13}",
    table_row("", location_headers),
    paste0(
      "\\cmidrule(lr){2-3}\\cmidrule(lr){4-5}\\cmidrule(lr){6-7}",
      "\\cmidrule(lr){8-9}\\cmidrule(lr){10-11}\\cmidrule(lr){12-13}"
    ),
    table_row("", rep(c("No ctrls", "Ctrls"), 6L)),
    table_row("", sprintf("(%d)", 1:12)),
    "\\midrule",
    table_row("Near $\\times$ Post", cells("estimate")),
    table_row("", cells("std_error")),
    table_row("Near $\\times$ trend", rep("Yes", 12L)),
    table_row("Property controls", rep(c("No", "Yes"), 6L)),
    table_row("Observations", cells("nobs")),
    table_row("Adj. $R^2$", cells("adj_r2")),
    "\\bottomrule",
    "\\end{tabular}"
  )

  write_table(rows, "linear_trends_cross_post_full.tex")
}


# ==============================================================================
# 7. Execution
# ==============================================================================

main <- function() {
  initialise_environment()
  builder <- load_sample_builder()

  comparison <- builder$validate_comparison_config(CONFIG$comparison)
  peak_info <- builder$load_google_trends_peak(
    path = CONFIG$google_trends_path,
    sheet = CONFIG$google_trends_sheet,
    base_year = CONFIG$base_year
  )
  calendar <- build_article_calendar()

  results <- purrr::map_dfr(c("sales", "rentals"), function(market) {
    dat <- prepare_market_data(market, builder, comparison, peak_info, calendar)
    cat(sprintf("\nEstimating %s models on %s rows...\n",
                market, format(nrow(dat), big.mark = ",")))
    out <- estimate_market(dat, market)
    rm(dat)
    gc()
    out
  })

  write_main_table(results, "post")
  write_main_table(results, "cumulative")
  write_full_table(results)

  cat("\nScript completed successfully.\n")

  invisible(results)
}

if (sys.nframe() == 0) {
  main()
}
