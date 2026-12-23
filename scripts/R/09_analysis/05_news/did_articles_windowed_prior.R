# ==============================================================================
# News/Information DiD Analysis (Windowed Article Counts) - Prior to Sale/Rental
# ==============================================================================
#
# Purpose: Estimate whether recent media coverage amplifies the capitalization
#          of sewage spill exposure into house prices and rents. Uses trailing
#          1-, 2-, and 4-quarter LexisNexis article counts, ending with the
#          quarter before the transaction quarter, interacted with spill exposure.
#
# Author: Jacopo Olivieri
# Date: 2026-06-22
#
# Inputs:
#   - data/processed/lexis_nexis/monthly_search_hits.parquet
#   - data/processed/cross_section/sales/prior_to_sale/
#   - data/processed/cross_section/rentals/prior_to_rental/
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - scripts/R/09_analysis/05_news/extensive_margin_news_utils.R
#
# Outputs:
#   - output/tables/did_articles_windowed_prior_<RADIUS>m_<MEASURE>.tex
#   - output/tables/did_articles_windowed_prior_comparison.tex
#   - output/tables/did_articles_windowed_prior_<RADIUS>m_effect_sizes.csv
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
  "purrr",
  "rio",
  "tibble"
)

check_required_packages(REQUIRED_PACKAGES)

source(here::here("scripts", "R", "utils", "district_utils.R"))

# Shared table formatting helpers
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))

source(
  here::here("scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"),
  local = TRUE
)
source(
  here::here(
    "scripts", "R", "09_analysis", "05_news",
    "windowed_article_effect_size_utils.R"
  ),
  local = TRUE
)
source(
  here::here(
    "scripts", "R", "09_analysis", "05_news",
    "windowed_article_analysis_config.R"
  ),
  local = TRUE
)


# ==============================================================================
# 1. Configuration
# ==============================================================================
CONFIG <- list(
  sales_end_qtr_id = 16L,
  rental_end_qtr_id = 12L,
  windows = windowed_article_quarterly_windows,
  radii = unname(windowed_article_intensive_radii),
  article_path = here::here(
    "data", "processed", "lexis_nexis", "monthly_search_hits.parquet"
  ),
  sales_cross_section_path = here::here(
    "data", "processed", "cross_section", "sales", "prior_to_sale"
  ),
  rental_cross_section_path = here::here(
    "data", "processed", "cross_section", "rentals", "prior_to_rental"
  ),
  sales_path = here::here("data", "processed", "house_price.parquet"),
  rental_path = here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
  output_dir = here::here("output", "tables")
)


# ==============================================================================
# 2. Package Management
# ==============================================================================
initialise_environment <- function() {
  invisible(lapply("dplyr", function(pkg) {
    suppressPackageStartupMessages(library(pkg, character.only = TRUE))
  }))
}


# ==============================================================================
# 3. Helpers
# ==============================================================================
interaction_term <- function(salience_col) {
  paste0("spill_count_weekly_avg:", salience_col)
}

format_estimate <- function(model, term, fmt = 3L) {
  coef_stats <- extract_fixest_term(model, term)
  p_value <- coef_stats[["p_value"]]

  stars <- dplyr::case_when(
    p_value < 0.01 ~ "***",
    p_value < 0.05 ~ "**",
    p_value < 0.1 ~ "*",
    TRUE ~ ""
  )

  paste0(
    formatC(coef_stats[["estimate"]], format = "f", digits = fmt),
    stars,
    " (",
    formatC(coef_stats[["std_error"]], format = "f", digits = fmt),
    ")"
  )
}


# ==============================================================================
# 4. Data Preparation
# ==============================================================================
article_log_columns <- function(articles) {
  grep("^log_(cumulative_articles|articles_[0-9]+q)$", names(articles), value = TRUE)
}

prepare_sales_analysis_data <- function(rad, articles, sales) {
  cat("Loading cross-section sales data...\n")

  dat_cs_sales <- arrow::open_dataset(CONFIG$sales_cross_section_path) |>
    dplyr::filter(.data$radius == rad) |>
    dplyr::filter(.data$n_spill_sites > 0) |>
    dplyr::collect()

  cat(sprintf("  Found %d sales records within %dm\n", nrow(dat_cs_sales), rad))
  cat("Creating sales analysis dataset...\n")

  log_cols <- article_log_columns(articles)

  dat <- dat_cs_sales |>
    dplyr::inner_join(sales, by = "house_id") |>
    dplyr::inner_join(articles, by = "qtr_id") |>
    add_calendar_quarter() |>
    dplyr::mutate(
      log_price = log(.data$price.y),
      trend = (.data$qtr_id - 1) / 4
    ) |>
    dplyr::filter(
      !is.na(.data$spill_count_weekly_avg),
      dplyr::if_all(dplyr::all_of(log_cols), is.finite),
      !is.na(.data$lsoa),
      !is.na(.data$qtr_id),
      !is.na(.data$latitude),
      !is.na(.data$longitude),
      !is.na(.data$property_type),
      !is.na(.data$old_new),
      !is.na(.data$duration),
      is.finite(.data$log_price)
    ) |>
    standardise_sales_estimation_data()

  cat(sprintf("  Final sales dataset: %d transactions\n", nrow(dat)))
  cat(sprintf(
    "  Spill count weekly avg: mean=%.4f, sd=%.4f, min=%.4f, max=%.4f\n",
    mean(dat$spill_count_weekly_avg, na.rm = TRUE),
    stats::sd(dat$spill_count_weekly_avg, na.rm = TRUE),
    min(dat$spill_count_weekly_avg, na.rm = TRUE),
    max(dat$spill_count_weekly_avg, na.rm = TRUE)
  ))

  dat
}

prepare_rental_analysis_data <- function(rad, articles, rentals) {
  cat("Loading cross-section rental data...\n")

  dat_cs_rentals <- arrow::open_dataset(CONFIG$rental_cross_section_path) |>
    dplyr::filter(.data$radius == rad) |>
    dplyr::filter(.data$n_spill_sites > 0) |>
    dplyr::collect()

  cat(sprintf("  Found %d rental records within %dm\n", nrow(dat_cs_rentals), rad))
  cat("Creating rental analysis dataset...\n")

  log_cols <- article_log_columns(articles)

  dat_rental <- dat_cs_rentals |>
    dplyr::inner_join(rentals, by = "rental_id") |>
    dplyr::inner_join(articles, by = "qtr_id") |>
    add_calendar_quarter() |>
    dplyr::mutate(
      log_price = log(.data$listing_price.y),
      trend = (.data$qtr_id - 1) / 4
    ) |>
    dplyr::filter(
      !is.na(.data$spill_count_weekly_avg),
      dplyr::if_all(dplyr::all_of(log_cols), is.finite),
      !is.na(.data$lsoa),
      !is.na(.data$qtr_id),
      !is.na(.data$latitude),
      !is.na(.data$longitude),
      !is.na(.data$property_type),
      !is.na(.data$bedrooms),
      !is.na(.data$bathrooms),
      is.finite(.data$log_price)
    ) |>
    standardise_rental_estimation_data()

  cat(sprintf("  Final rental dataset: %d transactions\n", nrow(dat_rental)))
  cat(sprintf(
    "  Spill count weekly avg: mean=%.4f, sd=%.4f, min=%.4f, max=%.4f\n",
    mean(dat_rental$spill_count_weekly_avg, na.rm = TRUE),
    stats::sd(dat_rental$spill_count_weekly_avg, na.rm = TRUE),
    min(dat_rental$spill_count_weekly_avg, na.rm = TRUE),
    max(dat_rental$spill_count_weekly_avg, na.rm = TRUE)
  ))

  dat_rental
}


# ==============================================================================
# 5. Estimation
# ==============================================================================
estimate_models <- function(dat, dat_rental, salience_col) {
  cat("\nEstimating regression models...\n")

  rhs <- paste0(
    "spill_count_weekly_avg + ", salience_col, " + ", interaction_term(salience_col)
  )
  sales_controls <- "property_type + old_new + duration"
  rental_controls <- "property_type + bedrooms + bathrooms"
  fit <- function(data, controls, layout = "main", columns = 1:5) {
    formulas <- spec_formulas("log_price", rhs, controls, layout)[columns]
    lapply(formulas, function(formula) {
      fixest::feols(formula, data = data, vcov = spatial_vcov())
    })
  }

  models <- list(
    sales = fit(dat, sales_controls),
    rentals = fit(dat_rental, rental_controls),
    sales_lsoa = fit(dat, sales_controls, "lsoa", HEADLINE_COLUMN)[[1]],
    rentals_lsoa = fit(dat_rental, rental_controls, "lsoa", HEADLINE_COLUMN)[[1]]
  )

  cat("  Model battery estimated; using Conley 1 km SEs\n")

  models
}

preferred_models <- function(models) {
  list(
    sale_msoa = models$sales[[HEADLINE_COLUMN]],
    sale_lsoa = models$sales_lsoa,
    rent_msoa = models$rentals[[HEADLINE_COLUMN]],
    rent_lsoa = models$rentals_lsoa
  )
}


# ==============================================================================
# 6. Export Per-Window Tables
# ==============================================================================
measure_slug <- function(measure) {
  windowed_article_quarterly_measure_slugs[[measure]]
}

intensive_table_path <- function(rad, measure) {
  file.path(
    CONFIG$output_dir,
    paste0(
      "did_articles_windowed_prior_", rad, "m_", measure_slug(measure), ".tex"
    )
  )
}

intensive_effect_size_path <- function(rad) {
  file.path(
    CONFIG$output_dir,
    paste0("did_articles_windowed_prior_", rad, "m_effect_sizes.csv")
  )
}

export_measure_table <- function(models, measure, rad, salience_col) {
  cat("\nExporting regression table...\n")

  interaction <- interaction_term(salience_col)
  cumulative <- measure == "Cumulative"
  salience_label <- if (cumulative) {
    "$\\log (\\text{Articles})$"
  } else {
    paste0("$\\log (\\text{Articles}_{", measure, "})$")
  }
  interaction_label <- paste0(
    "{Spills per week (avg.) \\\\ $\\times$ ",
    salience_label,
    "}"
  )

  coef_labels <- c(
    "spill_count_weekly_avg" = "Spills per week (avg.)",
    stats::setNames(salience_label, salience_col),
    stats::setNames(interaction_label, interaction)
  )

  gof_map <- tibble::tribble(
    ~raw, ~clean, ~fmt,
    "nobs", "Observations", 0,
    "adj.r.squared", "Adj. R-squared", 3
  )

  add_rows <- spec_add_rows()

  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure, public attention, and property values. The sample includes all properties within ",
    rad,
    "m of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). The dependent variable is the log transaction price for sales (columns 1--5) or the log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded across all overflows within ",
    rad,
    "m from January 2021 to the transaction date. Observations with incomplete annual reporting within ",
    rad,
    "m (including overflows that stopped reporting and left the register) are excluded. ",
    gsub("\\", "\\\\", salience_label, fixed = TRUE),
    if (cumulative) {
      " is the natural logarithm of cumulative UK news coverage of sewage spills from LexisNexis from March 1989 through the end of the quarter before the transaction quarter. "
    } else {
      paste0(
        " is the natural logarithm of UK news coverage of sewage spills from LexisNexis over the ",
        sub("q$", "", measure),
        "-quarter window ending with the quarter before the transaction quarter. "
      )
    },
    "Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  panels <- list(
    "House Sales" = stats::setNames(models$sales, paste0("(", 1:5, ")")),
    "House Rentals" = stats::setNames(models$rentals, paste0("(", 6:10, ")"))
  )

  table_latex <- modelsummary::modelsummary(
    panels,
    shape = "cbind",
    output = "latex",
    escape = FALSE,
    estimate = "{estimate}{stars}",
    statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table,
    coef_map = coef_labels,
    gof_map = gof_map,
    add_rows = add_rows,
    notes = " ",
    title = paste0(
      "Effect of Sewage Spills on Property Values: ",
      if (cumulative) "Log Cumulative" else paste0("Log ", sub("q$", "-quarter", measure)),
      " Media Coverage (Prior to Transaction)"
    )
  )

  table_latex <- patch_modelsummary_latex(
    table_latex = table_latex,
    label = paste0(
      "tbl:did-articles-windowed-prior-", rad, "m-", measure_slug(measure)
    ),
    notes = custom_notes
  )

  output_path <- intensive_table_path(rad, measure)
  ensure_output_dir(output_path)
  writeLines(table_latex, output_path)

  cat(sprintf("LaTeX table exported to: %s\n", output_path))

  invisible(output_path)
}


# ==============================================================================
# 7. Comparison Table and Summary
# ==============================================================================
write_window_comparison_table <- function(models_by_measure) {
  measure_labels <- names(models_by_measure)
  salience_cols <- windowed_article_quarterly_salience_cols
  terms <- stats::setNames(
    vapply(salience_cols, interaction_term, character(1)),
    names(salience_cols)
  )

  make_row <- function(fe_slot, label) {
    sales_cells <- vapply(measure_labels, function(measure) {
      format_estimate(models_by_measure[[measure]][[paste0("sale_", fe_slot)]], terms[[measure]])
    }, character(1))
    rent_cells <- vapply(measure_labels, function(measure) {
      format_estimate(models_by_measure[[measure]][[paste0("rent_", fe_slot)]], terms[[measure]])
    }, character(1))

    paste(
      c(label, sales_cells, rent_cells),
      collapse = " & "
    )
  }

  table_lines <- c(
    "\\begin{table}[H]",
    "\\centering",
    "\\caption{Media Coverage and Property Values: Cumulative vs Windowed Article Counts}",
    "\\label{tbl:did-articles-windowed-prior-comparison}",
    "\\begin{tblr}{",
    "width=\\linewidth,",
    "colspec={l *{8}{X[c]}},",
    "colsep=2pt,",
    "cells={font=\\fontsize{8pt}{9pt}\\selectfont},",
    "}",
    "\\hline",
    " & \\SetCell[c=4]{c} House Sales & & & & \\SetCell[c=4]{c} House Rentals & & & \\\\",
    "\\hline",
    paste0(
      paste(
        c("", measure_labels, measure_labels),
        collapse = " & "
      ),
      " \\\\"
    ),
    paste0(make_row("msoa", "Property controls + MSOA FE + year FE"), " \\\\"),
    paste0(make_row("lsoa", "Property controls + LSOA FE + year FE"), " \\\\"),
    "\\hline",
    "\\end{tblr}",
    "\\vspace{0.3em}",
    "\\begin{minipage}{\\linewidth}",
    paste0("\\footnotesize \\textbf{Notes:} Each cell reports the coefficient on the interaction between weekly spill count and the stated public-attention measure. ", spatial_se_note(), " Models use sales from 2021--2024 and rentals from 2021--2023 at the 250m radius and include property controls, the stated location fixed effects, and year fixed effects. Article-count measures differ in scale, so the comparison is intended to read the sign and significance pattern across windows rather than raw magnitudes. *** p<0.01, ** p<0.05, * p<0.1."),
    "\\end{minipage}",
    "\\end{table}"
  )

  output_path <- file.path(
    CONFIG$output_dir,
    "did_articles_windowed_prior_comparison.tex"
  )
  ensure_output_dir(output_path)
  writeLines(table_lines, output_path)

  cat(sprintf("Comparison table exported to: %s\n", output_path))

  invisible(output_path)
}

# ==============================================================================
# 8. Per-Window Workflow
# ==============================================================================
run_for_radius <- function(rad, sales, rentals, articles) {
  cat("\n========================== Radius:", rad, "m ==========================\n")

  sales_articles <- dplyr::filter(
    articles, .data$qtr_id <= CONFIG$sales_end_qtr_id
  )
  rental_articles <- dplyr::filter(
    articles, .data$qtr_id <= CONFIG$rental_end_qtr_id
  )
  dat <- prepare_sales_analysis_data(rad, sales_articles, sales)
  dat_rental <- prepare_rental_analysis_data(rad, rental_articles, rentals)

  salience_cols <- windowed_article_quarterly_salience_cols
  models_by_measure <- purrr::imap(salience_cols, function(salience_col, measure) {
    models <- estimate_models(dat, dat_rental, salience_col)
    export_measure_table(models, measure, rad, salience_col)
    preferred_models(models)
  })

  write_windowed_article_effect_sizes(
    models_by_measure = models_by_measure,
    salience_cols = salience_cols,
    interaction_term_fn = interaction_term,
    margin = "intensive",
    output_path = intensive_effect_size_path(rad),
    spill_col = "spill_count_weekly_avg",
    metadata = list(radius = rad)
  )
  if (rad == 250L) {
    write_window_comparison_table(models_by_measure)
  }

  invisible(list(
    radius = rad,
    effect_size_output_path = intensive_effect_size_path(rad)
  ))
}


# ==============================================================================
# 9. Main Workflow
# ==============================================================================
main <- function() {
  initialise_environment()

  dir.create(CONFIG$output_dir, recursive = TRUE, showWarnings = FALSE)

  cat("Loading LexisNexis article counts...\n")
  articles <- load_quarterly_articles_data(
    path = CONFIG$article_path,
    origin = as.Date("1989-03-01"),
    windows = CONFIG$windows
  )
  cat(sprintf("  Article counts: %d quarters\n", nrow(articles)))

  cat("Loading house price data...\n")
  sales <- load_sales_transactions(CONFIG$sales_path)
  cat(sprintf("  Loaded %d transactions\n", nrow(sales)))

  cat("Loading rental transactions...\n")
  rentals <- load_rental_transactions(CONFIG$rental_path)
  cat(sprintf("  Loaded %d rental transactions\n", nrow(rentals)))

  results <- purrr::map(
    CONFIG$radii,
    run_for_radius,
    sales = sales,
    rentals = rentals,
    articles = articles
  )
  names(results) <- paste0(CONFIG$radii, "m")

  cat("\nScript completed successfully.\n")
  cat("  Measures: Cumulative, ", paste0(CONFIG$windows, "q", collapse = ", "), "\n", sep = "")
  cat("  Radii:", paste0(CONFIG$radii, "m", collapse = ", "), "\n")

  invisible(
    list(
      measures = c("Cumulative", paste0(CONFIG$windows, "q")),
      radii = CONFIG$radii,
      results = results
    )
  )
}

if (sys.nframe() == 0) {
  main()
}
