# ==============================================================================
# Placebo Attention Dates on the Repeat-Property Samples
# ==============================================================================
#
# Purpose: Test whether the near-far price gap of repeat-observed properties
#          (0-500m vs 1000-2000m) already shifts at dates before public
#          attention to sewage spills. Each sample ends in December 2020.
#          Cutting the window can leave a property with a single transaction,
#          so the repeat rule (two or more distinct dates) is re-imposed. The
#          model is
#            log p_it = b Near_i x Placebo_t + property FE + year-month FE
#                       + MSOA x year FE,
#          with Placebo_t = 1 from January 2016, 2017 or 2018, one regression
#          per date. Samples are common-property recent sales (2014-2020),
#          full-history sales (1995-2020), full-history sales from 2011
#          (2011-2020) and rentals (2014-2020). Standard errors are Conley
#          with a 1 km cutoff.
#
# Author: Jacopo Olivieri
# Date: 2026-12-01
#
# Inputs:
#   - scripts/R/09_analysis/05_news/attention_repeat_sample_utils.R
#     (and the data/processed inputs of did_attention_repeat_extensive.R)
#   - scripts/R/09_analysis/05_news/long_run_repeat_panel_utils.R
#
# Outputs:
#   - output/tables/placebo_dates.tex
#       Frame pa-placebo-results (slides/meetings/261022_meeting.tex)
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.",
       call. = FALSE)
}
source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
REQUIRED_PACKAGES <- c("arrow", "data.table", "fixest", "here")
check_required_packages(REQUIRED_PACKAGES)
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news",
                  "attention_repeat_sample_utils.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news",
                  "long_run_repeat_panel_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  output_path = here::here("output", "tables", "placebo_dates.tex"),
  placebo_years = 2016:2018,
  end_year = 2020L,
  # Table columns in order. nobs and properties are the expected counts in
  # each fit, checked after estimation.
  samples = list(
    sales_recent = list(sample = "sales_recent", start_year = 2014L,
                        label = "Sales, 2014--2020", nobs = 685100L, properties = 329604L),
    sales_full = list(sample = "sales_full", start_year = 1995L,
                      label = "Sales, 1995--2020", nobs = 8011304L, properties = 3063942L),
    sales_full_2011 = list(sample = "sales_full", start_year = 2011L,
                           label = "Sales, 2011--2020", nobs = 1222533L, properties = 576897L),
    rentals = list(sample = "rentals", start_year = 2014L,
                   label = "Rentals, 2014--2020", nobs = 1104157L, properties = 414543L)
  )
)


# ==============================================================================
# 2. Estimation
# ==============================================================================

# Transactions within the sample years, kept for properties still observed on
# two or more distinct dates.
cut_sample <- function(data, start_year) {
  data <- data[year >= start_year & year <= CONFIG$end_year]
  data[data.table::`%chin%`(repeat_id, repeat_eligible_ids(data))]
}

fit_placebo <- function(data, placebo_year) {
  data[, placebo := as.integer(year >= placebo_year)]
  # Near observations must fall on both sides of the placebo date.
  stopifnot(data[near_bin == 1L, data.table::uniqueN(placebo)] == 2L)
  formula <- stats::as.formula(paste(
    "log_price ~ near_bin:placebo |", ATTENTION_REPEAT_FIXED_EFFECTS$baseline
  ))
  model <- fixest::feols(formula, data = data, vcov = spatial_vcov(), mem.clean = TRUE)
  stopifnot(all(model$iterations < model$fixef.iter), length(stats::coef(model)) == 1L)
  model
}

estimate_sample <- function(data, sample_id) {
  spec <- CONFIG$samples[[sample_id]]
  data <- cut_sample(data, spec$start_year)
  results <- lapply(CONFIG$placebo_years, function(placebo_year) {
    cat(sprintf("Fitting %s, placebo January %d\n", sample_id, placebo_year))
    model <- fit_placebo(data, placebo_year)
    used <- data[fixest::obs(model)]
    coef_table <- fixest::coeftable(model)
    result <- data.table::data.table(
      sample = sample_id, placebo_year = placebo_year, term = rownames(coef_table),
      estimate = coef_table[1, "Estimate"], std_error = coef_table[1, "Std. Error"],
      p_value = coef_table[1, "Pr(>|t|)"], nobs = stats::nobs(model),
      properties = data.table::uniqueN(used$repeat_id),
      adj_r2 = fixest::fitstat(model, "ar2")[[1L]]
    )
    rm(model, used)
    gc()
    result
  })
  results <- data.table::rbindlist(results)
  stopifnot(
    all(results$term == "near_bin:placebo"),
    all(results$nobs == spec$nobs),
    all(results$properties == spec$properties)
  )
  results
}

estimate_models <- function(samples) {
  data.table::rbindlist(lapply(names(CONFIG$samples), function(sample_id) {
    estimate_sample(samples[[CONFIG$samples[[sample_id]]$sample]], sample_id)
  }))
}


# ==============================================================================
# 3. Table Export
# ==============================================================================

significance_stars <- function(p_value) {
  ifelse(p_value < 0.01, "***", ifelse(p_value < 0.05, "**", ifelse(p_value < 0.1, "*", "")))
}

table_row <- function(label, values) {
  paste0(paste(c(label, values), collapse = " & "), " \\\\")
}

write_table <- function(results) {
  results <- results[order(match(sample, names(CONFIG$samples)), placebo_year)]
  n_samples <- length(CONFIG$samples)
  n_years <- length(CONFIG$placebo_years)
  n_columns <- nrow(results)
  first_columns <- 2L + n_years * (seq_len(n_samples) - 1L)
  labels <- vapply(CONFIG$samples, `[[`, character(1), "label")

  rows <- c(
    sprintf("\\begin{tabular}{l*{%d}{c}}", n_columns),
    "\\toprule",
    table_row("", sprintf("\\multicolumn{%d}{c}{%s}", n_years, labels)),
    paste0(sprintf("\\cmidrule(lr){%d-%d}", first_columns, first_columns + n_years - 1L),
           collapse = ""),
    table_row("", rep(sprintf("Jan %d", CONFIG$placebo_years), n_samples)),
    table_row("", sprintf("(%d)", seq_len(n_columns))),
    "\\midrule",
    table_row("Near $\\times$ Placebo", sprintf("\\num{%.3f}%s", results$estimate,
                                                significance_stars(results$p_value))),
    table_row("", sprintf("(\\num{%.3f})", results$std_error)),
    table_row("Property FE", rep("Yes", n_columns)),
    table_row("Year-month FE", rep("Yes", n_columns)),
    table_row("MSOA $\\times$ year FE", rep("Yes", n_columns)),
    table_row("Observations", sprintf("\\num{%d}", as.integer(results$nobs))),
    table_row("Adj. $R^2$", sprintf("\\num{%.3f}", results$adj_r2)),
    "\\bottomrule",
    "\\end{tabular}"
  )

  dir.create(dirname(CONFIG$output_path), recursive = TRUE, showWarnings = FALSE)
  writeLines(rows, CONFIG$output_path)
  cat(sprintf("LaTeX table exported to: %s\n", CONFIG$output_path))
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function() {
  cat("Building repeat-property samples...\n")
  samples <- build_attention_repeat_samples(unique(vapply(CONFIG$samples, `[[`,
                                                          character(1), "sample")))
  results <- estimate_models(samples)
  rm(samples)
  gc()
  write_table(results)
  invisible(results)
}

if (sys.nframe() == 0) {
  main()
}
