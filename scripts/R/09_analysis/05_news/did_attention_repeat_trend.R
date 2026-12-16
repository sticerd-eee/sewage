# ==============================================================================
# Repeat-Property Attention DiD with a Near-Specific Linear Trend
# ==============================================================================
#
# Purpose: Test whether the repeat-property near-far attention estimates
#          (0-500m vs 1000-2000m) survive a Near-specific linear trend in
#          years since the quarter of the August 2022 Google Trends peak.
#
# Author: Jacopo Olivieri
# Date: 2026-12-01
#
# Inputs:
#   - scripts/R/09_analysis/05_news/attention_repeat_sample_utils.R
#
# Outputs:
#   - output/tables/did_attention_repeat_extensive_trend_only.tex
#   - output/tables/did_attention_repeat_extensive_trend.tex
#   - output/tables/linear_trends_repeat_post.tex
#   - output/tables/linear_trends_repeat_post_full.tex
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.",
       call. = FALSE)
}
source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
REQUIRED_PACKAGES <- c("arrow", "data.table", "dplyr", "fixest", "here", "purrr", "tibble")
check_required_packages(REQUIRED_PACKAGES)
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news",
                  "attention_repeat_sample_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  peak_month = as.Date("2022-08-01"),
  samples = c(sales = "sales_full", rentals = "rentals"),
  fixed_effects = c(
    property_quarter = paste("repeat_id +", time_fe("year_quarter")),
    msoa_year = ATTENTION_REPEAT_FIXED_EFFECTS$baseline,
    lsoa_year = paste("repeat_id +", time_fe("year_quarter", area_year = TRUE), "+ lsoa^year")
  ),
  output_dir = here::here("output", "tables")
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

prepare_market_data <- function(market) {
  dat <- build_attention_repeat_samples(CONFIG$samples[[market]])[[1L]]

  peak_quarter <- attention_repeat_panel_env$date_year_quarter(CONFIG$peak_month)
  dat[, near_trend := near_bin * (year_quarter - peak_quarter) / 4]
  stopifnot(
    !anyNA(dat$log_cumulative_articles),
    !anyNA(dat$post_august_2022),
    all(is.finite(dat$near_trend))
  )

  dat
}


# ==============================================================================
# 3. Specifications
# ==============================================================================

specifications <- function(measure) {
  main_specs <- tibble::tibble(
    specification = c(
      "msoa_year_original", "msoa_year_trend",
      "lsoa_year_original", "lsoa_year_trend"
    ),
    location = c("msoa_year", "msoa_year", "lsoa_year", "lsoa_year"),
    linear_trend = c(FALSE, TRUE, FALSE, TRUE)
  )
  if (measure == "cumulative") {
    return(main_specs)
  }

  dplyr::bind_rows(
    main_specs,
    tibble::tibble(
      specification = "property_quarter_trend",
      location = "property_quarter",
      linear_trend = TRUE
    )
  )
}

attention_variable <- function(measure) {
  if (measure == "post") "post_august_2022" else "log_cumulative_articles"
}

model_formula <- function(measure, spec) {
  attention <- attention_variable(measure)
  rhs <- paste0("near_bin:", attention, " + ", attention)
  if (spec$linear_trend) rhs <- paste(rhs, "+ near_trend")

  stats::as.formula(paste(
    "log_price ~", rhs, "|", CONFIG$fixed_effects[[spec$location]]
  ))
}


# ==============================================================================
# 4. Estimation
# ==============================================================================

estimate_market <- function(dat, market) {
  purrr::map_dfr(c("post", "cumulative"), function(measure) {
    specs <- specifications(measure)

    purrr::map_dfr(seq_len(nrow(specs)), function(index) {
      spec <- specs[index, ]
      cat(sprintf("  Fitting %s %s %s\n", market, measure, spec$specification))

      model <- fixest::feols(
        model_formula(measure, spec),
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
      terms <- c(terms, intersect(attention_variable(measure), rownames(coef_table)))

      out <- tibble::tibble(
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
      rm(model)
      gc()
      out
    })
  })
}


# ==============================================================================
# 5. Table Export
# ==============================================================================

significance_stars <- function(p_value) {
  ifelse(p_value < 0.01, "***", ifelse(p_value < 0.05, "**", ifelse(p_value < 0.1, "*", "")))
}

# Cells for one term, sales columns then rentals, blank where a fit does not
# estimate the attention main effect.
table_cells <- function(results, measure, specs, statistic,
                        term = paste0("near_bin:", attention_variable(measure))) {
  unlist(lapply(c("sales", "rentals"), function(market_name) {
    vapply(specs, function(specification_name) {
      row <- results[
        results$market == market_name &
          results$measure == measure &
          results$specification == specification_name &
          results$term == term,
      ]
      if (nrow(row) == 0L && term == attention_variable(measure)) return("")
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

# Attention main-effect rows, omitted when no column estimates it.
main_effect_rows <- function(label, cells, measure) {
  term <- attention_variable(measure)
  estimates <- cells("estimate", term)
  if (all(estimates == "")) return(character(0))
  c(table_row(label, estimates), table_row("", cells("std_error", term)))
}

write_table <- function(rows, file_name) {
  path <- file.path(CONFIG$output_dir, file_name)
  dir.create(CONFIG$output_dir, recursive = TRUE, showWarnings = FALSE)
  writeLines(rows, path)
  cat(sprintf("LaTeX table exported to: %s\n", path))
  invisible(path)
}

write_main_table <- function(results, measure, file_name) {
  specs <- c(
    "msoa_year_original", "msoa_year_trend",
    "lsoa_year_original", "lsoa_year_trend"
  )
  cells <- function(statistic, term = paste0("near_bin:", attention_variable(measure))) {
    table_cells(results, measure, specs, statistic, term)
  }
  main_label <- if (measure == "post") "Post" else "log(Articles)"
  attention_label <- paste("Near $\\times$", main_label)
  location_headers <- rep(
    paste0("\\multicolumn{2}{c}{", c("MSOA", "LSOA"), " $\\times$ year}"),
    2L
  )

  rows <- c(
    "\\begin{tabular}{l*{8}{c}}",
    "\\toprule",
    " & \\multicolumn{4}{c}{House Sales} & \\multicolumn{4}{c}{House Rentals} \\\\",
    "\\cmidrule(lr){2-5}\\cmidrule(lr){6-9}",
    table_row("", location_headers),
    "\\cmidrule(lr){2-3}\\cmidrule(lr){4-5}\\cmidrule(lr){6-7}\\cmidrule(lr){8-9}",
    table_row("", rep(c("Original", "+ trend"), 4L)),
    table_row("", sprintf("(%d)", 1:8)),
    "\\midrule",
    table_row(attention_label, cells("estimate")),
    table_row("", cells("std_error")),
    main_effect_rows(main_label, cells, measure),
    table_row("Near $\\times$ trend", rep(c("No", "Yes"), 4L)),
    table_row("Property FE", rep("Yes", 8L)),
    table_row(paste(time_fe_label(area_year = TRUE), "FE"), rep("Yes", 8L)),
    table_row("Observations", cells("nobs")),
    table_row("Adj. $R^2$", cells("adj_r2")),
    "\\bottomrule",
    "\\end{tabular}"
  )

  write_table(rows, file_name)
}

write_full_table <- function(results) {
  specs <- c("property_quarter_trend", "msoa_year_trend", "lsoa_year_trend")
  cells <- function(statistic, term = "near_bin:post_august_2022") {
    table_cells(results, "post", specs, statistic, term)
  }
  fe_headers <- rep(
    c("Property", "+ MSOA $\\times$ year", "+ LSOA $\\times$ year"),
    2L
  )
  time_labels <- rep(c(time_fe_cell(), rep(time_fe_cell(area_year = TRUE), 2L)), 2L)

  rows <- c(
    "\\begin{tabular}{l*{6}{c}}",
    "\\toprule",
    " & \\multicolumn{3}{c}{House Sales} & \\multicolumn{3}{c}{House Rentals} \\\\",
    "\\cmidrule(lr){2-4}\\cmidrule(lr){5-7}",
    table_row("", fe_headers),
    table_row("", sprintf("(%d)", 1:6)),
    "\\midrule",
    table_row("Near $\\times$ Post", cells("estimate")),
    table_row("", cells("std_error")),
    main_effect_rows("Post", cells, "post"),
    table_row("Near $\\times$ trend", rep("Yes", 6L)),
    table_row("Property FE", rep("Yes", 6L)),
    table_row("Time FE", time_labels),
    table_row("Observations", cells("nobs")),
    table_row("Adj. $R^2$", cells("adj_r2")),
    "\\bottomrule",
    "\\end{tabular}"
  )

  write_table(rows, "linear_trends_repeat_post_full.tex")
}

write_trend_only_table <- function(results) {
  specs <- c("msoa_year_trend", "lsoa_year_trend")
  cells <- function(statistic, term = "near_bin:log_cumulative_articles") {
    table_cells(results, "cumulative", specs, statistic, term)
  }

  rows <- c(
    "\\begin{tabular}{l*{4}{c}}",
    "\\toprule",
    " & \\multicolumn{2}{c}{House Sales} & \\multicolumn{2}{c}{House Rentals} \\\\",
    "\\cmidrule(lr){2-3}\\cmidrule(lr){4-5}",
    table_row("", sprintf("(%d)", 1:4)),
    "\\midrule",
    table_row("\\shortstack[l]{Near bin \\\\ $\\times$ $\\log (\\text{Articles})$}",
              cells("estimate")),
    table_row("", cells("std_error")),
    table_row("\\shortstack[l]{Near bin \\\\ $\\times$ trend}",
              cells("estimate", "near_trend")),
    table_row("", cells("std_error", "near_trend")),
    main_effect_rows("$\\log (\\text{Articles})$", cells, "cumulative"),
    table_row("Property FE", rep("Yes", 4L)),
    table_row(paste(time_fe_label(area_year = TRUE), "FE"), rep("Yes", 4L)),
    table_row("Location $\\times$ year FE", rep(c("MSOA", "LSOA"), 2L)),
    table_row("Observations", cells("nobs")),
    table_row("Adj. $R^2$", cells("adj_r2")),
    "\\bottomrule",
    "\\end{tabular}"
  )

  write_table(rows, "did_attention_repeat_extensive_trend_only.tex")
}


# ==============================================================================
# 6. Execution
# ==============================================================================

main <- function() {
  results <- purrr::map_dfr(c("sales", "rentals"), function(market) {
    cat(sprintf("\nBuilding %s repeat-property sample...\n", market))
    dat <- prepare_market_data(market)
    cat(sprintf("Estimating %s models on %s rows...\n",
                market, format(nrow(dat), big.mark = ",")))
    out <- estimate_market(dat, market)
    rm(dat)
    gc()
    out
  })

  write_main_table(results, "post", "linear_trends_repeat_post.tex")
  write_main_table(results, "cumulative", "did_attention_repeat_extensive_trend.tex")
  write_full_table(results)
  write_trend_only_table(results)

  cat("\nScript completed successfully.\n")

  invisible(results)
}

if (sys.nframe() == 0) {
  main()
}
