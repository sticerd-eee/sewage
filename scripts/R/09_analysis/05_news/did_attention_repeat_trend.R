# ==============================================================================
# Repeat-Property Attention DiD with a Near-Specific Linear Trend
# ==============================================================================
#
# Purpose: Test whether the repeat-property near-far attention estimates
#          survive a near-specific linear trend. The model is
#            log p_it = b Near_i x A_t + g Near_i x (years since Aug 2022)
#                       + property FE + year-month FE + location x year FE,
#          with location MSOA or LSOA, each fitted with and without the trend.
#          The trend is centred on the Google Trends peak (August 2022). A_t
#          is either the post-peak indicator (Post, from August 2022) or the
#          Cumulative Article Stock (log LexisNexis articles from March 1989).
#          The post-peak indicator with the trend is also fitted with property
#          and year-month fixed effects only. Samples are the pruned 0-500m vs
#          1000-2000m repeat-property samples from
#          attention_repeat_sample_utils.R (sales 1995-2024, rentals
#          2014-2023). Standard errors are Conley with a 1 km cutoff.
#
# Author: Jacopo Olivieri
# Date: 2026-12-01
#
# Inputs:
#   - scripts/R/09_analysis/05_news/attention_repeat_sample_utils.R
#     (and the data/processed inputs of did_attention_repeat_extensive.R)
#
# Outputs:
#   - output/tables/did_attention_repeat_extensive_trend_only.tex
#       Frame pa-repeat-results (slides/short_pres.tex)
#   - output/tables/did_attention_repeat_extensive_trend.tex
#       Frame app-pa-repeat-both (slides/short_pres.tex)
#   - output/tables/linear_trends_repeat_post.tex
#       Frame pa-trend-repeat-results (slides/meetings/261022_meeting.tex)
#   - output/tables/linear_trends_repeat_post_full.tex
#       Frame app-pa-trend-repeat-full (slides/meetings/261022_meeting.tex)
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
    property_month = "repeat_id + month_index",
    msoa_year = ATTENTION_REPEAT_FIXED_EFFECTS$baseline,
    lsoa_year = "repeat_id + month_index + lsoa^year"
  ),
  output_dir = here::here("output", "tables")
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

# One market's estimation sample with near_trend, Near times the years since
# August 2022.
prepare_market_data <- function(market) {
  dat <- build_attention_repeat_samples(CONFIG$samples[[market]])[[1L]]

  months_from_peak <- (data.table::year(dat$date) - data.table::year(CONFIG$peak_month)) * 12L +
    data.table::month(dat$date) - data.table::month(CONFIG$peak_month)
  dat[, near_trend := near_bin * months_from_peak / 12]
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

# Fitted specifications for one attention measure ("post" or "cumulative").
# The property and year-month benchmark is fitted for "post" only.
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
      specification = "property_month_trend",
      location = "property_month",
      linear_trend = TRUE
    )
  )
}

attention_variable <- function(measure) {
  if (measure == "post") "post_august_2022" else "log_cumulative_articles"
}

model_formula <- function(measure, spec) {
  rhs <- paste0("near_bin:", attention_variable(measure))
  if (spec$linear_trend) rhs <- paste(rhs, "+ near_trend")

  stats::as.formula(paste(
    "log_price ~", rhs, "|", CONFIG$fixed_effects[[spec$location]]
  ))
}


# ==============================================================================
# 4. Estimation
# ==============================================================================

# Fit every specification for one market and extract the reported terms.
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

# Formatted cells for one term, sales columns then rentals. `specs` gives the
# column order within each market, and `term` defaults to the attention
# interaction.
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

# Columns with and without the trend, under MSOA x year and LSOA x year
# fixed effects.
write_main_table <- function(results, measure, file_name) {
  specs <- c(
    "msoa_year_original", "msoa_year_trend",
    "lsoa_year_original", "lsoa_year_trend"
  )
  cells <- function(statistic) table_cells(results, measure, specs, statistic)
  attention_label <- if (measure == "post") {
    "Near $\\times$ Post"
  } else {
    "Near $\\times$ log(Articles)"
  }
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
    table_row("Near $\\times$ trend", rep(c("No", "Yes"), 4L)),
    table_row("Property FE", rep("Yes", 8L)),
    table_row("Year-month FE", rep("Yes", 8L)),
    table_row("Observations", cells("nobs")),
    table_row("Adj. $R^2$", cells("adj_r2")),
    "\\bottomrule",
    "\\end{tabular}"
  )

  write_table(rows, file_name)
}

# All three post-peak specifications per market, each with the trend.
write_full_table <- function(results) {
  specs <- c("property_month_trend", "msoa_year_trend", "lsoa_year_trend")
  cells <- function(statistic) table_cells(results, "post", specs, statistic)
  fe_headers <- rep(
    c("Property + year-month", "+ MSOA $\\times$ year", "+ LSOA $\\times$ year"),
    2L
  )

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
    table_row("Near $\\times$ trend", rep("Yes", 6L)),
    table_row("Property FE", rep("Yes", 6L)),
    table_row("Year-month FE", rep("Yes", 6L)),
    table_row("Observations", cells("nobs")),
    table_row("Adj. $R^2$", cells("adj_r2")),
    "\\bottomrule",
    "\\end{tabular}"
  )

  write_table(rows, "linear_trends_repeat_post_full.tex")
}

# Cumulative Article Stock with the trend in every column, trend coefficient
# shown.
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
    table_row("Property FE", rep("Yes", 4L)),
    table_row("Year-month FE", rep("Yes", 4L)),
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
