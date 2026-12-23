# ==============================================================================
# Repeat-Property Attention DiD with a Near-Specific Linear Trend
# ==============================================================================
#
# Purpose: Test whether the repeat-property near-far attention estimates
#          (0-1000m vs 1000-2000m) survive a Near-specific linear trend in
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
#   - output/tables/did_attention_repeat_extensive_trend_only_district_year.tex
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
  samples = c(sales = "sales_recent", rentals = "rentals"),
  # An LSOA name is its district's name followed by three digits and a letter.
  district_pattern = " [0-9]{3}[A-Z]$",
  output_dir = here::here("output", "tables")
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

prepare_market_data <- function(market) {
  dat <- build_attention_repeat_samples(CONFIG$samples[[market]])[[1L]]

  peak_quarter <- attention_repeat_panel_env$date_year_quarter(CONFIG$peak_month)
  dat[, `:=`(
    near_trend = near_bin * (year_quarter - peak_quarter) / 4,
    lad = sub(CONFIG$district_pattern, "", lsoa)
  )]
  stopifnot(
    !anyNA(dat$log_cumulative_articles),
    !anyNA(dat$post_august_2022),
    all(is.finite(dat$near_trend)),
    all(grepl(CONFIG$district_pattern, dat$lsoa))
  )

  dat
}


# ==============================================================================
# 3. Specifications
# ==============================================================================

# Within-property counterpart of spec_columns(). The property fixed effects
# absorb the property controls and the location effects, so the columns differ
# in the common trend, the time effects, and the location x year effects.
repeat_spec_columns <- function(layout = c("main", "district_year")) {
  layout <- match.arg(layout)
  if (layout == "district_year") {
    return(tibble::tribble(
      ~trend, ~time_fe , ~area_year,
      FALSE , "year"   , ""        ,
      FALSE , "quarter", "lad"     ,
      FALSE , "quarter", "msoa"    ,
      FALSE , "quarter", "lsoa"
    ))
  }
  tibble::tribble(
    ~trend, ~time_fe , ~area_year,
    TRUE  , ""       , ""        ,
    TRUE  , "quarter", ""        ,
    FALSE , "year"   , ""
  )
}

# Columns of the Post tables, whose time effects follow SEWAGE_TIME_FE:
# property and time effects alone, then with MSOA and LSOA x year effects.
post_columns <- function() {
  tibble::tibble(
    trend = FALSE,
    time_fe = c(
      time_fe("year_quarter"), rep(time_fe("year_quarter", area_year = TRUE), 2L)
    ),
    area_year = c("", "msoa", "lsoa")
  )
}

# Right-hand side of one column, with `rhs` the regressors of interest.
repeat_spec_rhs <- function(column, rhs) {
  terms <- c(rhs, if (column$trend) "trend")
  fixed_effects <- c(
    "repeat_id",
    column$time_fe,
    if (nzchar(column$area_year)) paste0(column$area_year, "^year")
  )
  paste(
    paste(terms, collapse = " + "), "|",
    paste(fixed_effects[nzchar(fixed_effects)], collapse = " + ")
  )
}

# Rows naming each column's fixed effects, repeated once per panel.
repeat_spec_rows <- function(columns, panels = 2L) {
  time_labels <- c("No", quarter = "Calendar quarter", year = "Year")
  area_labels <- c("No", lad = "District", msoa = "MSOA", lsoa = "LSOA")
  cells <- list(
    "Property FE" = rep("Yes", nrow(columns)),
    "Linear time trend" = if (any(columns$trend)) ifelse(columns$trend, "Yes", "No"),
    "Time FE" = unname(time_labels[match(columns$time_fe, c("", "quarter", "year"))]),
    "Location $\\times$ year FE" = if (any(nzchar(columns$area_year))) {
      unname(area_labels[match(columns$area_year, c("", "lad", "msoa", "lsoa"))])
    }
  )
  cells <- Filter(Negate(is.null), cells)
  unlist(Map(
    function(label, values) table_row(label, rep(values, panels)),
    names(cells), cells
  ), use.names = FALSE)
}

attention_variable <- function(measure) {
  if (measure == "post") "post_august_2022" else "log_cumulative_articles"
}

# One measure over the given columns. The right-hand side names the fit in
# `specification`, so a column shared by two tables is fitted once.
column_specifications <- function(measure, columns, near_trend = TRUE) {
  attention <- attention_variable(measure)
  columns$near_trend <- near_trend
  columns$specification <- vapply(seq_len(nrow(columns)), function(index) {
    rhs <- paste0("near_bin:", attention, " + ", attention)
    if (columns$near_trend[index]) rhs <- paste(rhs, "+ near_trend")
    repeat_spec_rhs(columns[index, ], rhs)
  }, character(1))
  columns
}

# Each column without and then with the Near trend.
near_trend_pairs <- function(measure, columns) {
  column_specifications(
    measure, columns[rep(seq_len(nrow(columns)), each = 2L), ],
    near_trend = rep(c(FALSE, TRUE), nrow(columns))
  )
}

# The trend-pair tables leave out the first column of their layout: property
# and time effects alone for Post, the common trend alone for the articles.
specifications <- function(measure) {
  specs <- if (measure == "post") {
    dplyr::bind_rows(
      near_trend_pairs(measure, post_columns()[-1L, ]),
      column_specifications(measure, post_columns())
    )
  } else {
    dplyr::bind_rows(
      near_trend_pairs(measure, repeat_spec_columns("main")[-1L, ]),
      column_specifications(measure, repeat_spec_columns("main")),
      column_specifications(measure, repeat_spec_columns("district_year"))
    )
  }
  dplyr::distinct(specs, .data$specification, .keep_all = TRUE)
}

model_formula <- function(spec) {
  stats::as.formula(paste("log_price ~", spec$specification))
}


# ==============================================================================
# 4. Estimation
# ==============================================================================

estimate_market <- function(dat, market) {
  purrr::map_dfr(c("post", "cumulative"), function(measure) {
    specs <- specifications(measure)

    purrr::map_dfr(seq_len(nrow(specs)), function(index) {
      spec <- specs[index, ]
      cat(sprintf("  Fitting %s: %s\n", market, spec$specification))

      model <- fixest::feols(
        model_formula(spec),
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
      if (spec$near_trend) terms <- c(terms, "near_trend")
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

# Two columns of the measure's layout, each without and with the Near trend.
write_main_table <- function(results, measure, file_name) {
  if (measure == "post") {
    columns <- post_columns()[-1L, ]
    headers <- paste(c("MSOA", "LSOA"), "$\\times$ year")
    footer <- c(
      table_row("Property FE", rep("Yes", 8L)),
      table_row(paste(time_fe_label(area_year = TRUE), "FE"), rep("Yes", 8L))
    )
  } else {
    columns <- repeat_spec_columns("main")[-1L, ]
    headers <- c("Trend + quarter FE", "Year FE")
    footer <- repeat_spec_rows(columns[c(1L, 1L, 2L, 2L), ])
  }
  specs <- near_trend_pairs(measure, columns)$specification
  cells <- function(statistic, term = paste0("near_bin:", attention_variable(measure))) {
    table_cells(results, measure, specs, statistic, term)
  }
  main_label <- if (measure == "post") "Post" else "log(Articles)"
  attention_label <- paste("Near $\\times$", main_label)
  location_headers <- rep(paste0("\\multicolumn{2}{c}{", headers, "}"), 2L)

  rows <- c(
    "\\begin{tabular}{l*{8}{c}}",
    "\\toprule",
    " & \\multicolumn{4}{c}{House Sales} & \\multicolumn{4}{c}{House Rentals} \\\\",
    "\\cmidrule(lr){2-5}\\cmidrule(lr){6-9}",
    table_row("", location_headers),
    "\\cmidrule(lr){2-3}\\cmidrule(lr){4-5}\\cmidrule(lr){6-7}\\cmidrule(lr){8-9}",
    table_row("", rep(c("No trend", "+ trend"), 4L)),
    table_row("", sprintf("(%d)", 1:8)),
    "\\midrule",
    table_row(attention_label, cells("estimate")),
    table_row("", cells("std_error")),
    main_effect_rows(main_label, cells, measure),
    table_row("Near $\\times$ trend", rep(c("No", "Yes"), 4L)),
    footer,
    table_row("Observations", cells("nobs")),
    table_row("Adj. $R^2$", cells("adj_r2")),
    "\\bottomrule",
    "\\end{tabular}"
  )

  write_table(rows, file_name)
}

write_full_table <- function(results) {
  specs <- column_specifications("post", post_columns())$specification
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

# One layout of the within-property columns per market, all with the Near trend.
write_trend_only_table <- function(results, layout, file_name) {
  columns <- repeat_spec_columns(layout)
  specs <- column_specifications("cumulative", columns)$specification
  n_columns <- nrow(columns)
  cells <- function(statistic, term = "near_bin:log_cumulative_articles") {
    table_cells(results, "cumulative", specs, statistic, term)
  }

  rows <- c(
    sprintf("\\begin{tabular}{l*{%d}{c}}", 2L * n_columns),
    "\\toprule",
    sprintf(
      " & \\multicolumn{%1$d}{c}{House Sales} & \\multicolumn{%1$d}{c}{House Rentals} \\\\",
      n_columns
    ),
    sprintf(
      "\\cmidrule(lr){2-%d}\\cmidrule(lr){%d-%d}",
      n_columns + 1L, n_columns + 2L, 2L * n_columns + 1L
    ),
    table_row("", sprintf("(%d)", seq_len(2L * n_columns))),
    "\\midrule",
    table_row("\\shortstack[l]{Near bin \\\\ $\\times$ $\\log (\\text{Articles})$}",
              cells("estimate")),
    table_row("", cells("std_error")),
    table_row("\\shortstack[l]{Near bin \\\\ $\\times$ trend}",
              cells("estimate", "near_trend")),
    table_row("", cells("std_error", "near_trend")),
    main_effect_rows("$\\log (\\text{Articles})$", cells, "cumulative"),
    repeat_spec_rows(columns),
    table_row("Observations", cells("nobs")),
    table_row("Adj. $R^2$", cells("adj_r2")),
    "\\bottomrule",
    "\\end{tabular}"
  )

  write_table(rows, file_name)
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
  write_trend_only_table(results, "main", "did_attention_repeat_extensive_trend_only.tex")
  write_trend_only_table(
    results, "district_year", "did_attention_repeat_extensive_trend_only_district_year.tex"
  )

  cat("\nScript completed successfully.\n")

  invisible(results)
}

if (sys.nframe() == 0) {
  main()
}
