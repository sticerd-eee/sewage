# ==============================================================================
# Regression Table Utilities
# ==============================================================================
#
# Purpose: Provide the shared column layouts, standard errors, estimation, and
#          LaTeX formatting of the regression tables.
#
# Author: Jacopo Olivieri
# Date: 2026-06-27
#
# ==============================================================================

# ------------------------------------------------------------------------------
# LaTeX Table Layout
# ------------------------------------------------------------------------------

fmt_table <- modelsummary::fmt_decimal(3)

# Smaller type and tighter columns as the table widens.
adaptive_tblr_layout <- function(n_x_cols) {
  if (n_x_cols >= 10L) {
    return(list(
      cell_font = "\\fontsize{8pt}{9pt}\\selectfont",
      colsep = "2pt"
    ))
  }

  if (n_x_cols >= 7L) {
    return(list(
      cell_font = "\\fontsize{9pt}{10pt}\\selectfont",
      colsep = "3pt"
    ))
  }

  list(
    cell_font = "\\fontsize{11pt}{12pt}\\selectfont",
    colsep = "4pt"
  )
}

# Patches modelsummary's tabularray output: placement, label, column widths,
# font, spacing, and notes. `notes` is a sub() replacement, so a literal
# backslash must be written as four in the R string.
fit_tblr_latex <- function(latex,
                           colsep = NULL,
                           rowsep = NULL,
                           cell_font = NULL,
                           width = NULL,
                           hspan = NULL,
                           notes = NULL,
                           label = NULL) {
  if (!is.character(latex)) {
    latex <- as.character(latex)
  }
  latex <- paste(latex, collapse = "\n")

  latex <- sub("\\\\begin\\{table\\}", "\\\\begin{table}[H]", latex)

  if (!is.null(label)) {
    if (!grepl("caption=\\{([^}]*)\\},", latex, perl = TRUE)) {
      stop("Could not find tabularray caption block in modelsummary output.",
           call. = FALSE)
    }

    latex <- sub(
      "caption=\\{([^}]*)\\},",
      paste0("caption={\\1},\nlabel={", label, "},"),
      latex
    )
  }

  inner_open <- regexpr("\\{\\s*%% tabularray inner open\\n", latex, perl = TRUE)
  if (inner_open[[1]] < 0L) {
    stop("Could not find tabularray inner-open block in modelsummary output.",
         call. = FALSE)
  }

  latex <- gsub("Q\\[\\]", "X[c] ", latex)
  latex <- sub("colspec=\\{X\\[c\\] ", "colspec={l ", latex)

  n_x_cols <- lengths(regmatches(latex, gregexpr("X\\[c\\]", latex, perl = TRUE)))
  layout <- adaptive_tblr_layout(n_x_cols)
  if (is.null(cell_font)) {
    cell_font <- layout$cell_font
  }
  if (is.null(colsep)) {
    colsep <- layout$colsep
  }

  layout_patch <- paste0(
    if (!is.null(width)) paste0("width=", width, ",\n") else "",
    if (!is.null(hspan)) paste0("hspan = ", hspan, ",\n") else "",
    "colsep=", colsep, ",\n",
    if (!is.null(rowsep)) paste0("rowsep=", rowsep, ",\n") else "",
    "cells   = {font = ", cell_font, "},\n"
  )

  insert_at <- inner_open[[1]] + attr(inner_open, "match.length") - 1L
  latex <- paste0(
    substr(latex, 1L, insert_at),
    layout_patch,
    substr(latex, insert_at + 1L, nchar(latex))
  )

  if (
    !grepl("\\fontsize", latex, fixed = TRUE) ||
      !grepl("\\selectfont", latex, fixed = TRUE)
  ) {
    stop("Patched LaTeX table is missing expected font commands.", call. = FALSE)
  }

  if (!is.null(notes)) {
    if (!grepl("note\\{\\}=\\{\\s*\\},", latex, perl = TRUE)) {
      stop("Could not find empty tabularray note block in modelsummary output.",
           call. = FALSE)
    }

    latex <- sub("note\\{\\}=\\{\\s*\\},", notes, latex)
  }

  # Print values that round to zero without a minus sign.
  latex <- gsub("-(0\\.0+)(?![0-9])", "\\1", latex, perl = TRUE)

  latex
}

# Cells and rows of the tables written line by line.
significance_stars <- function(p_value) {
  ifelse(p_value < 0.01, "***", ifelse(p_value < 0.05, "**", ifelse(p_value < 0.1, "*", "")))
}

table_row <- function(label, values) {
  paste0(paste(c(label, values), collapse = " & "), " \\\\")
}

# ------------------------------------------------------------------------------
# Property-Level Inference
# ------------------------------------------------------------------------------
# Regressions on individual transactions with coordinates report Conley spatial
# standard errors with a 1 km cutoff and fixest's uniform kernel. The estimation
# data must carry `latitude` and `longitude`, which conley() detects
# automatically. See "Property-Level Inference" in CONCEPTS.md.

SPATIAL_CONLEY_CUTOFF_KM <- 1

spatial_vcov <- function() {
  fixest::conley(cutoff = SPATIAL_CONLEY_CUTOFF_KM)
}

spatial_se_note <- function() {
  paste0(
    "Conley standard errors with a ", SPATIAL_CONLEY_CUTOFF_KM,
    " km cutoff are reported in parentheses."
  )
}

# ------------------------------------------------------------------------------
# Public-Attention Time Effects
# ------------------------------------------------------------------------------
# SEWAGE_TIME_FE sets how time is absorbed in the regressions that call
# time_fe(): by year and calendar-quarter effects (calendar_quarter, the
# default) or by one effect per dated quarter, held in the `period` column
# (year_quarter). The main-table columns do not read it. `area_year` marks
# specifications that already contain an area x year effect, which nests year.
# See "Year-Quarter" and "Calendar Quarter" in CONCEPTS.md.

time_fe_setting <- function() {
  setting <- Sys.getenv("SEWAGE_TIME_FE", unset = "calendar_quarter")
  if (!setting %in% c("year_quarter", "calendar_quarter")) {
    stop("SEWAGE_TIME_FE must be year_quarter or calendar_quarter.", call. = FALSE)
  }
  if (setting != "calendar_quarter" &&
      grepl("Dropbox|CloudStorage",
            normalizePath(here::here("output"), mustWork = FALSE))) {
    stop("SEWAGE_TIME_FE = ", setting, " would write to the shared output folder. ",
         "Run alternative time effects through ",
         "scripts/R/09_analysis/run_tools/run_parallel.py.",
         call. = FALSE)
  }
  setting
}

time_fe <- function(period = "qtr_id", area_year = FALSE) {
  if (time_fe_setting() == "year_quarter") return(period)
  if (area_year) "quarter" else "year + quarter"
}

time_fe_label <- function(area_year = FALSE) {
  if (time_fe_setting() == "year_quarter") return("Year-quarter")
  if (area_year) "Calendar quarter" else "Year + calendar quarter"
}

# Table-cell form of the label, stacked on two lines where it is long.
time_fe_cell <- function(area_year = FALSE) {
  if (time_fe_setting() == "calendar_quarter" && !area_year) {
    return("\\shortstack{Year + \\\\ calendar quarter}")
  }
  time_fe_label(area_year)
}

# ------------------------------------------------------------------------------
# Main-Table Columns
# ------------------------------------------------------------------------------
# Column layouts shared by the reduced-form tables. `main` and `lsoa` hold the
# five columns, with MSOA or LSOA location effects, and `district_year` sets the
# year-effects column beside district x year and calendar-quarter effects.
# `year_trend` adds the linear trend to the year-effects column, for regressions
# with a group-specific trend. The estimation data must carry `trend` (in years,
# moving by quarter), `year`, `quarter`, the location columns, and, for
# `district_year` only, `lad`. See "Main-Table Columns" in CONCEPTS.md.

# Headline column of the `main` and `lsoa` layouts, read by the tables that show
# one specification per sample.
HEADLINE_COLUMN <- 5L

spec_columns <- function(layout = c("main", "lsoa", "district_year"),
                         year_trend = FALSE) {
  layout <- match.arg(layout)
  location <- if (layout == "lsoa") "lsoa" else "msoa"
  columns <- if (layout == "district_year") {
    tibble::tribble(
      ~controls, ~location, ~trend, ~time_fe , ~district_year,
      TRUE     , location , FALSE , "year"   , FALSE         ,
      TRUE     , location , FALSE , "quarter", TRUE
    )
  } else {
    tibble::tribble(
      ~controls, ~location, ~trend, ~time_fe , ~district_year,
      FALSE    , ""       , FALSE , ""       , FALSE         ,
      TRUE     , ""       , FALSE , ""       , FALSE         ,
      TRUE     , location , TRUE  , ""       , FALSE         ,
      TRUE     , location , TRUE  , "quarter", FALSE         ,
      TRUE     , location , FALSE , "year"   , FALSE
    )
  }
  columns$trend <- columns$trend | (year_trend & columns$time_fe == "year")
  columns
}

# Right-hand side of one column: `rhs` holds the regressors of interest and
# `controls` the property controls, both as formula text.
spec_rhs <- function(column, rhs, controls) {
  terms <- c(rhs, if (column$controls) controls, if (column$trend) "trend")
  fixed_effects <- c(
    column$location,
    if (column$district_year) "lad^year",
    column$time_fe
  )
  fixed_effects <- fixed_effects[nzchar(fixed_effects)]
  paste(
    paste(terms, collapse = " + "),
    if (length(fixed_effects)) paste("|", paste(fixed_effects, collapse = " + "))
  )
}

spec_formulas <- function(lhs, rhs, controls, layout = "main", year_trend = FALSE) {
  columns <- spec_columns(layout, year_trend)
  lapply(seq_len(nrow(columns)), function(i) {
    stats::as.formula(paste(lhs, "~", spec_rhs(columns[i, ], rhs, controls)))
  })
}

# Rows naming each column's controls and fixed effects, repeated once per panel
# and labelled (1), (2), ... for modelsummary's `add_rows`.
spec_add_rows <- function(layout = "main", panels = 2L, year_trend = FALSE) {
  columns <- spec_columns(layout, year_trend)
  time_labels <- c("No", "Calendar quarter", "Year")
  cells <- list(
    "Property controls" = ifelse(columns$controls, "Yes", "No"),
    "Location FE" = ifelse(nzchar(columns$location), toupper(columns$location), "No"),
    # District x year and calendar-quarter effects together span the trend.
    "Linear time trend" = if (layout != "district_year" || year_trend) {
      ifelse(columns$trend, "Yes", ifelse(columns$district_year, "Absorbed", "No"))
    },
    "Time FE" = time_labels[match(columns$time_fe, c("", "quarter", "year"))],
    "District $\\times$ year FE" = if (layout == "district_year") {
      ifelse(columns$district_year, "Yes", "No")
    }
  )
  rows <- do.call(rbind, lapply(cells, rep, times = panels))
  colnames(rows) <- paste0("(", seq_len(ncol(rows)), ")")
  rows <- tibble::as_tibble(rows, rownames = "term")
  attr(rows, "position") <- "coef_end"
  rows
}

spec_trend_note <- function() {
  "The linear time trend is measured in years and moves by quarter."
}

near_trend_note <- function() {
  paste(
    "All regressions include the interaction of Near bin with this trend.",
    "The trend is zero in 2021 Q1."
  )
}

# ------------------------------------------------------------------------------
# Sales and Rental Tables
# ------------------------------------------------------------------------------
# Tables with one panel per market, House Sales then House Rentals, and one model
# per main-table column, numbered across the two panels.

PROPERTY_CONTROLS <- c(
  sales = "property_type + old_new + duration",
  rentals = "property_type + bedrooms + bathrooms"
)

# Models of log price on `rhs` for each column of `layout`. `columns` indexes the
# columns to estimate. `lean = TRUE` saves memory but drops what fixest_data() and
# other methods need from a fitted model.
estimate_panels <- function(rhs, dat_sales, dat_rentals, layout = "main",
                            year_trend = FALSE, columns = TRUE,
                            controls = PROPERTY_CONTROLS, lean = FALSE) {
  sales <- lapply(
    spec_formulas("log_price", rhs, controls[["sales"]], layout, year_trend)[columns],
    function(formula) {
      fixest::feols(formula, data = dat_sales, vcov = spatial_vcov(), lean = lean)
    }
  )
  rentals <- lapply(
    spec_formulas("log_price", rhs, controls[["rentals"]], layout, year_trend)[columns],
    function(formula) {
      fixest::feols(formula, data = dat_rentals, vcov = spatial_vcov(), lean = lean)
    }
  )
  n_columns <- length(sales)
  list(
    "House Sales" = stats::setNames(sales, paste0("(", seq_len(n_columns), ")")),
    "House Rentals" = stats::setNames(
      rentals, paste0("(", n_columns + seq_len(n_columns), ")")
    )
  )
}

# Writes the panels to `path` as one LaTeX table. `notes` and the arguments in
# `...` go to fit_tblr_latex(), and `postprocess` is applied to the final LaTeX
# string.
write_regression_table <- function(panels, coef_map, title, label, notes, path,
                                   add_rows = spec_add_rows(),
                                   gof_map = tibble::tribble(
                                     ~raw           , ~clean          , ~fmt ,
                                     "nobs"         , "Observations"  ,    0 ,
                                     "adj.r.squared", "Adj. R-squared",    3
                                   ),
                                   postprocess = identity,
                                   ...) {
  latex <- modelsummary::modelsummary(
    panels,
    shape = "cbind",
    output = "latex",
    escape = FALSE,
    estimate = "{estimate}{stars}",
    statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table,
    coef_map = coef_map,
    gof_map = gof_map,
    add_rows = add_rows,
    notes = " ",
    title = title
  )
  latex <- fit_tblr_latex(latex, label = label, notes = notes, ...)
  writeLines(postprocess(latex), path)
  invisible(path)
}
