# ==============================================================================
# Shared helper: regression table formatting
# ==============================================================================
# Centralizes modelsummary precision, the tabularray post-processing, the
# spatial standard errors and the public-attention time effects used by the
# analysis scripts.

fmt_table <- modelsummary::fmt_decimal(3)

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

fit_tblr_latex <- function(latex,
                           colsep = NULL,
                           rowsep = NULL,
                           cell_font = NULL,
                           width = NULL,
                           hspan = NULL,
                           notes = NULL,
                           label = NULL,
                           dp = 3) {
  if (!is.character(latex)) {
    latex <- as.character(latex)
  }
  latex <- paste(latex, collapse = "\n")
  force(dp)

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

  # Strip only rounded negative zero; preserve small negatives at higher precision.
  latex <- gsub("-(0\\.0+)(?![0-9])", "\\1", latex, perl = TRUE)

  latex
}

# ------------------------------------------------------------------------------
# Property-Level Inference
# ------------------------------------------------------------------------------
# Every regression estimated on individual transactions with coordinates
# (hedonic cross-sections, upstream/downstream, long differences, repeat sales,
# and the public-attention difference-in-differences, event-study and
# lagged-attention regressions) reports Conley spatial standard errors with a
# 1 km cutoff and fixest's uniform kernel, under which every pair of
# observations within the cutoff gets full weight. The estimation data must
# carry `latitude`/`longitude`, which conley() detects automatically. See
# "Property-Level Inference" in CONCEPTS.md.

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
# SEWAGE_TIME_FE sets how time is absorbed: by year and calendar-quarter effects
# (calendar_quarter, the default) or by one effect per dated quarter, held in the
# `period` column (year_quarter). `area_year` marks specifications that already
# contain an area x year effect, which nests year. See "Year-Quarter" and
# "Calendar Quarter" in CONCEPTS.md.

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

time_fe_note <- function(area_year = FALSE) {
  if (time_fe_setting() == "year_quarter") return("year-quarter fixed effects")
  if (area_year) "calendar-quarter fixed effects" else "year and calendar-quarter fixed effects"
}

# ------------------------------------------------------------------------------
# Main-Table Columns
# ------------------------------------------------------------------------------
# One column layout for the reduced-form tables. `main` and `lsoa` hold the five
# columns, with MSOA or LSOA location effects, and `district_year` sets the
# year-effects column beside district x year and calendar-quarter effects. The
# estimation data must carry `trend` (in years, moving by quarter), `year`,
# `quarter`, `lad` and the location columns. See "Main-Table Columns" in
# CONCEPTS.md.

# Headline column of the `main` and `lsoa` layouts, read by the tables that show
# one specification per sample.
HEADLINE_COLUMN <- 5L

spec_columns <- function(layout = c("main", "lsoa", "district_year")) {
  layout <- match.arg(layout)
  location <- if (layout == "lsoa") "lsoa" else "msoa"
  if (layout == "district_year") {
    return(tibble::tribble(
      ~controls, ~location, ~trend, ~time_fe , ~district_year,
      TRUE     , location , FALSE , "year"   , FALSE         ,
      TRUE     , location , FALSE , "quarter", TRUE
    ))
  }
  tibble::tribble(
    ~controls, ~location, ~trend, ~time_fe , ~district_year,
    FALSE    , ""       , FALSE , ""       , FALSE         ,
    TRUE     , ""       , FALSE , ""       , FALSE         ,
    TRUE     , location , TRUE  , ""       , FALSE         ,
    TRUE     , location , TRUE  , "quarter", FALSE         ,
    TRUE     , location , FALSE , "year"   , FALSE
  )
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

spec_formulas <- function(lhs, rhs, controls, layout = "main") {
  columns <- spec_columns(layout)
  lapply(seq_len(nrow(columns)), function(i) {
    stats::as.formula(paste(lhs, "~", spec_rhs(columns[i, ], rhs, controls)))
  })
}

# Rows naming each column's controls and fixed effects, repeated once per panel
# and labelled (1), (2), ... for modelsummary's `add_rows`.
spec_add_rows <- function(layout = "main", panels = 2L) {
  columns <- spec_columns(layout)
  time_labels <- c("No", quarter = "Calendar quarter", year = "Year")
  cells <- list(
    "Property controls" = ifelse(columns$controls, "Yes", "No"),
    "Location FE" = ifelse(nzchar(columns$location), toupper(columns$location), "No"),
    "Linear time trend" = ifelse(columns$trend, "Yes", "No"),
    "Time FE" = unname(time_labels[match(columns$time_fe, c("", "quarter", "year"))]),
    "District $\\times$ year FE" = ifelse(columns$district_year, "Yes", "No")
  )
  cells <- if (layout == "district_year") {
    cells[names(cells) != "Linear time trend"]
  } else {
    cells[names(cells) != "District $\\times$ year FE"]
  }
  rows <- do.call(rbind, lapply(cells, rep, times = panels))
  colnames(rows) <- paste0("(", seq_len(ncol(rows)), ")")
  rows <- tibble::as_tibble(rows)
  rows <- tibble::add_column(rows, term = names(cells), .before = 1L)
  attr(rows, "position") <- "coef_end"
  rows
}

spec_trend_note <- function() {
  "The linear time trend is measured in years and moves by quarter."
}

near_trend_note <- function() {
  "All regressions include the interaction of Near bin with this trend."
}
