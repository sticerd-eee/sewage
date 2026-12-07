# ==============================================================================
# SAS Specification Helpers (time variables, column layouts, estimation)
# ==============================================================================
#
# Shared by the SAS public-attention scripts. Time FE follow SEWAGE_TIME_FE.
# Requires utils_table_formatting.R and extensive_margin_news_utils.R.
# ==============================================================================

# Trend centred on 2022 Q3, the Google Trends peak
TREND_CENTRE_QTR_ID <- 7L

SAS_TIME_FE <- time_fe_setting()

sas_time_fe <- function(area_year = FALSE) {
  if (SAS_TIME_FE == "year_quarter") return("yq")
  if (area_year) "quarter" else "year + quarter"
}

SAS_WINDOWS <- c(1L, 2L, 4L)

#' National SAS notifications by transaction quarter
#'
#' Stock from January 2021 and trailing 1/2/4-quarter counts, all through the
#' end of the quarter before the transaction quarter.
#'
#' @return Tibble with `qtr_id`, `log_cum_notif` and `log_notif_<k>q`.
load_sas_national_quarterly <- function(path) {
  sas <- arrow::read_parquet(path) |>
    dplyr::filter(.data$scope == "england") |>
    dplyr::arrange(.data$month_id)
  out <- sas |>
    dplyr::transmute(year = .data$year, month = (.data$month_id - 1L) %% 12L + 1L,
                     article_count = .data$notif_count) |>
    build_quarterly_article_series(origin = as.Date("2021-01-01"),
                                   end = as.Date("2024-12-01"), windows = SAS_WINDOWS)
  # The pre-2021 feed is incomplete, so windows reaching before 2021 are dropped
  for (w in SAS_WINDOWS) {
    out[[paste0("log_articles_", w, "q")]][out$qtr_id <= w] <- NA_real_
  }
  stopifnot(
    identical(out$qtr_id, 2:16),
    all(sas$year == 2021L + (sas$month_id - 1L) %/% 12L),
    # Stock equals the cleaning script's cumulative count at the previous quarter end
    isTRUE(all.equal(out$cumulative_articles,
                     sas$cumulative_notif[match(3L * (out$qtr_id - 1L), sas$month_id)]))
  )
  out |>
    dplyr::select("qtr_id", log_cum_notif = "log_cumulative_articles",
                  dplyr::matches("^log_articles_[0-9]q$")) |>
    dplyr::rename_with(~ sub("articles", "notif", .x))
}

#' Add district, calendar and trend variables used by the FE specifications
#'
#' @param data Estimation sample with `lsoa`, `month_id`, `qtr_id`.
#' @param max_month_id Last month of the sample (48 sales, 36 rentals).
#' @return `data` with `lad`, `year`, `quarter`, `yq`, `t_c`.
add_time_vars <- function(data, max_month_id) {
  lsoa_name <- as.character(data$lsoa)
  stopifnot(
    # The district is the LSOA name without its " 001A"-style suffix
    all(grepl(" [0-9]{3}[A-Z]$", lsoa_name)),
    all(data$month_id %in% seq_len(max_month_id)),
    # No gap in the monthly calendar of the sample
    setequal(unique(data$month_id), seq(min(data$month_id), max(data$month_id))),
    # qtr_id and month_id must describe the same calendar quarter
    all(data$qtr_id == (data$month_id - 1L) %/% 3L + 1L)
  )
  data |>
    dplyr::mutate(
      lad = forcats::as_factor(sub(" [0-9]{3}[A-Z]$", "", lsoa_name)),
      year = 2021L + (.data$month_id - 1L) %/% 12L,
      quarter = (.data$qtr_id - 1L) %% 4L + 1L,
      yq = .data$qtr_id,
      t_c = (.data$qtr_id - TREND_CENTRE_QTR_ID) / 4
    )
}

# ------------------------------------------------------------------------------
# Column layouts
# ------------------------------------------------------------------------------

#' One table column: property controls and location/time FE
spec_column <- function(id, controls, loc = "", time = "", lad_year = FALSE) {
  list(id = id, controls = controls, loc = loc, time = time, lad_year = lad_year)
}

# Columns per market, as the hedonic tables
MAIN_COLUMNS <- list(
  spec_column("none", controls = FALSE),
  spec_column("ctrl", controls = TRUE),
  spec_column("msoa", controls = TRUE, loc = "msoa"),
  spec_column("lsoa", controls = TRUE, loc = "lsoa"),
  spec_column("lsoa_lad_year", controls = TRUE, loc = "lsoa", lad_year = TRUE),
  spec_column("lsoa_lad_year_q", controls = TRUE, loc = "lsoa",
              time = sas_time_fe(area_year = TRUE), lad_year = TRUE)
)
PREFERRED_COLUMN <- "lsoa_lad_year_q"
# Columns with location FE, used by the compact robustness tables
FE_COLUMNS <- MAIN_COLUMNS[3:6]

TIME_FE_LABELS <- c(
  "year" = "Year",
  "year + quarter" = "Year + calendar quarter",
  "quarter" = "Calendar quarter",
  "yq" = "Year-quarter"
)

# Time FE alternatives, alone and by district
TIME_FE_GRID <- c(
  "Year" = "year",
  "Year + calendar quarter" = "year + quarter",
  "Year-quarter" = "yq",
  "District $\\times$ year" = "lad^year",
  "District $\\times$ year + calendar quarter" = "lad^year + quarter",
  "District $\\times$ year-quarter" = "lad^yq"
)

#' Block label of a column, e.g. "LSOA + district x year + calendar quarter FE"
fe_block_label <- function(col) {
  parts <- c(toupper(col$loc), if (col$lad_year) "district $\\times$ year",
             if (nzchar(col$time)) tolower(TIME_FE_LABELS[[col$time]]))
  paste(paste(parts, collapse = " + "), "FE")
}

FE_BLOCKS <- stats::setNames(vapply(FE_COLUMNS, fe_block_label, ""),
                             vapply(FE_COLUMNS, `[[`, "", "id"))

grid_columns <- function(loc) {
  purrr::imap(TIME_FE_GRID, function(fe, label) {
    spec_column(paste0(loc, "_", fe), controls = TRUE, loc = loc, time = fe)
  }) |>
    unname()
}

#' Fixed-effect part of a column's formula ("" when there are none)
column_fe <- function(col) {
  fe <- c(col$loc, col$time, if (col$lad_year) "lad^year")
  fe <- fe[nzchar(fe)]
  if (length(fe)) paste("|", paste(fe, collapse = " + ")) else ""
}

# ------------------------------------------------------------------------------
# Estimation
# ------------------------------------------------------------------------------

#' Fit every column of a layout for one market
#'
#' Main effects absorbed by the FE are dropped by fixest as collinear.
fit_columns <- function(data, core, controls, columns) {
  models <- lapply(columns, function(col) {
    rhs <- paste(c(core, if (col$controls) controls), collapse = " + ")
    fml <- stats::as.formula(paste("log_price ~", rhs, column_fe(col)))
    fixest::feols(fml, data = data, vcov = spatial_vcov())
  })
  stats::setNames(models, vapply(columns, `[[`, "", "id"))
}

#' Tidy selected coefficients from a list of models
tidy_columns <- function(models, terms, ...) {
  purrr::imap_dfr(models, function(model, id) {
    present <- intersect(terms, names(stats::coef(model)))
    tibble::tibble(
      ...,
      column = id,
      term = present,
      estimate = unname(stats::coef(model)[present]),
      std_error = unname(sqrt(diag(stats::vcov(model))[present])),
      p_value = unname(fixest::pvalue(model)[present]),
      nobs = stats::nobs(model)
    )
  })
}

# ------------------------------------------------------------------------------
# Table rows
# ------------------------------------------------------------------------------

#' FE/controls rows for a two-market table with the same columns per market
#'
#' @return Tibble for modelsummary's `add_rows`, columns "(1)".."(2k)".
columns_add_rows <- function(columns) {
  yes_no <- function(x) if (x) "Yes" else "No"
  rows <- list(
    "Property controls" = vapply(columns, function(c) yes_no(c$controls), ""),
    "Location FE" = vapply(columns, function(c) {
      if (nzchar(c$loc)) toupper(c$loc) else "No"
    }, ""),
    "Time FE" = vapply(columns, function(c) {
      if (nzchar(c$time)) TIME_FE_LABELS[[c$time]] else "No"
    }, ""),
    "District $\\times$ year FE" = vapply(columns, function(c) yes_no(c$lad_year), "")
  )
  k <- length(columns)
  out <- tibble::as_tibble(
    do.call(rbind, lapply(rows, function(r) c(r, r))),
    .name_repair = ~ paste0("(", seq_len(2L * k), ")")
  )
  out <- tibble::add_column(out, term = names(rows), .before = 1)
  attr(out, "position") <- "coef_end"
  out
}

#' Panels for modelsummary(shape = "cbind"), numbered across both markets
market_panels <- function(sale_models, rent_models) {
  k <- length(sale_models)
  list(
    "House Sales" = stats::setNames(sale_models, paste0("(", seq_len(k), ")")),
    "House Rentals" = stats::setNames(rent_models, paste0("(", k + seq_len(k), ")"))
  )
}

significance_stars <- function(p_value) {
  if (p_value < 0.01) return("***")
  if (p_value < 0.05) return("**")
  if (p_value < 0.1) return("*")
  ""
}

#' Compact LaTeX table: rows are variants, columns are coefficients
#'
#' @param cells Tibble with `block`, `row`, `col` (1..k), `estimate`,
#'   `std_error`, `p_value`. Blocks and rows print in order of appearance.
#' @param header Character vector of LaTeX header lines (each ending in \\\\).
#' @param n_header Number of header lines.
#' @param notes Note text (single backslashes, as in a .tex file).
write_compact_table <- function(cells, header, n_header, caption, label, notes, path,
                                spec_extra = character(), show_n = FALSE) {
  k <- max(cells$col)
  stopifnot(!anyDuplicated(cells[c("block", "row", "col")]))
  body <- character()
  block_rows <- integer()
  for (b in unique(cells$block)) {
    in_block <- cells[cells$block == b, ]
    block_rows <- c(block_rows, n_header + length(body) + 1L)
    body <- c(body, paste0("\\textbf{", b, "}", strrep(" &", k), " \\\\"))
    for (r in unique(in_block$row)) {
      x <- in_block[in_block$row == r, ]
      ests <- ses <- rep("", k)
      stars <- vapply(x$p_value, significance_stars, "")
      ests[x$col] <- sprintf("%.4f%s", x$estimate, stars)
      ses[x$col] <- sprintf("(%.4f)", x$std_error)
      body <- c(body,
                paste(c(r, ests), collapse = " & ") |> paste("\\\\"),
                paste(c("", ses), collapse = " & ") |> paste("\\\\"))
    }
    if (show_n) {
      # One N per column, as a range when the rows of the block differ
      ns <- rep("", k)
      for (j in unique(in_block$col)) {
        n <- range(in_block$nobs[in_block$col == j])
        ns[j] <- if (n[1] == n[2]) format(n[1], big.mark = ",")
                 else paste0(format(n[1], big.mark = ","), "--", format(n[2], big.mark = ","))
      }
      body <- c(body, paste(c("Observations", ns), collapse = " & ") |> paste("\\\\"))
    }
  }
  n_rows <- n_header + length(body)
  latex <- c(
    "\\begin{table}[H]", "\\centering", "\\begin{talltblr}[",
    paste0("caption={", caption, "},"), paste0("label={", label, "},"),
    paste0("note{}={\\footnotesize{\\textbf{Notes:} ", notes,
           " *** p<0.01, ** p<0.05, * p<0.1.}},"),
    "]", "{", "colsep=3pt,", "cells={font=\\fontsize{8pt}{9pt}\\selectfont},",
    paste0("colspec={l", strrep(" X[c]", k), "},"),
    sprintf("hline{1}={1-%d}{solid, black, 0.08em},", k + 1L),
    sprintf("hline{%d}={1-%d}{solid, black, 0.05em},", n_header + 1L, k + 1L),
    sprintf("hline{%d}={1-%d}{solid, black, 0.08em},", n_rows + 1L, k + 1L),
    # Full-width block titles, read as panel labels by convert_paper_tables_to_beamer.py
    sprintf("cell{%d}{1}={c=%d}{halign=l},", block_rows, k + 1L),
    spec_extra,
    "}", header, body, "\\end{talltblr}", "\\end{table}"
  )
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  writeLines(latex, path)
  cat(sprintf("Table exported to: %s\n", path))
  invisible(path)
}

TREND_NOTE <- paste0(
  "Near $\\\\times$ trend interacts the near indicator with quarterly linear time, centred on ",
  "2022 Q3 and measured in years. "
)

SAS_TIMING <- "from January 2021 to the end of the quarter before the transaction quarter"
SAS_PERIOD <- "2021 Q2--2024 Q4 for sales and 2021 Q2--2023 Q4 for rentals"
SAS_WINDOW_PERIOD <- "2022 Q1--2024 Q4 for sales and 2022 Q1--2023 Q4 for rentals"
