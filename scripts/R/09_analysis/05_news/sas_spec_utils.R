# ==============================================================================
# SAS Specification Utilities
# ==============================================================================
#
# Purpose: Provide the attention series, estimation samples, column layouts,
#          estimation, and table helpers shared by the Surfers Against Sewage
#          (SAS) public-attention analyses.
#
# Author: Thoriq Akbar
# Date: 2026-12-07
#
# ==============================================================================

# Source utils_table_formatting.R and extensive_margin_news_utils.R first.

source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)


# ==============================================================================
# 1. Attention Series and Time Variables
# ==============================================================================

# Trend centred on 2022 Q3, the Google Trends peak
TREND_CENTRE_QTR_ID <- 7L

SAS_WINDOWS <- c(1L, 2L, 4L)

#' National SAS notifications by transaction quarter
#'
#' Logs of the stock from January 2021 and of the trailing 1-, 2-, and 4-quarter
#' counts, all through the end of the quarter before the transaction quarter.
#'
#' @param path Path to `sas_national_monthly.parquet`.
#' @param count_col Monthly count: `notif_count` or `notif_count_codebook`.
#' @return Tibble with `qtr_id`, `log_cum_notif`, and `log_notif_<k>q`.
load_sas_national_quarterly <- function(path, count_col = "notif_count") {
  out <- arrow::read_parquet(path) |>
    dplyr::filter(.data$scope == "england") |>
    dplyr::transmute(year = .data$year, month = (.data$month_id - 1L) %% 12L + 1L,
                     article_count = .data[[count_col]]) |>
    build_quarterly_article_series(origin = as.Date("2021-01-01"),
                                   end = as.Date("2024-12-01"), windows = SAS_WINDOWS)
  # The pre-2021 feed is incomplete, so windows reaching before 2021 are missing
  for (w in SAS_WINDOWS) {
    out[[paste0("log_articles_", w, "q")]][out$qtr_id <= w] <- NA_real_
  }
  out |>
    dplyr::select("qtr_id", log_cum_notif = "log_cumulative_articles",
                  dplyr::matches("^log_articles_[0-9]q$")) |>
    dplyr::rename_with(~ sub("articles", "notif", .x))
}

#' Add district, calendar, and trend variables used by the FE specifications
#'
#' @param data Estimation sample with `lsoa`, `month_id`, and `qtr_id`.
#' @return `data` with `lad`, `year`, `quarter`, and `t_c`.
add_time_vars <- function(data) {
  data |>
    add_district_year() |>
    dplyr::mutate(t_c = (.data$qtr_id - TREND_CENTRE_QTR_ID) / 4)
}


# ==============================================================================
# 2. Estimation Samples
# ==============================================================================

MARKETS <- list(
  sales = list(
    id_col = "house_id",
    price_col = "price",
    controls = c("property_type", "old_new", "duration"),
    end_month_id = 48L,
    transactions_path = here::here("data", "processed", "house_price.parquet"),
    lookup_path = here::here("data", "processed", "spill_house_lookup.parquet"),
    cross_section_path = here::here(
      "data", "processed", "cross_section", "sales", "prior_to_sale"
    )
  ),
  rentals = list(
    id_col = "rental_id",
    price_col = "listing_price",
    controls = c("property_type", "bedrooms", "bathrooms"),
    end_month_id = 36L,  # no 2024 rental data
    transactions_path = here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
    lookup_path = here::here("data", "processed", "zoopla", "spill_rental_lookup.parquet"),
    cross_section_path = here::here(
      "data", "processed", "cross_section", "rentals", "prior_to_rental"
    )
  )
)

#' Apply a function to each market name, returning a list named by market
map_markets <- function(f, ...) {
  purrr::map(purrr::set_names(names(MARKETS)), f, ...)
}

#' Load the transactions of both markets for the study period
load_transactions <- function() {
  cat("Loading sales and rental transactions...\n")
  list(
    sales = load_sales_transactions(MARKETS$sales$transactions_path),
    rentals = load_rental_transactions(MARKETS$rentals$transactions_path)
  ) |>
    purrr::imap(function(d, market) {
      dplyr::filter(d, .data$month_id >= 1L, .data$month_id <= MARKETS[[market]]$end_month_id)
    })
}

#' Keep transactions with a price, a location, and every control
#'
#' @return `data` with `log_price` and the property identifier as `id`.
keep_complete_transactions <- function(data, market) {
  spec <- MARKETS[[market]]
  data |>
    dplyr::rename(id = dplyr::all_of(spec$id_col)) |>
    dplyr::mutate(log_price = log(.data[[spec$price_col]])) |>
    dplyr::filter(
      dplyr::if_all(
        dplyr::all_of(c("lsoa", "latitude", "longitude", spec$controls)), ~ !is.na(.x)
      ),
      is.finite(.data$log_price)
    )
}

#' Transactions within `rad` metres of an overflow, with prior spill exposure
build_intensive_sample <- function(market, rad, transactions) {
  spec <- MARKETS[[market]]
  arrow::open_dataset(spec$cross_section_path) |>
    dplyr::filter(.data$radius == rad) |>
    dplyr::select(dplyr::all_of(c(spec$id_col, "spill_count_weekly_avg", "n_spill_sites"))) |>
    dplyr::collect() |>
    dplyr::filter(.data$n_spill_sites > 0L, !is.na(.data$spill_count_weekly_avg)) |>
    dplyr::inner_join(transactions[[market]], by = spec$id_col) |>
    keep_complete_transactions(market)
}

#' Transactions in the near and far bands around the nearest overflow
#'
#' @param lookups Nearest distances by market, from `load_nearest_distances()`.
build_near_far_sample <- function(market, comparison, transactions, lookups) {
  build_extensive_margin_sample(
    transactions[[market]], lookups[[market]], MARKETS[[market]]$id_col, comparison
  ) |>
    keep_complete_transactions(market)
}

#' Distance from each property to its nearest overflow, by market
load_nearest_distances <- function(max_distance) {
  purrr::map(MARKETS, function(spec) {
    load_nearest_distance_lookup(spec$lookup_path, spec$id_col, max_distance)
  })
}

#' Set factor levels and time variables once the sample is final
finalise_sample <- function(data, market) {
  standardise <- if (market == "sales") standardise_sales_estimation_data
                 else standardise_rental_estimation_data
  add_time_vars(standardise(data))
}


# ==============================================================================
# 3. Column Layouts
# ==============================================================================

#' One table column: property controls and location/time FE
spec_column <- function(id, controls, loc = "", time = "", lad_year = FALSE) {
  list(id = id, controls = controls, loc = loc, time = time, lad_year = lad_year)
}

# Columns of the main tables, repeated for each market
MAIN_COLUMNS <- list(
  spec_column("none", controls = FALSE),
  spec_column("ctrl", controls = TRUE),
  spec_column("msoa", controls = TRUE, loc = "msoa"),
  spec_column("lsoa", controls = TRUE, loc = "lsoa"),
  spec_column("lsoa_lad_year", controls = TRUE, loc = "lsoa", lad_year = TRUE),
  spec_column("lsoa_lad_year_q", controls = TRUE, loc = "lsoa",
              time = time_fe(area_year = TRUE), lad_year = TRUE)
)
PREFERRED_COLUMN <- "lsoa_lad_year_q"
# Columns with location FE, used by the compact robustness tables
FE_COLUMNS <- purrr::keep(MAIN_COLUMNS, ~ nzchar(.x$loc))

TIME_FE_LABELS <- c(
  "year" = "Year",
  "year + quarter" = "Year + calendar quarter",
  "quarter" = "Calendar quarter",
  "qtr_id" = "Year-quarter"
)

# Time FE alternatives, alone and by district
TIME_FE_GRID <- c(
  "Year" = "year",
  "Year + calendar quarter" = "year + quarter",
  "Year-quarter" = "qtr_id",
  "District $\\times$ year" = "lad^year",
  "District $\\times$ year + calendar quarter" = "lad^year + quarter",
  "District $\\times$ year-quarter" = "lad^qtr_id"
)

#' Block label of a column, e.g. "LSOA + district x year + calendar quarter FE"
fe_block_label <- function(col) {
  parts <- c(toupper(col$loc), if (col$lad_year) "district $\\times$ year",
             if (nzchar(col$time)) tolower(TIME_FE_LABELS[[col$time]]))
  paste(paste(parts, collapse = " + "), "FE")
}

FE_BLOCKS <- stats::setNames(vapply(FE_COLUMNS, fe_block_label, ""),
                             vapply(FE_COLUMNS, `[[`, "", "id"))

#' One column per TIME_FE_GRID alternative, with location FE at `loc`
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


# ==============================================================================
# 4. Estimation
# ==============================================================================

#' Fit every column of a layout for one market
#'
#' Main effects absorbed by the FE are dropped by fixest as collinear.
fit_columns <- function(data, market, core, columns) {
  models <- lapply(columns, function(col) {
    rhs <- paste(c(core, if (col$controls) MARKETS[[market]]$controls), collapse = " + ")
    fml <- stats::as.formula(paste("log_price ~", rhs, column_fe(col)))
    fixest::feols(fml, data = data, vcov = spatial_vcov())
  })
  stats::setNames(models, vapply(columns, `[[`, "", "id"))
}

#' Tidy selected coefficients from a list of models, with `...` as extra columns
tidy_columns <- function(models, terms, ...) {
  purrr::imap_dfr(models, function(model, id) {
    coef_table <- fixest::coeftable(model)
    present <- intersect(terms, rownames(coef_table))
    tibble::tibble(
      ...,
      column = id,
      term = present,
      estimate = unname(coef_table[present, "Estimate"]),
      std_error = unname(coef_table[present, "Std. Error"]),
      p_value = unname(coef_table[present, "Pr(>|t|)"]),
      nobs = stats::nobs(model)
    )
  })
}

#' Fit every column of a layout for both markets
fit_both <- function(samples, core, columns) {
  purrr::imap(samples, function(d, m) fit_columns(d, m, core, columns))
}

tidy_both <- function(models, terms, ...) {
  purrr::imap_dfr(models, function(ms, m) tidy_columns(ms, terms, market = m, ...))
}

#' Fit and tidy one column at a time, so the models are not held in memory
estimate_both <- function(samples, core, columns, terms, ...) {
  purrr::imap_dfr(samples, function(d, m) {
    purrr::map_dfr(columns, function(col) {
      tidy_columns(fit_columns(d, m, core, list(col)), terms, market = m, ...)
    })
  })
}


# ==============================================================================
# 5. Table Helpers
# ==============================================================================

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
  ifelse(p_value < 0.01, "***", ifelse(p_value < 0.05, "**", ifelse(p_value < 0.1, "*", "")))
}

#' Write a two-market table with the MAIN_COLUMNS layout
#'
#' @param models Models by market, from `fit_both()`.
#' @param notes Note text (double backslashes). The standard-error and stars
#'   notes are added here.
export_two_market_table <- function(models, coef_map, title, label, notes, path) {
  table_latex <- modelsummary::modelsummary(
    market_panels(models$sales, models$rentals),
    shape = "cbind", output = "latex", escape = FALSE,
    estimate = "{estimate}{stars}", statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table, coef_map = coef_map,
    gof_map = tibble::tribble(
      ~raw, ~clean, ~fmt,
      "nobs", "Observations", 0,
      "adj.r.squared", "Adj. R-squared", 3
    ),
    add_rows = columns_add_rows(MAIN_COLUMNS), notes = " ", title = title
  )
  table_latex <- fit_tblr_latex(
    table_latex,
    label = label,
    notes = paste0(
      "note{}={\\\\footnotesize{\\\\textbf{Notes:} ", notes, spatial_se_note(),
      " *** p<0.01, ** p<0.05, * p<0.1.}},"
    )
  )
  ensure_output_dir(path)
  writeLines(table_latex, path)
  cat(sprintf("LaTeX table exported to: %s\n", path))
}

#' Full near-far table for one attention measure
#'
#' @param measure Measure name in the coefficient labels.
#' @param title_measure,title_extra Measure and variant names in the title.
#' @param measure_note Definition of the measure and sample, for the notes.
export_near_far_table <- function(models, comparison, measure, title_measure, measure_note,
                                  label, path, title_extra = "", period = SAS_PERIOD) {
  log_measure <- paste0("$\\log (\\text{", measure, "})$")
  export_two_market_table(
    models,
    coef_map = c(
      "near_bin" = "Near bin",
      "attention" = log_measure,
      "near_bin:attention" = paste0("{Near bin \\\\ $\\times$ ", log_measure, "}"),
      "near_bin:t_c" = "{Near bin \\\\ $\\times$ trend}"
    ),
    title = paste0(
      "Effect of Overflow Proximity on Property Values: ", title_measure, " (",
      comparison$comparison_label, if (nzchar(title_extra)) paste0(", ", title_extra), ")"
    ),
    label = label,
    notes = paste0(
      comparison_note_text(comparison), "The sample covers ", period, ". ", OUTCOME_NOTE,
      "Near bin is an indicator equal to one for properties in the ",
      comparison$near_band_label, " band and zero for properties in the ",
      comparison$far_band_label, " band. ",
      measure_note, TREND_NOTE, CONTROLS_NOTE
    ),
    path = path
  )
}

#' Write a compact two-market LaTeX table, with rows grouped in titled blocks
#'
#' House sales take the first half of the columns and rentals the second.
#'
#' @param cells Tibble with `block`, `row`, `col` (1..k), `estimate`,
#'   `std_error`, `p_value`, and `nobs` if `show_n`. Blocks and rows print in
#'   order of appearance.
#' @param col_labels Column labels of one market, repeated for the other.
#' @param notes Note text (single backslashes, as in a .tex file).
write_compact_table <- function(cells, col_labels, caption, label, notes, path,
                                show_n = FALSE) {
  n_labels <- length(col_labels)
  k <- 2L * n_labels
  pad <- strrep(" &", n_labels - 1L)
  header <- c(
    paste0("& House Sales", pad, " & House Rentals", pad, " \\\\"),
    paste0("& ", paste(rep(col_labels, 2L), collapse = " & "), " \\\\")
  )
  n_header <- length(header)
  body <- character()
  block_rows <- integer()
  for (b in unique(cells$block)) {
    in_block <- cells[cells$block == b, ]
    block_rows <- c(block_rows, n_header + length(body) + 1L)
    body <- c(body, paste0("\\textbf{", b, "}", strrep(" &", k), " \\\\"))
    for (r in unique(in_block$row)) {
      x <- in_block[in_block$row == r, ]
      ests <- ses <- rep("", k)
      ests[x$col] <- sprintf("%.4f%s", x$estimate, significance_stars(x$p_value))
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
    paste0("note{}={\\footnotesize{\\textbf{Notes:} ", notes, " ", spatial_se_note(),
           " *** p<0.01, ** p<0.05, * p<0.1.}},"),
    "]", "{", "colsep=3pt,", "cells={font=\\fontsize{8pt}{9pt}\\selectfont},",
    paste0("colspec={l", strrep(" X[c]", k), "},"),
    sprintf("hline{1}={1-%d}{solid, black, 0.08em},", k + 1L),
    sprintf("hline{%d}={1-%d}{solid, black, 0.05em},", n_header + 1L, k + 1L),
    sprintf("hline{%d}={1-%d}{solid, black, 0.08em},", n_rows + 1L, k + 1L),
    # Full-width block titles, read as panel labels by convert_paper_tables_to_beamer.py
    sprintf("cell{%d}{1}={c=%d}{halign=l},", block_rows, k + 1L),
    sprintf("cell{1}{%d}={c=%d}{halign=c},", c(2L, n_labels + 2L), n_labels),
    "}", header, body, "\\end{talltblr}", "\\end{table}"
  )
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  writeLines(latex, path)
  cat(sprintf("Table exported to: %s\n", path))
  invisible(path)
}

#' Spills x attention across radii, one block per location-FE column
export_radius_table <- function(estimates, radii, caption, label, notes, path) {
  estimates |>
    dplyr::filter(
      .data$term == "spill_count_weekly_avg:attention", .data$column %in% names(FE_BLOCKS)
    ) |>
    dplyr::mutate(
      block = FE_BLOCKS[.data$column],
      row = "Spills per week $\\times$ $A$",
      col = (.data$market == "rentals") * length(radii) + match(.data$radius, radii)
    ) |>
    dplyr::arrange(match(.data$column, names(FE_BLOCKS))) |>
    write_compact_table(paste0(radii, "m"), caption, label, notes, path, show_n = TRUE)
}

#' Near x attention across sample variants, one block per location-FE column
#'
#' @param variants Column labels, named by `variant` in `estimates`.
export_variant_table <- function(estimates, variants, caption, label, notes, path) {
  estimates |>
    dplyr::filter(
      .data$term == "near_bin:attention", .data$column %in% names(FE_BLOCKS),
      .data$table != "time_fe", .data$variant %in% names(variants)
    ) |>
    dplyr::mutate(
      block = FE_BLOCKS[.data$column],
      row = "Near $\\times$ $A$",
      col = (.data$market == "rentals") * length(variants) + match(.data$variant, names(variants))
    ) |>
    dplyr::arrange(match(.data$column, names(FE_BLOCKS))) |>
    write_compact_table(variants, caption, label, notes, path, show_n = TRUE)
}

#' Near x attention and Near x trend under every TIME_FE_GRID alternative
#'
#' @param measure_note Definition of the attention measure, for the notes.
export_time_fe_table <- function(estimates, caption, label, measure_note, path) {
  estimates |>
    dplyr::filter(.data$table == "time_fe", .data$term != "attention") |>
    dplyr::mutate(
      fe = sub("^[a-z]+_", "", .data$column),
      block = paste(toupper(sub("_.*", "", .data$column)), "FE"),
      row = names(TIME_FE_GRID)[match(.data$fe, TIME_FE_GRID)],
      col = (.data$market == "rentals") * 2L + (.data$term == "near_bin:t_c") + 1L
    ) |>
    write_compact_table(
      c("Near $\\times$ $A$", "Near $\\times$ trend"), caption, label,
      notes = paste0(
        "Each row is a separate regression of the main specification (Near, $A$, Near $\\times$ ",
        "$A$, Near $\\times$ trend, property controls) with the stated location and time fixed ",
        "effects. District is the local authority district, taken from the LSOA name. Calendar ",
        "quarter is the quarter of the year (1 to 4). $A$ is ", measure_note, "."
      ),
      path = path
    )
}


# ==============================================================================
# 6. Shared Note Text
# ==============================================================================

TREND_NOTE <- paste0(
  "Near $\\\\times$ trend interacts the near indicator with quarterly linear time, centred on ",
  "2022 Q3 and measured in years. "
)

SAS_TIMING <- "from January 2021 to the end of the quarter before the transaction quarter"
SAS_PERIOD <- "2021 Q2--2024 Q4 for sales and 2021 Q2--2023 Q4 for rentals"
SAS_WINDOW_PERIOD <- "2022 Q1--2024 Q4 for sales and 2022 Q1--2023 Q4 for rentals"

OUTCOME_NOTE <- sprintf(
  paste0("The dependent variable is the log transaction price for sales (columns 1--%d) or the ",
         "log weekly asking rent for rentals (columns %d--%d). "),
  length(MAIN_COLUMNS), length(MAIN_COLUMNS) + 1L, 2L * length(MAIN_COLUMNS)
)
CONTROLS_NOTE <- paste0(
  "Property controls include type, new build status, and tenure for sales, and type, bedrooms, ",
  "and bathrooms for rentals. "
)

SAS_CODEBOOK_NOTE <- paste0(
  "Notifications are reconstructed from SAS spill records under the rule in the SAS codebook: a ",
  "spill sends a notification unless one was sent for the same location in the preceding 48 ",
  "hours, for every company and with no minimum spill duration. "
)
SAS_MEASURE_DEFINITION <- paste0(
  "$\\\\log (\\\\text{SAS notifications})$ is the natural logarithm of the cumulative number of ",
  "Surfers Against Sewage subscriber notifications at Safer Seas and Rivers Service locations in ",
  "England ", SAS_TIMING, ". "
)
SAS_MEASURE_NOTE <- paste0(
  SAS_MEASURE_DEFINITION,
  "Notifications are reconstructed from SAS spill records: an alert ",
  "stays live until 48 hours after a spill ends and a notification is sent only when a spill ",
  "starts while no alert is live (spills without a recorded end, or recorded as lasting over 30 ",
  "days, are live for 48 hours from their start, and Yorkshire Water spills with a recorded ",
  "duration under 5 minutes are excluded). ",
  "Southern Water, whose alerts are model-based, uses a 24-hour window from the last ",
  "notification. "
)
