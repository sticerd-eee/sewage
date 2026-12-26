# ==============================================================================
# SAS Specification Utilities
# ==============================================================================
#
# Purpose: Provide the attention series, estimation samples, regression formulas,
#          estimation, and table helpers shared by the Surfers Against Sewage
#          (SAS) public-attention analyses.
#
# Calling scripts first source utils_table_formatting.R and
# extensive_margin_news_utils.R.
#
# Author: Thoriq Akbar
# Date: 2026-12-07
#
# ==============================================================================

source(here::here("scripts", "R", "09_analysis", "utils_exposure_sample.R"), local = TRUE)


# ==============================================================================
# 1. Attention Series and Time Variables
# ==============================================================================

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
#' @return `data` with `lad`, `year`, `quarter`, and `trend`.
add_time_vars <- function(data) {
  data |>
    add_district_year() |>
    dplyr::mutate(trend = (.data$qtr_id - 1) / 4)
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
    transactions_path = here::here("data", "processed", "transactions", "sales.parquet"),
    lookup_path = here::here("data", "processed", "proximity", "sales_site_group_pairs_within_10km.parquet"),
    cross_section_path = here::here(
      "data", "processed", "analysis_datasets", "cross_section", "sales", "prior_to_sale"
    )
  ),
  rentals = list(
    id_col = "rental_id",
    price_col = "listing_price",
    controls = c("property_type", "bedrooms", "bathrooms"),
    end_month_id = 36L,  # no 2024 rental data
    transactions_path = here::here("data", "processed", "transactions", "rentals.parquet"),
    lookup_path = here::here("data", "processed", "proximity", "rentals_site_group_pairs_within_10km.parquet"),
    cross_section_path = here::here(
      "data", "processed", "analysis_datasets", "cross_section", "rentals", "prior_to_rental"
    )
  )
)

#' Apply a function to each market name, returning a list named by market
map_markets <- function(f, ...) {
  purrr::map(purrr::set_names(names(MARKETS)), f, ...)
}

#' Load the transactions of both markets
#'
#' @param intensive Leave the study-period filter to the radius sample builder.
load_transactions <- function(intensive = FALSE) {
  cat("Loading sales and rental transactions...\n")
  if (intensive) {
    return(purrr::map(MARKETS, function(spec) load_news_transactions(spec$transactions_path)))
  }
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
#'
#' Drops transactions with missing exposure, which marks unknown spill evidence
#' at an overflow within the radius.
#'
#' @param quarter_data Optional national notification series keyed by quarter.
#'
#' @return Tibble with `log_price` and the property identifier as `id`.
build_intensive_sample <- function(market, rad, transactions, quarter_data = NULL) {
  build_radius_sample(
    market = market,
    radius_m = rad,
    window = "prior",
    exposure_path = MARKETS[[market]]$cross_section_path,
    transactions = transactions[[market]],
    exposure_columns = c(
      count = "spill_count_weekly_avg", hours = "spill_hrs_weekly_avg", "n_spill_sites"
    ),
    quarter_data = quarter_data,
    spatial_policy = "any_overflow",
    calendar = "month",
    trend = TRUE
  ) |>
    dplyr::rename(id = dplyr::all_of(MARKETS[[market]]$id_col))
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
# 3. Regression Formulas
# ==============================================================================

# Title suffixes of the main table and its two companions, by layout
TITLE_SUFFIXES <- c(
  main = "",
  lsoa = ": LSOA Fixed Effects",
  district_year = ": District-by-Year Fixed Effects"
)

# Block titles of the compact robustness tables: the headline column under MSOA
# and LSOA effects
HEADLINE_BLOCKS <- stats::setNames(
  c("MSOA + year FE", "LSOA + year FE"), paste0(c("main_", "lsoa_"), HEADLINE_COLUMN)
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

#' Formulas of one `spec_columns()` layout by market, named e.g. "main_5"
layout_formulas <- function(core, layout = "main", year_trend = FALSE) {
  map_markets(function(m) {
    controls <- paste(MARKETS[[m]]$controls, collapse = " + ")
    formulas <- spec_formulas("log_price", core, controls, layout, year_trend)
    stats::setNames(formulas, paste0(layout, "_", seq_along(formulas)))
  })
}

#' Headline column under MSOA and LSOA effects, by market
headline_formulas <- function(core, year_trend = FALSE) {
  purrr::map2(
    layout_formulas(core, "main", year_trend), layout_formulas(core, "lsoa", year_trend), c
  ) |>
    purrr::map(~ .x[names(HEADLINE_BLOCKS)])
}

#' Every TIME_FE_GRID alternative with MSOA and LSOA effects, by market
#'
#' fixest drops the linear trend where the time effects absorb it.
grid_formulas <- function(core) {
  fe <- c(paste("msoa +", TIME_FE_GRID), paste("lsoa +", TIME_FE_GRID))
  names(fe) <- sub(" + ", "_", fe, fixed = TRUE)
  map_markets(function(m) {
    rhs <- paste(c(core, MARKETS[[m]]$controls, "trend"), collapse = " + ")
    lapply(fe, function(x) stats::as.formula(paste("log_price ~", rhs, "|", x)))
  })
}


# ==============================================================================
# 4. Estimation
# ==============================================================================

#' Fit a named list of formulas for one market
#'
#' Main effects absorbed by the FE are dropped by fixest as collinear.
fit_columns <- function(data, formulas) {
  lapply(formulas, function(formula) {
    fixest::feols(formula, data = data, vcov = spatial_vcov())
  })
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

#' Fit the formulas of both markets
fit_both <- function(samples, formulas) {
  purrr::imap(samples, function(d, m) fit_columns(d, formulas[[m]]))
}

#' Fit the main layout and its two companions, as a list named by layout
fit_layouts <- function(samples, core, year_trend = FALSE) {
  purrr::map(purrr::set_names(names(TITLE_SUFFIXES)), function(layout) {
    fit_both(samples, layout_formulas(core, layout, year_trend))
  })
}

#' Tidy selected coefficients from the models of both markets
tidy_both <- function(models, terms, ...) {
  purrr::imap_dfr(models, function(ms, m) tidy_columns(ms, terms, market = m, ...))
}

#' Fit and tidy one column at a time, so the models are not held in memory
estimate_both <- function(samples, formulas, terms, ...) {
  purrr::imap_dfr(samples, function(d, m) {
    purrr::map_dfr(names(formulas[[m]]), function(id) {
      tidy_columns(fit_columns(d, formulas[[m]][id]), terms, market = m, ...)
    })
  })
}


# ==============================================================================
# 5. Table Helpers
# ==============================================================================

#' Panels for modelsummary(shape = "cbind"), numbered across both markets
market_panels <- function(sale_models, rent_models) {
  k <- length(sale_models)
  list(
    "House Sales" = stats::setNames(sale_models, paste0("(", seq_len(k), ")")),
    "House Rentals" = stats::setNames(rent_models, paste0("(", k + seq_len(k), ")"))
  )
}

#' Write a two-market table with one `spec_columns()` layout
#'
#' @param models Models by market, from `fit_both()`.
#' @param layout Layout of `spec_columns()`. The companion layouts add their
#'   suffix to `title`, `label`, and `path`.
#' @param notes Note text (double backslashes). The trend, standard-error, and
#'   stars notes are added here.
#' @param year_trend Whether the regressions include Near x trend, with the
#'   common trend kept beside year effects.
export_two_market_table <- function(models, layout, coef_map, title, label, notes, path,
                                    year_trend = FALSE) {
  suffix <- if (layout == "main") "" else paste0("_", layout)
  path <- sub("\\.tex$", paste0(suffix, ".tex"), path)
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
    add_rows = spec_add_rows(layout, year_trend = year_trend), notes = " ",
    title = paste0(title, TITLE_SUFFIXES[[layout]])
  )
  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0(label, gsub("_", "-", suffix)),
    notes = paste0(
      "note{}={\\\\footnotesize{\\\\textbf{Notes:} ", notes,
      if (layout != "district_year" || year_trend) paste0(spec_trend_note(), " "),
      if (year_trend) paste0(near_trend_note(), " "),
      spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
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
                                  label, path, layout = "main", title_extra = "",
                                  period = SAS_PERIOD) {
  log_measure <- paste0("$\\log (\\text{", measure, "})$")
  export_two_market_table(
    models, layout,
    coef_map = c(
      "near_bin" = "Near bin",
      "attention" = log_measure,
      "near_bin:attention" = paste0("{Near bin \\\\ $\\times$ ", log_measure, "}"),
      "near_bin:trend" = "{Near bin \\\\ $\\times$ trend}"
    ),
    title = paste0(
      "Effect of Overflow Proximity on Property Values: ", title_measure, " (",
      comparison$comparison_label, if (nzchar(title_extra)) paste0(", ", title_extra), ")"
    ),
    label = label,
    notes = paste0(
      comparison_note_text(comparison), "The sample covers ", period, ". ", outcome_note(layout),
      "Near bin is an indicator equal to one for properties in the ",
      comparison$near_band_label, " band and zero for properties in the ",
      comparison$far_band_label, " band. ",
      measure_note, CONTROLS_NOTE
    ),
    path = path,
    year_trend = TRUE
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

#' Spills x attention across radii, one block per headline column
export_radius_table <- function(estimates, radii, caption, label, notes, path) {
  estimates |>
    dplyr::filter(
      .data$term == "spill_count_weekly_avg:attention", .data$column %in% names(HEADLINE_BLOCKS)
    ) |>
    dplyr::mutate(
      block = HEADLINE_BLOCKS[.data$column],
      row = "Spills per week $\\times$ $A$",
      col = (.data$market == "rentals") * length(radii) + match(.data$radius, radii)
    ) |>
    dplyr::arrange(match(.data$column, names(HEADLINE_BLOCKS))) |>
    write_compact_table(paste0(radii, "m"), caption, label, notes, path, show_n = TRUE)
}

#' Near x attention across sample variants, one block per headline column
#'
#' @param variants Column labels, named by `variant` in `estimates`.
export_variant_table <- function(estimates, variants, caption, label, notes, path) {
  estimates |>
    dplyr::filter(
      .data$term == "near_bin:attention", .data$column %in% names(HEADLINE_BLOCKS),
      .data$table != "time_fe", .data$variant %in% names(variants)
    ) |>
    dplyr::mutate(
      block = HEADLINE_BLOCKS[.data$column],
      row = "Near $\\times$ $A$",
      col = (.data$market == "rentals") * length(variants) + match(.data$variant, names(variants))
    ) |>
    dplyr::arrange(match(.data$column, names(HEADLINE_BLOCKS))) |>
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
      col = (.data$market == "rentals") * 2L + (.data$term == "near_bin:trend") + 1L
    ) |>
    write_compact_table(
      c("Near $\\times$ $A$", "Near $\\times$ trend"), caption, label,
      notes = paste0(
        "Each row reports separate regressions for sales and rentals of the main specification (Near, $A$, Near $\\times$ ",
        "$A$, Near $\\times$ trend, property controls) with the stated location and time fixed ",
        "effects, and a linear time trend where the time effects do not absorb it. ",
        spec_trend_note(), " District is the local authority district, taken from the LSOA name. ",
        "Calendar quarter is the quarter of the year (1 to 4). $A$ is ", measure_note, "."
      ),
      path = path
    )
}


# ==============================================================================
# 6. Shared Note Text
# ==============================================================================

SAS_TIMING <- "from January 2021 to the end of the quarter before the transaction quarter"
SAS_PERIOD <- "2021 Q2--2024 Q4 for sales and 2021 Q2--2023 Q4 for rentals"
SAS_WINDOW_PERIOD <- "2022 Q1--2024 Q4 for sales and 2022 Q1--2023 Q4 for rentals"

#' Describe the outcome and the columns of each market for one layout
outcome_note <- function(layout) {
  n <- nrow(spec_columns(layout))
  sprintf(
    paste0("The dependent variable is the log transaction price for sales (columns 1--%d) or the ",
           "log weekly asking rent for rentals (columns %d--%d). "),
    n, n + 1L, 2L * n
  )
}

CONTROLS_NOTE <- paste0(
  "Property controls include type, new build status, and tenure for sales, and type, bedrooms, ",
  "and bathrooms for rentals. "
)

# The notification rules are applied in clean_sas_alerts.R.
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
