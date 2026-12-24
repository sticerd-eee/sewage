# ==============================================================================
# Long-Run Repeat-Property Near-Far Attention Regressions
# ==============================================================================
#
# Purpose: Estimate whether public attention to sewage spills changes the price
#          gap between repeat-observed properties near to and far from the
#          nearest sewage overflow.
#
# Author: Jacopo Olivieri
# Date: 2026-09-24
#
# Inputs:
#   - data/processed/house_price_long_run.parquet
#   - data/processed/zoopla/zoopla_rentals_long_run.parquet
#   - data/processed/repeated_transactions/repeated_sales.parquet
#   - data/processed/repeated_transactions/repeated_rentals.parquet
#   - data/processed/site_nearest_long_run.parquet
#   - data/processed/lexis_nexis/monthly_search_hits.parquet
#   - scripts/R/09_analysis/05_news/attention_repeat_sample_utils.R
#
# Outputs:
#   - output/tables/did_attention_repeat_extensive.tex
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.",
       call. = FALSE)
}
source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
REQUIRED_PACKAGES <- c("arrow", "data.table", "dplyr", "fixest", "here", "modelsummary",
                       "tinytable")
check_required_packages(REQUIRED_PACKAGES)
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news",
                  "extensive_margin_news_utils.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news",
                  "long_run_repeat_panel_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  output_path = here::here("output", "tables", "did_attention_repeat_extensive.tex"),
  table_label = "tbl:did-attention-repeat-extensive",
  title = paste0(
    "Effect of Overflow Proximity on Repeat-Property Values: Long-Run Public Attention ",
    "(0-1000m vs 1000-2000m)"
  ),
  comparison = list(
    comparison_id = "1000_vs_1000_2000", comparison_label = "0-1000m vs 1000-2000m",
    near_min = 0L, near_max = 1000L, far_min = 1000L, far_max = 2000L
  ),
  lookup = here::here("data", "processed", "site_nearest_long_run.parquet"),
  articles = here::here("data", "processed", "lexis_nexis", "monthly_search_hits.parquet"),
  # The attention calendar runs from the first month of the stored article
  # series, so the log stock is defined and smooth over both market windows.
  calendar_start = as.Date("1989-03-01"),
  calendar_end = as.Date("2024-12-01"),
  # Attention measures in table order; each enters its own regression.
  attention = c("log_cumulative_articles", "post_march_2021", "post_august_2022"),
  # Column-header labels for the measures; braces let the label break over two lines.
  attention_labels = c(
    log_cumulative_articles = "{Log \\\\ Articles}",
    post_march_2021 = "{Post \\\\ Mar. 2021}",
    post_august_2022 = "{Post \\\\ Aug. 2022}"
  ),
  event_months = c(post_march_2021 = "2021-03-01", post_august_2022 = "2022-08-01"),
  fixed_effects = "repeat_id + year"
)

MARKETS <- list(
  sales = list(
    id = "house_id", date = "date_of_transfer", date_type = "timestamp_utc",
    price = "price", start = as.Date("1995-01-01"), end = as.Date("2024-12-31"),
    change_cols = "property_type",
    history = here::here("data", "processed", "house_price_long_run.parquet"),
    mapping = here::here("data", "processed", "repeated_transactions", "repeated_sales.parquet")
  ),
  rentals = list(
    id = "rental_id", date = "rented_est", date_type = "date",
    price = "listing_price", start = as.Date("2014-01-01"), end = as.Date("2023-12-31"),
    change_cols = c("property_type", "bedrooms", "bathrooms"),
    history = here::here("data", "processed", "zoopla", "zoopla_rentals_long_run.parquet"),
    mapping = here::here("data", "processed", "repeated_transactions", "repeated_rentals.parquet")
  )
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

# Quarterly attention calendar: the stored series holds only months with at
# least one article, so absent months are zero before the cumulative sum.
load_attention <- function() {
  monthly <- as.data.frame(arrow::read_parquet(
    CONFIG$articles, col_select = c("year", "month", "article_count")
  ))
  key <- sprintf("%04d-%02d", as.integer(monthly$year), as.integer(monthly$month))
  if (anyDuplicated(key) > 0L || anyNA(monthly$article_count)) {
    stop("Article series has duplicate year-month keys or missing counts.", call. = FALSE)
  }
  if (min(key) != format(CONFIG$calendar_start, "%Y-%m")) {
    stop("Article series starts at ", min(key), ", not at the calendar start.", call. = FALSE)
  }
  if (max(key) < format(CONFIG$calendar_end, "%Y-%m")) {
    stop("Article series ends at ", max(key), ", before the calendar end.", call. = FALSE)
  }
  calendar <- data.table::as.data.table(as.data.frame(build_quarterly_article_series(
    monthly, origin = CONFIG$calendar_start, end = CONFIG$calendar_end
  )))[, .(year_quarter, log_cumulative_articles)]
  for (measure in names(CONFIG$event_months)) {
    event_quarter <- date_year_quarter(as.Date(CONFIG$event_months[[measure]]))
    calendar[, (measure) := as.integer(year_quarter >= event_quarter)]
  }
  calendar
}

# Nearest-site lookup at unique-coordinate grain, with distance_m renamed to
# min_distance for build_extensive_margin_sample().
load_long_run_lookup <- function(path) {
  lookup <- as.data.frame(arrow::read_parquet(
    path, col_select = c("easting", "northing", "distance_m")
  ))
  data.table::setDT(lookup)
  data.table::setnames(lookup, "distance_m", "min_distance")
  if (anyDuplicated(lookup, by = c("easting", "northing")) > 0L ||
      any(!is.finite(lookup$min_distance))) {
    stop("Nearest-site lookup is not unique on coordinates or has non-finite distances.",
         call. = FALSE)
  }
  lookup
}

# Repeat panel for one market with the year-quarter index, calendar year and
# quarter, the common trend in years since 2021 Q1, and the three attention
# measures attached.
prepare_analysis_data <- function(market, attention, lookup, comparison) {
  dt <- build_long_run_repeat_panel(MARKETS[[market]], lookup, comparison)
  dt[, `:=`(
    year = data.table::year(date), quarter = data.table::quarter(date),
    year_quarter = date_year_quarter(date)
  )]
  dt[, trend := (year_quarter - year_quarter_index(2021L, 1L)) / 4]
  dt <- attention[dt, on = "year_quarter"]
  if (anyNA(dt$log_cumulative_articles)) {
    stop(market, ": observations outside the attention calendar.", call. = FALSE)
  }
  dt
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

# One regression per attention measure. The property fixed effects absorb the Near
# main effect, and every fit has a Near-specific linear trend. An indicator that
# switches on in a first quarter is constant within a year, so the year effects
# absorb it and it is not written.
fit_attention <- function(data, market, measure) {
  term <- paste0("near_bin:", measure)
  year_level <- measure %in% names(CONFIG$event_months) &&
    data.table::quarter(as.Date(CONFIG$event_months[[measure]])) == 1L
  rhs <- paste(if (year_level) term else paste(term, "+", measure), "+ near_bin:trend + trend")
  formula <- stats::as.formula(paste("log_price ~", rhs, "|", CONFIG$fixed_effects))
  model <- fixest::feols(formula, data = data, vcov = spatial_vcov())
  if (!is.finite(stats::coef(model)[term]) || !is.finite(fixest::se(model)[term])) {
    stop("Unidentified attention effect: ", market, " / ", term, call. = FALSE)
  }
  model
}

estimate_market <- function(market, data) {
  models <- lapply(CONFIG$attention, function(measure) fit_attention(data, market, measure))
  names(models) <- CONFIG$attention
  models
}


# ==============================================================================
# 4. Table Export
# ==============================================================================

# Wrap the numeric body cells in \num{}, as modelsummary does when it writes
# LaTeX directly; the tinytable route leaves them plain. Header rows are left
# untouched so the column numbers stay as printed.
wrap_siunitx <- function(lines) {
  body <- grep(" \\\\\\\\$", lines)
  first_row <- body[grepl("^[^&]*[^ &][^&]*&", lines[body])][1L]
  rows <- body[body >= first_row]
  number <- "-?[0-9]+\\.?[0-9]*"
  lines[rows] <- vapply(lines[rows], function(line) {
    cells <- trimws(strsplit(sub(" \\\\\\\\$", "", line), "&", fixed = TRUE)[[1L]])
    cells <- sub(paste0("^(", number, ")(\\**)$"), "\\\\num{\\1}\\2", cells)
    cells <- sub(paste0("^\\((", number, ")\\)$"), "(\\\\num{\\1})", cells)
    sub("^ & ", "& ", paste0(paste(cells, collapse = " & "), " \\\\"))
  }, character(1), USE.NAMES = FALSE)
  lines
}

export_table <- function(models, comparison) {
  # Every column estimates Near x A_t for the attention measure named in its
  # header line, and the A_t main effect where the fixed effects leave it.
  terms <- paste0("near_bin:", CONFIG$attention)
  coefficient_map <- c(
    stats::setNames(rep("$\\mathrm{Near}_i \\times A_t$", length(terms)), terms),
    "near_bin:trend" = "$\\mathrm{Near}_i \\times$ trend",
    stats::setNames(rep("$A_t$", length(CONFIG$attention)), CONFIG$attention)
  )
  flat <- c(models$sales, models$rentals)
  names(flat) <- sprintf("(%d)", seq_along(flat))
  n_sales <- length(models$sales)
  measure_labels <- unname(CONFIG$attention_labels[CONFIG$attention])

  yes <- rep("Yes", length(flat))
  add_rows <- as.data.frame(rbind(
    c("Property FE", yes),
    c("Linear time trend", yes),
    c("Time FE", rep("Year", length(flat)))
  ), stringsAsFactors = FALSE)
  names(add_rows) <- c("term", names(flat))
  attr(add_rows, "position") <- "coef_end"
  gof_map <- data.frame(
    raw = c("nobs", "adj.r.squared"),
    clean = c("Observations", "Adj. R-squared"),
    fmt = c(0, 3)
  )

  notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} ",
    "This table presents repeat-property estimates of how public attention to sewage spills ",
    "changes the price gap between properties near to and far from the nearest mapped ",
    "sewage overflow. The sample covers sales from January 2014 to December 2024 ",
    "(columns 1--3) and rentals from January 2014 to December 2023 (columns 4--6) in ",
    "England, with Greater London retained. A property is a group of transactions or ",
    "listings at the same address, and each property is observed on at least two distinct ",
    "dates. Properties whose type (sales) or type, bedrooms, or bathrooms (rentals) take more ",
    "than one observed value are excluded. Sales of properties of type Other are also ",
    "excluded, as are observations that are alone in a property, year-quarter, MSOA ",
    "$\\\\times$ year, or property type $\\\\times$ year-quarter cell. ",
    comparison_note_text(comparison),
    "The dependent variable is the log transaction price for sales or the log asking rent ",
    "for rentals. $\\\\mathrm{Near}_i$ is an indicator equal to one for properties in the ",
    comparison$near_band_label, " band and zero for properties in the ",
    comparison$far_band_label, " band. Each column is a separate regression of the ",
    "outcome on $\\\\mathrm{Near}_i \\\\times A_t$, $A_t$, and $\\\\mathrm{Near}_i$ interacted with a ",
    "linear trend in years that moves by quarter, where $A_t$ is the attention measure ",
    "named in the column header: Log Articles is the natural logarithm of ",
    "cumulative UK news coverage of sewage spills from LexisNexis from the start of the ",
    "series in March 1989 to the end of the quarter before the transaction quarter; ",
    "Post Mar. 2021 and Post Aug. 2022 are indicators for quarters from 2021 Q1 and from 2022 Q3 ",
    "inclusive, the quarters containing March 2021 and August 2022. Post Mar. 2021 is ",
    "constant within each calendar year, so the year fixed effects absorb it and its ",
    "main effect is not included. All regressions ",
    "include property fixed effects, year fixed effects, and a linear time trend, with no property controls. ", spatial_se_note(),
    " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  table <- modelsummary::modelsummary(
    flat, output = "tinytable", escape = FALSE,
    estimate = "{estimate}{stars}", statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01), fmt = fmt_table,
    coef_map = coefficient_map, gof_map = gof_map, add_rows = add_rows, notes = " ",
    title = CONFIG$title
  )
  # Header lines, innermost first: the attention measure over each column, then
  # the market over each block of columns.
  table <- tinytable::group_tt(
    table, j = stats::setNames(as.list(seq_along(flat) + 1L), rep(measure_labels, 2L))
  )
  table <- tinytable::group_tt(table, j = list(
    "House Sales" = seq_len(n_sales) + 1L,
    "House Rentals" = seq_len(length(flat) - n_sales) + n_sales + 1L
  ))
  table_latex <- strsplit(tinytable::save_tt(table, output = "latex"), "\n", fixed = TRUE)[[1L]]
  # Drop the per-column rules tinytable draws under single-column measure labels.
  table_latex <- table_latex[!grepl("^hline\\{3\\}=", table_latex)]
  table_latex <- wrap_siunitx(table_latex)
  table_latex <- patch_modelsummary_latex(table_latex, label = CONFIG$table_label, notes = notes)
  ensure_output_dir(CONFIG$output_path)
  writeLines(table_latex, CONFIG$output_path)
  cat(sprintf("LaTeX table exported to: %s\n", CONFIG$output_path))
  invisible(CONFIG$output_path)
}


# ==============================================================================
# 5. Execution
# ==============================================================================

main <- function() {
  comparison <- validate_comparison_config(CONFIG$comparison, allow_adjacent = TRUE)
  # Sourced here because the sample utilities source this script themselves.
  source(here::here("scripts", "R", "09_analysis", "05_news",
                    "attention_repeat_sample_utils.R"), local = TRUE)
  samples <- build_attention_repeat_samples(c("sales_recent", "rentals"))
  models <- Map(estimate_market, names(MARKETS), samples)
  print(fixest::etable(c(models$sales, models$rentals), digits = 4))
  export_table(models, comparison)
}

if (sys.nframe() == 0L) {
  main()
}
