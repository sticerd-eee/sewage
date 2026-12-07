# ==============================================================================
# SAS Alerts DiD Analysis (Local Notifications via Overflow Links, Extensive)
# ==============================================================================
#
# Purpose: Does the price gap between properties near to (0-500m) versus far
#          from (1-2km) the nearest storm overflow widen when the overflows of
#          the area trigger more SAS alerts?
#
#            log p = b1 Near + b2 A_it + k Near x A_it + rho Near x t + X'g + FE + e
#
#          A_it: log SAS notifications at the SSRS locations linked to the
#          overflows within 2km of the property, to the end of the quarter
#          before the transaction quarter (sas_local_attention_utils.R).
#
# Author: Thoriq Akbar
# Date: 2026-11-09
# Date Modified: 2026-12-07
#
# Inputs:
#   - data/processed/sas/{site_group_ssrs_link,site_group_bw_status,
#     ssrs_coverage,sas_notifications,sas_spills}.parquet
#   - data/processed/sas/ssrs_{house,rental}_lookup.parquet (coordinate match)
#   - data/processed/{house_price,spill_house_lookup}.parquet
#   - data/processed/zoopla/{zoopla_rentals,spill_rental_lookup}.parquet
#
# Outputs (output/tables/):
#   - did_sas_alerts_local_extensive.tex          main
#   - did_sas_alerts_local_extensive_time_fe.tex  time-FE grid
#   - did_sas_alerts_local_extensive_robust_{window,coordinate,area}.tex
#   - did_sas_alerts_local_extensive_estimates.csv
#   - did_sas_alerts_local_extensive_attrition.csv
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop(
    "Package `here` is required to run this script. ",
    "Install project dependencies first with `rv sync`.",
    call. = FALSE
  )
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "dplyr",
  "fixest",
  "forcats",
  "here",
  "modelsummary",
  "purrr",
  "rio",
  "tibble",
  "tidyr",
  "tinytable"
)

check_required_packages(REQUIRED_PACKAGES)

source(
  here::here("scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"),
  local = TRUE
)
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
source(here::here("scripts", "R", "09_analysis", "05_news", "sas_local_attention_utils.R"),
       local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news", "sas_spec_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================
SAS_DIR <- here::here("data", "processed", "sas")

CONFIG <- list(
  analysis_start_month_id = 1L,
  sales_end_month_id = 48L,
  rental_end_month_id = 36L,
  comparison = list(
    comparison_id = "500_vs_1000_2000",
    comparison_label = "0-500m vs 1000-2000m",
    near_min = 0L,
    near_max = 500L,
    far_min = 1000L,
    far_max = 2000L
  ),
  # Overflows within this radius of the property define its SAS area
  area_radius = 2000L,
  # Coordinate-match robustness: nearest SSRS location within this radius
  ssrs_radius = 2000L,
  ssrs_country = "England",
  # Trailing-window variant in quarters (quarters before the first full window are dropped)
  window = 4L,
  sales_ssrs_lookup_path = file.path(SAS_DIR, "ssrs_house_lookup.parquet"),
  rental_ssrs_lookup_path = file.path(SAS_DIR, "ssrs_rental_lookup.parquet"),
  sales_path = here::here("data", "processed", "house_price.parquet"),
  sales_lookup_path = here::here("data", "processed", "spill_house_lookup.parquet"),
  rental_path = here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
  rental_lookup_path = here::here(
    "data", "processed", "zoopla", "spill_rental_lookup.parquet"
  ),
  output_dir = here::here("output", "tables")
)

out_path <- function(suffix) {
  file.path(CONFIG$output_dir, paste0("did_sas_alerts_local_extensive", suffix))
}

CONTROLS <- c(
  sales = "property_type + old_new + duration",
  rentals = "property_type + bedrooms + bathrooms"
)
# No main effect of t, as in the LexisNexis trend specification
CORE <- "near_bin + attention + near_bin:attention + near_bin:t_c"
TERMS <- c("attention", "near_bin:attention", "near_bin:t_c")

AREA_RADIUS_LABEL <- sprintf("%gkm", CONFIG$area_radius / 1000)

SSRS_RADIUS_LABEL <- sprintf("%gkm", CONFIG$ssrs_radius / 1000)
PERIOD_NOTE <- paste0("The sample covers ", SAS_PERIOD, ". ")

# One table per variant, except the area radii (export_area_table)
ROBUSTNESS <- list(
  window = list(
    sample = "window", columns = MAIN_COLUMNS, title = "Trailing 4-Quarter Notifications",
    period = paste0("The sample covers ", SAS_WINDOW_PERIOD, " (the first full 4-quarter window). "),
    note = paste0("Robustness: $A$ counts notifications in the 4 quarters before the ",
                  "transaction quarter instead of since January 2021. ")
  ),
  area3000 = list(sample = "area3000", columns = FE_COLUMNS, own_table = FALSE),
  area5000 = list(sample = "area5000", columns = FE_COLUMNS, own_table = FALSE),
  coordinate = list(
    sample = "coordinate", columns = MAIN_COLUMNS, title = "SSRS Location Matched by Distance",
    sample_note = paste0(
      "$\\\\log (\\\\text{local SAS notifications})$ is the natural logarithm of the cumulative ",
      "number of reconstructed Surfers Against Sewage subscriber notifications, ", SAS_TIMING,
      ", at the Safer Seas and Rivers Service (SSRS) location in ",
      "England nearest to the property within ", SSRS_RADIUS_LABEL, ", instead of the SSRS ",
      "locations linked to its overflows. The sample keeps properties with such a location, ",
      "on the SSRS platform in the transaction year, and at least one notification ",
      "(SAMPLE_SHARE of the national near--far sample). "
    )
  )
)

SAS_LOCAL_NOTE <- paste0(
  "$\\\\log (\\\\text{local SAS notifications})$ is the natural logarithm of the cumulative ",
  "number of reconstructed Surfers Against Sewage subscriber notifications, ", SAS_TIMING,
  ", summed over the distinct Safer Seas and Rivers Service ",
  "(SSRS) locations linked to the storm overflows within ", AREA_RADIUS_LABEL,
  " of the property. Overflows are linked to SSRS locations through the bathing water named ",
  "in the Environment Agency annual returns. The sample keeps properties with at least one ",
  "linked overflow within ", AREA_RADIUS_LABEL, ", no overflow of unknown bathing-water ",
  "status within ", AREA_RADIUS_LABEL, ", all linked SSRS locations on the SSRS platform in ",
  "the transaction year, and at least one notification (SAMPLE_SHARE of the national ",
  "near--far sample). "
)


# ==============================================================================
# 2. Package Management
# ==============================================================================
initialise_environment <- function() {
  invisible(lapply("dplyr", function(pkg) {
    suppressPackageStartupMessages(library(pkg, character.only = TRUE))
  }))
}


# ==============================================================================
# 3. Data Preparation
# ==============================================================================

#' Load transactions, lookups and the SAS overflow link
load_market_inputs <- function() {
  cat("Loading sales and rental transactions...\n")
  sales <- load_sales_transactions(CONFIG$sales_path) |>
    filter(
      !is.na(.data$month_id),
      .data$month_id >= CONFIG$analysis_start_month_id,
      .data$month_id <= CONFIG$sales_end_month_id
    )
  rentals <- load_rental_transactions(CONFIG$rental_path) |>
    filter(
      !is.na(.data$month_id),
      .data$month_id >= CONFIG$analysis_start_month_id,
      .data$month_id <= CONFIG$rental_end_month_id
    )

  cat("Loading SAS overflow link...\n")
  end <- (CONFIG$sales_end_month_id - 1L) %/% 3L + 1L

  load_ssrs <- function(path, id_col) {
    arrow::read_parquet(path) |>
      filter(.data$country == CONFIG$ssrs_country, .data$in_feed,
             .data$distance_m <= CONFIG$ssrs_radius) |>
      select(id = all_of(id_col), "location_key", "distance_m")
  }

  list(
    sales = sales,
    rentals = rentals,
    sales_lookup = load_nearest_distance_lookup(
      CONFIG$sales_lookup_path, "house_id", CONFIG$comparison$far_max
    ),
    rental_lookup = load_nearest_distance_lookup(
      CONFIG$rental_lookup_path, "rental_id", CONFIG$comparison$far_max
    ),
    sas = load_sas_overflow_link(SAS_DIR, end_qtr_id = end),
    sas_window = load_sas_overflow_link(SAS_DIR, end_qtr_id = end, window = CONFIG$window),
    sas_cum_all = load_sas_overflow_link(SAS_DIR, end, all_feed_locations = TRUE)$cum,
    sales_ssrs = load_ssrs(CONFIG$sales_ssrs_lookup_path, "house_id"),
    rental_ssrs = load_ssrs(CONFIG$rental_ssrs_lookup_path, "rental_id")
  )
}

#' National near-far sample, before any SAS restriction
#'
#' Same construction and filters as did_sas_alerts_prior_extensive.R, from
#' 2021 Q2 (2021 Q1 has no prior-quarter stock).
build_base_sample <- function(market, inputs, comparison) {
  out <- if (market == "sales") {
    build_extensive_margin_sample(inputs$sales, inputs$sales_lookup, "house_id", comparison) |>
      mutate(log_price = log(.data$price)) |>
      filter(
        !is.na(.data$lsoa), !is.na(.data$month_id),
        !is.na(.data$latitude), !is.na(.data$longitude),
        !is.na(.data$property_type), !is.na(.data$old_new), !is.na(.data$duration),
        is.finite(.data$log_price)
      ) |>
      rename(id = "house_id")
  } else {
    build_extensive_margin_sample(inputs$rentals, inputs$rental_lookup, "rental_id", comparison) |>
      mutate(log_price = log(.data$listing_price)) |>
      filter(
        !is.na(.data$lsoa), !is.na(.data$month_id),
        !is.na(.data$latitude), !is.na(.data$longitude),
        !is.na(.data$property_type), !is.na(.data$bedrooms), !is.na(.data$bathrooms),
        is.finite(.data$log_price)
      ) |>
      rename(id = "rental_id")
  }
  filter(out, .data$qtr_id >= 2L)
}

finalise <- function(dat, market) {
  end <- if (market == "sales") CONFIG$sales_end_month_id else CONFIG$rental_end_month_id
  out <- if (market == "sales") standardise_sales_estimation_data(dat)
         else standardise_rental_estimation_data(dat)
  add_time_vars(out, end)
}

#' Area attention from the overflows within `radius` of the property
attach_area_attention <- function(base, market, inputs, radius = CONFIG$area_radius,
                                  sas = inputs$sas) {
  lookup <- if (market == "sales") CONFIG$sales_lookup_path else CONFIG$rental_lookup_path
  id_col <- if (market == "sales") "house_id" else "rental_id"
  dat <- attach_overflow_attention(base, lookup, id_col, radius, sas)
  out <- finalise(dat, market)
  attr(out, "attrition") <- attr(dat, "attrition")
  out
}

#' Attention at the nearest SSRS location within the radius of the property
attach_coordinate_attention <- function(base, market, inputs) {
  ssrs <- if (market == "sales") inputs$sales_ssrs else inputs$rental_ssrs
  nearest <- ssrs |>
    arrange(.data$id, .data$distance_m, .data$location_key) |>
    distinct(.data$id, .keep_all = TRUE) |>
    select("id", "location_key")

  with_ssrs <- base |>
    inner_join(nearest, by = "id") |>
    inner_join(select(inputs$sas_cum_all, "location_key", "qtr_id", "cum_notif", "covered"),
               by = c("location_key", "qtr_id"))
  covered <- filter(with_ssrs, .data$covered)
  dat <- covered |>
    filter(.data$cum_notif > 0) |>
    mutate(attention = log(.data$cum_notif))
  stopifnot(!anyDuplicated(dat$id))
  out <- finalise(dat, market)
  attr(out, "attrition") <- tibble::tibble(
    radius = CONFIG$ssrs_radius, n_base = nrow(base), n_ssrs_within = nrow(with_ssrs),
    n_covered = nrow(covered), n_positive = nrow(dat), share_zero = mean(covered$cum_notif == 0)
  )
  out
}


# ==============================================================================
# 4. Samples
# ==============================================================================

#' Build every estimation sample for both markets
build_samples <- function(inputs) {
  comparison <- validate_comparison_config(CONFIG$comparison)
  base <- list(
    sales = build_base_sample("sales", inputs, comparison),
    rentals = build_base_sample("rentals", inputs, comparison)
  )
  cat(sprintf("  National near-far sample: sales %d, rentals %d\n",
              nrow(base$sales), nrow(base$rentals)))

  per_market <- function(f) purrr::imap(base, f)
  samples <- list(
    main = per_market(function(b, m) attach_area_attention(b, m, inputs)),
    window = per_market(function(b, m) {
      b <- filter(b, .data$qtr_id >= inputs$sas_window$first_qtr_id)
      attach_area_attention(b, m, inputs, sas = inputs$sas_window)
    }),
    area3000 = per_market(function(b, m) attach_area_attention(b, m, inputs, 3000L)),
    area5000 = per_market(function(b, m) attach_area_attention(b, m, inputs, 5000L)),
    coordinate = per_market(function(b, m) attach_coordinate_attention(b, m, inputs))
  )

  # n_national: national near-far sample over the variant's quarters
  attrition <- purrr::imap_dfr(samples, function(s, variant) {
    purrr::imap_dfr(s, function(d, market) {
      first_qtr <- if (variant == "window") inputs$sas_window$first_qtr_id else 2L
      tibble::tibble(variant = variant, market = market,
                     n_national = sum(base[[market]]$qtr_id >= first_qtr),
                     attr(d, "attrition"))
    })
  })
  for (m in names(base)) print_overflow_attrition(samples$main[[m]], m)

  list(comparison = comparison, samples = samples, attrition = attrition)
}


# ==============================================================================
# 5. Estimation
# ==============================================================================

#' Fit one layout on one sample for both markets
fit_both <- function(sample, columns) {
  purrr::imap(sample, function(d, m) fit_columns(d, CORE, CONTROLS[[m]], columns))
}

tidy_both <- function(models, ...) {
  purrr::imap_dfr(models, function(ms, m) tidy_columns(ms, TERMS, market = m, ...))
}

run_estimation <- function(built) {
  s <- built$samples
  cat("\nEstimating main table...\n")
  main <- fit_both(s$main, MAIN_COLUMNS)

  cat("Estimating time-FE grid...\n")
  grid_cols <- c(grid_columns("msoa"), grid_columns("lsoa"))
  grid <- fit_both(s$main, grid_cols)

  cat("Estimating robustness variants...\n")
  robust <- purrr::map(ROBUSTNESS, function(r) fit_both(s[[r$sample]], r$columns))

  estimates <- bind_rows(
    tidy_both(main, table = "main", variant = "main"),
    tidy_both(grid, table = "time_fe", variant = "main"),
    purrr::imap_dfr(robust, function(ms, v) {
      tidy_both(ms, table = "robustness", variant = v)
    })
  )
  list(main = main, robust = robust, estimates = estimates)
}


# ==============================================================================
# 6. Tables
# ==============================================================================

coef_labels <- function(measure) {
  c(
    "near_bin" = "Near bin",
    "attention" = paste0("$\\log (\\text{", measure, "})$"),
    "near_bin:attention" = paste0("{Near bin \\\\ $\\times$ $\\log (\\text{", measure, "})$}"),
    "near_bin:t_c" = "{Near bin \\\\ $\\times$ trend}"
  )
}

#' Full two-market table for the main sample or one robustness variant
export_main_table <- function(models, built, path, columns = MAIN_COLUMNS,
                              variant = "main", sample = "main", variant_note = "",
                              title_extra = "", sample_note = SAS_LOCAL_NOTE,
                              period = PERIOD_NOTE) {
  comparison <- built$comparison
  a <- filter(built$attrition, .data$variant == sample)
  sample_share <- sprintf(
    "%.0f\\\\%% for sales and %.0f\\\\%% for rentals",
    100 * a$n_positive[a$market == "sales"] / a$n_national[a$market == "sales"],
    100 * a$n_positive[a$market == "rentals"] / a$n_national[a$market == "rentals"]
  )
  k <- length(columns)
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} ",
    comparison_note_text(comparison),
    period,
    "The dependent variable is the log transaction price for sales ",
    sprintf("(columns 1--%d) ", k),
    "or the log weekly asking rent ",
    sprintf("for rentals (columns %d--%d). ", k + 1L, 2L * k),
    "Near bin is an indicator equal to one for properties in the ",
    comparison$near_band_label, " band and zero for properties in the ",
    comparison$far_band_label, " band. ",
    sub("SAMPLE_SHARE", sample_share, sample_note, fixed = TRUE),
    variant_note,
    TREND_NOTE,
    "Property controls include type, new build status, and tenure for sales, and type, ",
    "bedrooms, and bathrooms for rentals. ",
    spatial_se_note(),
    " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  gof_map <- tibble::tribble(
    ~raw, ~clean, ~fmt,
    "nobs", "Observations", 0,
    "adj.r.squared", "Adj. R-squared", 3
  )
  table_latex <- modelsummary::modelsummary(
    market_panels(models$sales, models$rentals),
    shape = "cbind", output = "latex", escape = FALSE,
    estimate = "{estimate}{stars}", statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table, coef_map = coef_labels("local SAS notifications"),
    gof_map = gof_map, add_rows = columns_add_rows(columns), notes = " ",
    title = paste0(
      "Effect of Overflow Proximity on Property Values: Local SAS Alert ",
      "Notifications via Overflow Links (", comparison$comparison_label,
      if (nzchar(title_extra)) paste0(", ", title_extra) else "", ")"
    )
  )
  label_suffix <- if (variant != "main") paste0("-robust-", variant) else ""
  table_latex <- patch_modelsummary_latex(
    table_latex = table_latex,
    label = paste0("tbl:did-sas-alerts-local-extensive", label_suffix),
    notes = custom_notes
  )
  ensure_output_dir(path)
  writeLines(table_latex, path)
  cat(sprintf("LaTeX table exported to: %s\n", path))
}

COMPACT_HEADER <- c(
  "& House Sales & & House Rentals & \\\\",
  "& Near $\\times$ $A$ & Near $\\times$ trend & Near $\\times$ $A$ & Near $\\times$ trend \\\\"
)
COMPACT_SPANS <- c("cell{1}{2}={c=2}{halign=c},", "cell{1}{4}={c=2}{halign=c},")
compact_col <- function(market, term) {
  (market == "rentals") * 2L + (term == "near_bin:t_c") + 1L
}

export_time_fe_table <- function(estimates, path) {
  cells <- estimates |>
    filter(.data$table == "time_fe", .data$term != "attention") |>
    mutate(
      loc = sub("_.*", "", .data$column),
      fe = sub("^[a-z]+_", "", .data$column),
      block = paste(toupper(.data$loc), "FE"),
      row = names(TIME_FE_GRID)[match(.data$fe, TIME_FE_GRID)],
      col = compact_col(.data$market, .data$term)
    )
  write_compact_table(
    cells, COMPACT_HEADER, 2L,
    caption = "Local SAS Alerts and Property Values: Alternative Time Fixed Effects (Extensive Margin)",
    label = "tbl:did-sas-alerts-local-extensive-time-fe",
    notes = paste0(
      "Each row is a separate regression of the main specification (Near, $A$, Near $\\times$ ",
      "$A$, Near $\\times$ trend, property controls) with the stated location and time fixed ",
      "effects. District is the local authority district, taken from the LSOA name. Calendar ",
      "quarter is the quarter of the year (1 to 4). $A$ is log local SAS notifications (see the ",
      "main table). Conley standard errors with a 1 km cutoff in parentheses."
    ),
    path = path, spec_extra = COMPACT_SPANS
  )
}

#' Near x A across the overflow area that defines A and the sample (2/3/5km)
export_area_table <- function(estimates, path) {
  area_col <- c(main = 1L, area3000 = 2L, area5000 = 3L)
  cells <- estimates |>
    filter(
      .data$term == "near_bin:attention",
      .data$column %in% names(FE_BLOCKS),
      (.data$table == "main" & .data$variant == "main") |
        (.data$table == "robustness" & .data$variant %in% names(area_col))
    ) |>
    mutate(
      block = FE_BLOCKS[.data$column],
      row = "Near $\\times$ $A$",
      col = (.data$market == "rentals") * 3L + area_col[.data$variant]
    ) |>
    arrange(match(.data$column, names(FE_BLOCKS)))
  write_compact_table(
    cells,
    c("& House Sales & & & House Rentals & & \\\\",
      "& 2km & 3km & 5km & 2km & 3km & 5km \\\\"),
    2L,
    caption = "Local SAS Alerts and Property Values: Overflow Area (Extensive Margin)",
    label = "tbl:did-sas-alerts-local-extensive-robust-area",
    notes = paste0(
      "Each column defines $A$ and the local sample restrictions with the overflows within ",
      "the stated distance of the property (main specification: 2km). Each cell is from a ",
      "separate regression with property controls, Near $\\times$ trend and the stated fixed ",
      "effects. Conley standard errors with a 1 km cutoff in parentheses."
    ),
    path = path,
    spec_extra = c("cell{1}{2}={c=3}{halign=c},", "cell{1}{5}={c=3}{halign=c},"),
    show_n = TRUE
  )
}


# ==============================================================================
# 7. Main Workflow
# ==============================================================================
main <- function() {
  initialise_environment()

  inputs <- load_market_inputs()
  built <- build_samples(inputs)
  fits <- run_estimation(built)

  export_main_table(fits$main, built, out_path(".tex"))
  export_time_fe_table(fits$estimates, out_path("_time_fe.tex"))
  export_area_table(fits$estimates, out_path("_robust_area.tex"))
  own <- purrr::discard(ROBUSTNESS, ~ isFALSE(.x$own_table))
  for (v in names(own)) {
    r <- own[[v]]
    export_main_table(fits$robust[[v]], built, out_path(paste0("_robust_", v, ".tex")),
                      columns = r$columns, variant = v, sample = r$sample,
                      variant_note = r$note %||% "", title_extra = r$title,
                      sample_note = r$sample_note %||% SAS_LOCAL_NOTE,
                      period = r$period %||% PERIOD_NOTE)
  }

  ensure_output_dir(out_path(".csv"))
  utils::write.csv(fits$estimates, out_path("_estimates.csv"), row.names = FALSE)
  utils::write.csv(built$attrition, out_path("_attrition.csv"), row.names = FALSE)

  fits$estimates |>
    filter(.data$term != "attention" | .data$table != "time_fe") |>
    transmute(table, variant, column, market, term = substr(term, 1, 12),
              estimate = round(estimate, 4), se = round(std_error, 4),
              p = round(p_value, 3), nobs) |>
    print(n = Inf)
  print(built$attrition, width = Inf)

  cat("\nScript completed successfully.\n")
  invisible(list(output_dir = CONFIG$output_dir))
}

if (sys.nframe() == 0) {
  main()
}
