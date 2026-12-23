# ==============================================================================
# Upstream/Downstream Regression Analysis: Cumulative Spill Exposure (Weighted)
# ==============================================================================
#
# Purpose: Estimate the effect of sewage spills on property values using
#          continuous weekly average measures (spill count and hours) summed
#          separately over upstream and downstream overflows on the same river,
#          each overflow weighted by the inverse of its along-river distance.
#          Panel A: Sales (log house prices), Panel B: Rentals (log rental
#          prices). For each main coefficient table, a second table reports
#          t-tests that the upstream and downstream coefficients are equal.
#
#          The analysis is run for every radius in RADII and exposure window
#          in WINDOWS (see Configuration); each writes its own suffixed tables.
#
# Author: Alina Zeltikova
# Date: 2026-10-06
#
# Inputs:
#   - data/processed/cross_section/sales/prior_to_sale_house_site/ - House-site pairs
#   - data/processed/cross_section/rentals/prior_to_rental_rental_site/ - Rental-site pairs
#   - data/processed/cross_section/sales/prior_12m_to_sale_house_site/ - House-site pairs, twelve-month window
#   - data/processed/cross_section/rentals/prior_12m_to_rental_rental_site/ - Rental-site pairs, twelve-month window
#   - data/processed/house_price.parquet - House sales transactions
#   - data/processed/zoopla/zoopla_rentals.parquet - Rental transactions
#   - data/processed/upstream_downstream/spill_house_signed.csv - Upstream/downstream house-site pairs
#   - data/processed/upstream_downstream/spill_rental_signed.csv - Upstream/downstream rental-site pairs
#
# Outputs (one per radius in RADII):
#   - output/tables/ud_full_count_weighted_<RAD>m.tex
#   - output/tables/ud_full_count_weighted_<RAD>m_lsoa.tex
#   - output/tables/ud_full_count_weighted_<RAD>m_district_year.tex
#   - output/tables/ud_full_count_weighted_<RAD>m_ttest.tex
#   - output/tables/ud_full_count_weighted_<RAD>m_12m.tex
#   - output/tables/ud_full_count_weighted_<RAD>m_12m_ttest.tex
#   - output/tables/ud_full_hrs_weighted_<RAD>m.tex
#   - output/tables/ud_full_hrs_weighted_<RAD>m_ttest.tex
#   - output/tables/ud_full_hrs_weighted_<RAD>m_12m.tex
#   - output/tables/ud_full_hrs_weighted_<RAD>m_12m_ttest.tex
#
# ==============================================================================


# ==============================================================================
# 1. Configuration
# ==============================================================================
# Radii (m) to run. Each radius writes its own suffixed tables; edit to restrict.
RADII        <- c(250L, 500L, 1000L)
LATERAL_DIST <- 250L
ALPHA        <- 1  # inverse river distance weight, d^(-ALPHA)

# Layouts of the spill-count tables, with the file-name and title suffix of each
COUNT_LAYOUT_FILES  <- c(main = "", lsoa = "_lsoa", district_year = "_district_year")
COUNT_LAYOUT_TITLES <- c(
  main = "",
  lsoa = ": LSOA Fixed Effects",
  district_year = ": District-by-Year Fixed Effects"
)

# Exposure windows, each with its pair datasets, first transaction year,
# spill-count layouts, file-name and title suffix, and table-note wording
WINDOWS <- list(
  full = list(
    sales_dataset = "prior_to_sale_house_site",
    rentals_dataset = "prior_to_rental_rental_site",
    first_year = 2021L,
    layouts = c("main", "lsoa", "district_year"),
    suffix = "",
    title = "",
    sample = "2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available)",
    exposure = "from January 2021 to the transaction date"
  ),
  prior_12m = list(
    sales_dataset = "prior_12m_to_sale_house_site",
    rentals_dataset = "prior_12m_to_rental_rental_site",
    first_year = 2022L,
    layouts = "main",
    suffix = "_12m",
    title = ": Twelve-Month Exposure Window",
    sample = "2022--2024 for sales and 2022--2023 for rentals (no 2024 rental data are available), so that every transaction has a full twelve-month window",
    exposure = "over the twelve months before the transaction date"
  )
)


# ==============================================================================
# 2. Package Management
# ==============================================================================

required_packages <- c(
  "arrow",
  "rio",
  "tidyverse",
  "purrr",
  "here",
  "janitor",
  "modelsummary",
  "sandwich",
  "fixest",
  "marginaleffects"
)

install_if_missing <- function(packages) {
  new_packages <- packages[!sapply(packages, requireNamespace, quietly = TRUE)]
  if (length(new_packages) > 0) {
    install.packages(new_packages)
  }
  invisible(sapply(packages, library, character.only = TRUE))
}
install_if_missing(required_packages)

# Shared table formatting helpers
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
source(here::here("scripts", "R", "utils", "district_utils.R"))

# Output Directory Setup -------------------------------------------------------
output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}

exported_files <- character()
record_export <- function(path) {
  exported_files <<- c(exported_files, basename(path))
}

# Model and Table Helpers ------------------------------------------------------
# Sales and rental models for one exposure, one per column of the layout
estimate_panels <- function(rhs, dat_sales, dat_rentals, layout = "main") {
  sales_models <- purrr::map(
    spec_formulas("log_price", rhs, "property_type + old_new + duration", layout),
    function(fml) fixest::feols(fml, data = dat_sales, vcov = spatial_vcov())
  )
  rental_models <- purrr::map(
    spec_formulas("log_price", rhs, "property_type + bedrooms + bathrooms", layout),
    function(fml) fixest::feols(fml, data = dat_rentals, vcov = spatial_vcov())
  )
  column_labels <- paste0("(", seq_len(2 * length(sales_models)), ")")
  list(
    "House Sales" = purrr::set_names(sales_models, head(column_labels, length(sales_models))),
    "House Rentals" = purrr::set_names(rental_models, tail(column_labels, length(rental_models)))
  )
}

# Footer rows: the cells of each row in `rows`, a single value filling every
# column, above the rows naming each column's specification
footer_rows <- function(rows, layout = "main") {
  spec_rows <- spec_add_rows(layout)
  cells <- do.call(rbind, lapply(rows, rep_len, length.out = ncol(spec_rows) - 1L))
  colnames(cells) <- names(spec_rows)[-1]
  tibble::as_tibble(cells) |>
    tibble::add_column(term = names(rows), .before = 1L) |>
    dplyr::bind_rows(spec_rows)
}


# ==============================================================================
# 3. Property and river data (radius-independent; loaded once)
# ==============================================================================

# House price data for property characteristics and LSOA
sales <- import(
  here::here("data", "processed", "house_price.parquet"),
  trust = TRUE
) |>
  select(
    -any_of("transaction_id"),
    -date_of_transfer,
    -quality,
    -paon,
    -saon,
    -street,
    -locality,
    -town_city,
    -district,
    -county,
    -ppd_category,
    -record_status
  ) |>
  mutate(
    property_type = forcats::as_factor(property_type),
    old_new = forcats::as_factor(old_new),
    duration = forcats::as_factor(duration)
  )

# Rental price data for property characteristics and LSOA
rentals <- import(
  here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
  trust = TRUE
) |>
  select(
    -postcode,
    -listing_created,
    -latest_to_rent,
    -rented,
    -rented_est,
    -address_line_01,
    -address_line_02,
    -address_line_03
  ) |>
  mutate(
    property_type = forcats::as_factor(property_type)
  )

# Upstream/downstream spill site pairs
ud_sales_raw <- import(
  here::here("data", "processed", "upstream_downstream", "spill_house_signed.csv")
)
ud_rentals_raw <- import(
  here::here("data", "processed", "upstream_downstream", "spill_rental_signed.csv")
)

# Goodness of fit map (radius-independent)
gof_map <- tibble::tribble(
  ~raw           , ~clean          , ~fmt ,
  "nobs"         , "Observations"  ,    0 ,
  "adj.r.squared", "Adj. R-squared",    3
)

# Goodness of fit map for t-test tables (radius-independent)
gof_map_ttest <- tibble::tribble(
  ~raw   , ~clean         , ~fmt ,
  "nobs" , "Observations" ,    0
)


# ==============================================================================
# 4. Per-radius analysis
# ==============================================================================
run_for_radius <- function(RAD, window) {

  cat("\n========================== Radius:", RAD, "m, exposure", window$exposure, "==========================\n")

  file_suffix <- paste0(RAD, "m", window$suffix)
  label_suffix <- gsub("_", "-", file_suffix)

  # Along-river distance cut equals the radius
  RIVER_DIST <- RAD

  # ============================================================================
  # Panel A: Sales
  # ============================================================================

  # Load Sales Data ------------------------------------------------------------
  cat("Loading sales data...\n")

  # Cross-section data with spill metrics (prior to sale)
  dat_cs_sales <- arrow::open_dataset(
    here::here("data", "processed", "cross_section", "sales", window$sales_dataset)
  ) |>
    filter(radius == RAD) |>
    collect()

  # Upstream/downstream pairs within the lateral and along-river cuts
  upstream_downstream_sales <- ud_sales_raw |>
    mutate(
      direction = ifelse(direction == 1, 1, 0),
      dist_river_m = abs(signed_dist_m)
    ) |>
    filter(
      spill_lateral_m <= LATERAL_DIST &
        house_lateral_m <= LATERAL_DIST &
        dist_river_m <= RIVER_DIST &
        spill_house_euclid_m <= RAD
    )

  # Properties with missing spill data at any overflow within the radius
  houses_spill_na <- dat_cs_sales |>
    filter(is.na(spill_count_weekly_avg) | is.na(spill_hrs_weekly_avg)) |>
    distinct(house_id)

  # Sentence added to every table note
  na_note <- paste0(
    "Properties with any storm overflow within ", RAD, "m whose spill record is ",
    "missing are dropped in full, as in the hedonic tables. "
  )

  # Prepare Sales Data ---------------------------------------------------------
  cat("Preparing sales data...\n")

  dat_sales_pairs <- dat_cs_sales |>
    anti_join(houses_spill_na, by = "house_id") |>
    inner_join(upstream_downstream_sales, by = c("house_id", "site_id")) |>
    filter(!is.na(direction))

  # Exposure summed by direction, weighted by inverse river distance
  dat_sales_clean <- dat_sales_pairs |>
    group_by(house_id) |>
    mutate(inv_dist_weight = dist_river_m^(-ALPHA)) |>
    summarise(
      upstream_count_exposure = sum(inv_dist_weight * spill_count_weekly_avg * (direction == 1), na.rm = TRUE),
      downstream_count_exposure = sum(inv_dist_weight * spill_count_weekly_avg * (direction == 0), na.rm = TRUE),
      upstream_hrs_exposure = sum(inv_dist_weight * spill_hrs_weekly_avg * (direction == 1), na.rm = TRUE),
      downstream_hrs_exposure = sum(inv_dist_weight * spill_hrs_weekly_avg * (direction == 0), na.rm = TRUE)
    ) |>
    ungroup() |>
    inner_join(sales, by = "house_id") |>
    mutate(log_price = log(price)) |>
    filter(
      !is.na(lsoa),
      !is.na(property_type),
      !is.na(old_new),
      !is.na(duration)
    ) |>
    add_district_year() |>
    filter(year >= window$first_year) |>
    mutate(
      trend = year + (quarter - 1) / 4,
      lsoa = forcats::fct_drop(forcats::as_factor(lsoa)),
      msoa = forcats::fct_drop(forcats::as_factor(msoa)),
      property_type = forcats::fct_drop(property_type),
      old_new = forcats::fct_drop(old_new),
      duration = forcats::fct_drop(duration)
    )

  cat("  Sales observations:", nrow(dat_sales_clean), "\n")


  # ============================================================================
  # Panel B: Rentals
  # ============================================================================

  # Load Rental Data -----------------------------------------------------------
  cat("Loading rental data...\n")

  # Cross-section data with spill metrics (prior to rental)
  dat_cs_rentals <- arrow::open_dataset(
    here::here("data", "processed", "cross_section", "rentals", window$rentals_dataset)
  ) |>
    filter(radius == RAD) |>
    collect()

  # Upstream/downstream pairs within the lateral and along-river cuts
  upstream_downstream_rentals <- ud_rentals_raw |>
    mutate(
      direction = ifelse(direction == 1, 1, 0),
      dist_river_m = abs(signed_dist_m)
    ) |>
    filter(
      spill_lateral_m <= LATERAL_DIST &
        rental_lateral_m <= LATERAL_DIST &
        dist_river_m <= RIVER_DIST &
        spill_rental_euclid_m <= RAD
    )

  # Properties with missing spill data at any overflow within the radius
  rentals_spill_na <- dat_cs_rentals |>
    filter(is.na(spill_count_weekly_avg) | is.na(spill_hrs_weekly_avg)) |>
    distinct(rental_id)

  # Prepare Rental Data --------------------------------------------------------
  cat("Preparing rental data...\n")

  dat_rental_pairs <- dat_cs_rentals |>
    anti_join(rentals_spill_na, by = "rental_id") |>
    inner_join(upstream_downstream_rentals, by = c("rental_id", "site_id")) |>
    filter(!is.na(direction))

  # Exposure summed by direction, weighted by inverse river distance
  dat_rental_clean <- dat_rental_pairs |>
    group_by(rental_id) |>
    mutate(inv_dist_weight = dist_river_m^(-ALPHA)) |>
    summarise(
      upstream_count_exposure = sum(inv_dist_weight * spill_count_weekly_avg * (direction == 1), na.rm = TRUE),
      downstream_count_exposure = sum(inv_dist_weight * spill_count_weekly_avg * (direction == 0), na.rm = TRUE),
      upstream_hrs_exposure = sum(inv_dist_weight * spill_hrs_weekly_avg * (direction == 1), na.rm = TRUE),
      downstream_hrs_exposure = sum(inv_dist_weight * spill_hrs_weekly_avg * (direction == 0), na.rm = TRUE)
    ) |>
    ungroup() |>
    inner_join(rentals, by = "rental_id") |>
    mutate(log_price = log(listing_price)) |>
    filter(
      !is.na(lsoa),
      !is.na(property_type),
      !is.na(bedrooms),
      !is.na(bathrooms)
    ) |>
    add_district_year() |>
    filter(year >= window$first_year) |>
    mutate(
      trend = year + (quarter - 1) / 4,
      lsoa = forcats::fct_drop(forcats::as_factor(lsoa)),
      msoa = forcats::fct_drop(forcats::as_factor(msoa)),
      property_type = forcats::fct_drop(property_type)
    )

  cat("  Rental observations:", nrow(dat_rental_clean), "\n")


  # ============================================================================
  # Estimate Models: Spill Count Weekly Average (Weighted)
  # ============================================================================
  cat("Estimating spill count models...\n")

  models_count <- purrr::map(
    purrr::set_names(window$layouts),
    function(layout) {
      estimate_panels(
        "upstream_count_exposure + downstream_count_exposure",
        dat_sales_clean, dat_rental_clean, layout
      )
    }
  )


  # ============================================================================
  # Estimate Models: Spill Hours Weekly Average (Weighted)
  # ============================================================================
  cat("Estimating spill hrs models...\n")

  models_hrs <- estimate_panels(
    "upstream_hrs_exposure + downstream_hrs_exposure",
    dat_sales_clean, dat_rental_clean
  )


  # ============================================================================
  # Export Tables: Spill Count Weekly Average
  # ============================================================================
  cat("Exporting spill count tables...\n")

  # Coefficient labels
  coef_labels <- c(
    "(Intercept)" = "Constant",
    "upstream_count_exposure" = "\\quad Upstream",
    "downstream_count_exposure" = "\\quad Downstream"
  )

  for (layout in window$layouts) {
    panels <- models_count[[layout]]
    n_columns <- length(panels[[1]])

    # Add rows for fixed effects and controls; the district-year columns report
    # no constant
    add_rows <- footer_rows(list("Spills per week (avg.)" = ""), layout)
    heading_row <- if (layout == "district_year") 1 else 3
    attr(add_rows, "position") <- c(heading_row, heading_row + 4 + seq_len(nrow(add_rows) - 1))

    # Notes
    custom_notes <- paste0(
      "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, ", window$sample, ", with properties and spill sites within ", LATERAL_DIST, "m of a river and within ", RIVER_DIST, "m of each other along the river. ", na_note, "The dependent variable is the log transaction price for sales (columns 1--", n_columns, ") or log weekly asking rent for rentals (columns ", n_columns + 1, "--", 2 * n_columns, "). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded at each overflow ", window$exposure, ", weighted by the inverse of its along-river distance to the property in meters and summed separately over upstream and downstream overflows. A unit of exposure is one additional weekly spill at an overflow 1m away along the river. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", if (layout != "district_year") paste0(spec_trend_note(), " "), spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
    )

    # Export table
    table_latex <- modelsummary::modelsummary(
      panels,
      shape = "cbind",
      output = "latex",
      estimate = "{estimate}{stars}",
      statistic = "({std.error})",
      stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
      fmt = fmt_table,
      coef_map = coef_labels,
      gof_map = gof_map,
      add_rows = add_rows,
      notes = " ",
      escape = FALSE,
      title = paste0("Effect of Sewage Spills (Weighted Count) on Property Values by Direction", window$title, COUNT_LAYOUT_TITLES[[layout]])
    )

    table_latex <- fit_tblr_latex(
      table_latex,
      label = paste0("tbl:ud-full-count-weighted-", label_suffix, gsub("_", "-", COUNT_LAYOUT_FILES[[layout]])),
      notes = custom_notes
    )

    output_path <- file.path(output_dir, paste0("ud_full_count_weighted_", file_suffix, COUNT_LAYOUT_FILES[[layout]], ".tex"))
    writeLines(table_latex, output_path)
    record_export(output_path)
  }


  # ============================================================================
  # Export Tables: t-test, Spill Count Weekly Average
  # ============================================================================
  cat("Exporting spill count t-test table...\n")

  # Null hypothesis: equal upstream and downstream coefficients
  null_hypothesis <- "upstream_count_exposure - downstream_count_exposure = 0"

  # Combined t-tests for joint table
  panels <- purrr::map_depth(
    models_count$main, 2,
    function(model) marginaleffects::hypotheses(model, hypothesis = null_hypothesis)
  )

  # p-values, with those below 0.001 shown as <0.001
  p_values <- sapply(unlist(panels, recursive = FALSE), function(test) test$p.value)
  p_cells <- ifelse(
    p_values < 0.001,
    "$<$\\num{0.001}",
    paste0("\\num{", fmt_table(p_values), "}")
  )

  # Coefficient labels
  coef_labels <- c(
    "upstream_count_exposure-downstream_count_exposure=0" = "Upstream $-$ downstream"
  )

  # Add rows for p-values, fixed effects, and controls
  add_rows <- footer_rows(list("$p$-value, upstream $=$ downstream" = p_cells))
  attr(add_rows, "position") <- 2 + seq_len(nrow(add_rows))

  # Notes
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table tests whether spills summed over upstream overflows and over downstream overflows have equal effects on property values, for each specification of the corresponding coefficient table (radius ", RAD, "m), with the same sample, controls, and fixed effects. ", na_note, "Spill exposure is the average number of spill events per week (12/24 count) recorded at each overflow ", window$exposure, ", weighted by the inverse of its along-river distance to the property in meters and summed separately over upstream and downstream overflows. Upstream $-$ downstream is the difference between the two spill coefficients, both estimated in the same regression; its standard error uses the full variance matrix, including the covariance between the two coefficients. The $p$-value is from a two-sided t-test that the two coefficients are equal. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  # Export table
  table_latex <- modelsummary::modelsummary(
    panels,
    shape = "cbind",
    output = "latex",
    estimate = "{estimate}{stars}",
    statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table,
    coef_map = coef_labels,
    gof_map = gof_map_ttest,
    add_rows = add_rows,
    notes = " ",
    escape = FALSE,
    title = paste0("t-test of Equal Upstream and Downstream Effects of Sewage Spills (Weighted Count) on Property Values", window$title)
  )

  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0("tbl:ud-full-count-weighted-", label_suffix, "-ttest"),
    notes = custom_notes
  )

  output_path <- file.path(output_dir, paste0("ud_full_count_weighted_", file_suffix, "_ttest.tex"))
  writeLines(table_latex, output_path)
  record_export(output_path)


  # ============================================================================
  # Export Tables: Spill Hours Weekly Average
  # ============================================================================
  cat("Exporting spill hours table...\n")

  # Coefficient labels
  coef_labels <- c(
    "(Intercept)" = "Constant",
    "upstream_hrs_exposure" = "\\quad Upstream",
    "downstream_hrs_exposure" = "\\quad Downstream"
  )

  # Combined models for joint table
  panels <- models_hrs

  # Add rows for fixed effects and controls
  add_rows <- footer_rows(list("Spill hours per week (avg.)" = ""))
  attr(add_rows, "position") <- c(3, 7 + seq_len(nrow(add_rows) - 1))

  # Notes
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, ", window$sample, ", with properties and spill sites within ", LATERAL_DIST, "m of a river and within ", RIVER_DIST, "m of each other along the river. ", na_note, "The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average total number of spill hours per week recorded at each overflow ", window$exposure, ", weighted by the inverse of its along-river distance to the property in meters and summed separately over upstream and downstream overflows. A unit of exposure is one additional weekly spill hour at an overflow 1m away along the river. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  # Export table
  table_latex <- modelsummary::modelsummary(
    panels,
    shape = "cbind",
    output = "latex",
    estimate = "{estimate}{stars}",
    statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table,
    coef_map = coef_labels,
    gof_map = gof_map,
    add_rows = add_rows,
    notes = " ",
    escape = FALSE,
    title = paste0("Effect of Sewage Spills (Weighted hours) on Property Values by Direction", window$title)
  )

  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0("tbl:ud-full-hrs-weighted-", label_suffix),
    notes = custom_notes
  )

  output_path <- file.path(output_dir, paste0("ud_full_hrs_weighted_", file_suffix, ".tex"))
  writeLines(table_latex, output_path)
  record_export(output_path)


  # ============================================================================
  # Export Tables: t-test, Spill Hours Weekly Average
  # ============================================================================
  cat("Exporting spill hours t-test table...\n")

  # Null hypothesis: equal upstream and downstream coefficients
  null_hypothesis <- "upstream_hrs_exposure - downstream_hrs_exposure = 0"

  # Combined t-tests for joint table
  panels <- purrr::map_depth(
    models_hrs, 2,
    function(model) marginaleffects::hypotheses(model, hypothesis = null_hypothesis)
  )

  # p-values, with those below 0.001 shown as <0.001
  p_values <- sapply(unlist(panels, recursive = FALSE), function(test) test$p.value)
  p_cells <- ifelse(
    p_values < 0.001,
    "$<$\\num{0.001}",
    paste0("\\num{", fmt_table(p_values), "}")
  )

  # Coefficient labels
  coef_labels <- c(
    "upstream_hrs_exposure-downstream_hrs_exposure=0" = "Upstream $-$ downstream"
  )

  # Add rows for p-values, fixed effects, and controls
  add_rows <- footer_rows(list("$p$-value, upstream $=$ downstream" = p_cells))
  attr(add_rows, "position") <- 2 + seq_len(nrow(add_rows))

  # Notes
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table tests whether spills summed over upstream overflows and over downstream overflows have equal effects on property values, for each specification of the corresponding coefficient table (radius ", RAD, "m), with the same sample, controls, and fixed effects. ", na_note, "Spill exposure is the average total number of spill hours per week recorded at each overflow ", window$exposure, ", weighted by the inverse of its along-river distance to the property in meters and summed separately over upstream and downstream overflows. Upstream $-$ downstream is the difference between the two spill coefficients, both estimated in the same regression; its standard error uses the full variance matrix, including the covariance between the two coefficients. The $p$-value is from a two-sided t-test that the two coefficients are equal. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  # Export table
  table_latex <- modelsummary::modelsummary(
    panels,
    shape = "cbind",
    output = "latex",
    estimate = "{estimate}{stars}",
    statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table,
    coef_map = coef_labels,
    gof_map = gof_map_ttest,
    add_rows = add_rows,
    notes = " ",
    escape = FALSE,
    title = paste0("t-test of Equal Upstream and Downstream Effects of Sewage Spills (Weighted Hours) on Property Values", window$title)
  )

  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0("tbl:ud-full-hrs-weighted-", label_suffix, "-ttest"),
    notes = custom_notes
  )

  output_path <- file.path(output_dir, paste0("ud_full_hrs_weighted_", file_suffix, "_ttest.tex"))
  writeLines(table_latex, output_path)
  record_export(output_path)
}


# ==============================================================================
# 5. Run for all radii and exposure windows
# ==============================================================================
for (window in WINDOWS) {
  purrr::walk(RADII, run_for_radius, window = window)
}


# ==============================================================================
# 6. Summary
# ==============================================================================
cat("\nLaTeX tables exported to:", output_dir, "\n")
for (file in exported_files) {
  cat("  - ", file, "\n", sep = "")
}
