# ==============================================================================
# Upstream/Downstream Regression Analysis: Nearest Upstream and Downstream Site
# ==============================================================================
#
# Purpose: Estimate the effect of sewage spills on property values using
#          continuous weekly average measures (spill count and hours) at the
#          nearest upstream and the nearest downstream overflow, entered as two
#          regressors and controlling for the along-river distance to each.
#          Panel A: Sales (log house prices), Panel B: Rentals (log rental
#          prices). For each main coefficient table, a second table reports
#          t-tests that the upstream and downstream coefficients are equal.
#
#          The analysis is run for every along-river distance in RIVER_DISTS
#          and exposure window in WINDOWS (see Configuration); each writes
#          its own suffixed tables.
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
# Outputs (one per river distance in RIVER_DISTS):
#   - output/tables/ud_both_dir_count_dist_river_<RIVER_DIST>m.tex
#   - output/tables/ud_both_dir_count_dist_river_<RIVER_DIST>m_lsoa.tex
#   - output/tables/ud_both_dir_count_dist_river_<RIVER_DIST>m_district_year.tex
#   - output/tables/ud_both_dir_count_dist_river_<RIVER_DIST>m_ttest.tex
#   - output/tables/ud_both_dir_count_dist_river_<RIVER_DIST>m_12m.tex
#   - output/tables/ud_both_dir_count_dist_river_<RIVER_DIST>m_12m_ttest.tex
#   - output/tables/ud_both_dir_hrs_dist_river_<RIVER_DIST>m.tex
#   - output/tables/ud_both_dir_hrs_dist_river_<RIVER_DIST>m_ttest.tex
#   - output/tables/ud_both_dir_hrs_dist_river_<RIVER_DIST>m_12m.tex
#   - output/tables/ud_both_dir_hrs_dist_river_<RIVER_DIST>m_12m_ttest.tex
#
# ==============================================================================


# ==============================================================================
# 1. Configuration
# ==============================================================================
# Along-river distances (m) to run. Each writes its own suffixed tables.
RIVER_DISTS  <- c(250L, 500L, 1000L)
RAD          <- 1000L
LATERAL_DIST <- 250L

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

# tabularray layout shared by every table
postprocess_table <- function(latex_str, label, notes) {
  fit_tblr_latex(
    latex_str,
    label = label,
    notes = notes,
    hspan = "even",
    rowsep = "0.1pt"
  )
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
# 3. Property and river data (loaded once)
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

# Goodness of fit map (river-distance-independent)
gof_map <- tibble::tribble(
  ~raw           , ~clean          , ~fmt ,
  "nobs"         , "Observations"  ,    0 ,
  "adj.r.squared", "Adj. R-squared",    3
)

# Goodness of fit map for t-test tables (river-distance-independent)
gof_map_ttest <- tibble::tribble(
  ~raw   , ~clean         , ~fmt ,
  "nobs" , "Observations" ,    0
)


# ==============================================================================
# 4. Per-river-distance analysis
# ==============================================================================
run_for_river_dist <- function(RIVER_DIST, window) {

  cat("\n====================== River distance:", RIVER_DIST, "m, exposure", window$exposure, "======================\n")

  file_suffix <- paste0(RIVER_DIST, "m", window$suffix)
  label_suffix <- gsub("_", "-", file_suffix)

  # ============================================================================
  # Panel A: Sales
  # ============================================================================

  # Cross-section data with spill metrics, at the Euclidean radius
  dat_cs_sales <- arrow::open_dataset(
    here::here("data", "processed", "cross_section", "sales", window$sales_dataset)
  ) |>
    filter(radius == RAD) |>
    collect()

  # Upstream/downstream pairs within the distance limits
  upstream_downstream_sales <- ud_sales_raw |>
    mutate(
      direction = ifelse(direction == 1, 1, 0),
      dist_river_m = abs(signed_dist_m)
    ) |>
    filter(
      spill_lateral_m <= LATERAL_DIST,
      house_lateral_m <= LATERAL_DIST,
      dist_river_m <= RIVER_DIST,
      spill_house_euclid_m <= RAD
    )

  dat_sales_pairs <- dat_cs_sales |>
    inner_join(upstream_downstream_sales, by = c("house_id", "site_id"))

  # Nearest site on each side; a site at 0m counts on both sides
  nearest_up_sales <- dat_sales_pairs |>
    filter(direction == 1 | dist_river_m == 0) |>
    arrange(house_id, dist_river_m, distance_m) |>
    group_by(house_id) |>
    slice_head(n = 1) |>
    ungroup() |>
    select(
      house_id,
      site_id_up = site_id,
      count_up = spill_count_weekly_avg,
      hrs_up = spill_hrs_weekly_avg,
      dist_river_up_m = dist_river_m
    )

  nearest_down_sales <- dat_sales_pairs |>
    filter(direction == 0 | dist_river_m == 0) |>
    arrange(house_id, dist_river_m, distance_m) |>
    group_by(house_id) |>
    slice_head(n = 1) |>
    ungroup() |>
    select(
      house_id,
      site_id_down = site_id,
      count_down = spill_count_weekly_avg,
      hrs_down = spill_hrs_weekly_avg,
      dist_river_down_m = dist_river_m
    )

  # Prepare Sales Data ---------------------------------------------------------
  # Properties with a site on each side, dropping those whose nearest site is at
  # 0m or has missing spill data
  dat_pair_sales <- nearest_up_sales |>
    inner_join(nearest_down_sales, by = "house_id") |>
    filter(
      dist_river_up_m > 0,
      dist_river_down_m > 0,
      !is.na(count_up), !is.na(hrs_up),
      !is.na(count_down), !is.na(hrs_down)
    ) |>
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

  cat("  Sales observations:", nrow(dat_pair_sales), "\n")


  # ============================================================================
  # Panel B: Rentals
  # ============================================================================

  # Cross-section data with spill metrics, at the Euclidean radius
  dat_cs_rentals <- arrow::open_dataset(
    here::here("data", "processed", "cross_section", "rentals", window$rentals_dataset)
  ) |>
    filter(radius == RAD) |>
    collect()

  # Upstream/downstream pairs within the distance limits
  upstream_downstream_rentals <- ud_rentals_raw |>
    mutate(
      direction = ifelse(direction == 1, 1, 0),
      dist_river_m = abs(signed_dist_m)
    ) |>
    filter(
      spill_lateral_m <= LATERAL_DIST,
      rental_lateral_m <= LATERAL_DIST,
      dist_river_m <= RIVER_DIST,
      spill_rental_euclid_m <= RAD
    )

  dat_rental_pairs <- dat_cs_rentals |>
    inner_join(upstream_downstream_rentals, by = c("rental_id", "site_id"))

  # Nearest site on each side; a site at 0m counts on both sides
  nearest_up_rentals <- dat_rental_pairs |>
    filter(direction == 1 | dist_river_m == 0) |>
    arrange(rental_id, dist_river_m, distance_m) |>
    group_by(rental_id) |>
    slice_head(n = 1) |>
    ungroup() |>
    select(
      rental_id,
      site_id_up = site_id,
      count_up = spill_count_weekly_avg,
      hrs_up = spill_hrs_weekly_avg,
      dist_river_up_m = dist_river_m
    )

  nearest_down_rentals <- dat_rental_pairs |>
    filter(direction == 0 | dist_river_m == 0) |>
    arrange(rental_id, dist_river_m, distance_m) |>
    group_by(rental_id) |>
    slice_head(n = 1) |>
    ungroup() |>
    select(
      rental_id,
      site_id_down = site_id,
      count_down = spill_count_weekly_avg,
      hrs_down = spill_hrs_weekly_avg,
      dist_river_down_m = dist_river_m
    )

  # Prepare Rental Data --------------------------------------------------------
  # Properties with a site on each side, dropping those whose nearest site is at
  # 0m or has missing spill data
  dat_pair_rentals <- nearest_up_rentals |>
    inner_join(nearest_down_rentals, by = "rental_id") |>
    filter(
      dist_river_up_m > 0,
      dist_river_down_m > 0,
      !is.na(count_up), !is.na(hrs_up),
      !is.na(count_down), !is.na(hrs_down)
    ) |>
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

  cat("  Rental observations:", nrow(dat_pair_rentals), "\n")


  # ============================================================================
  # Estimate Models: Spill Count Weekly Average
  # ============================================================================
  cat("Estimating spill count models...\n")

  models_count <- purrr::map(
    purrr::set_names(window$layouts),
    function(layout) {
      estimate_panels(
        "count_up + count_down + dist_river_up_m + dist_river_down_m",
        dat_pair_sales, dat_pair_rentals, layout
      )
    }
  )


  # ============================================================================
  # Estimate Models: Spill Hours Weekly Average
  # ============================================================================
  cat("Estimating spill hrs models...\n")

  models_hrs <- estimate_panels(
    "hrs_up + hrs_down + dist_river_up_m + dist_river_down_m",
    dat_pair_sales, dat_pair_rentals
  )


  # ============================================================================
  # Export Tables: Spill Count Weekly Average
  # ============================================================================
  cat("Exporting spill count tables...\n")

  # Coefficient labels
  coef_labels <- c(
    "(Intercept)" = "Constant",
    "count_up" = "\\quad Nearest upstream site",
    "count_down" = "\\quad Nearest downstream site"
  )

  for (layout in window$layouts) {
    panels <- models_count[[layout]]
    n_columns <- length(panels[[1]])

    # Add rows for fixed effects and controls; the district-year columns report
    # no constant
    add_rows <- footer_rows(
      list("Spills per week (avg.)" = "", "River distance to each site" = "Yes"),
      layout
    )
    heading_row <- if (layout == "district_year") 1 else 3
    attr(add_rows, "position") <- c(heading_row, heading_row + 4 + seq_len(nrow(add_rows) - 1))

    # Notes
    custom_notes <- paste0(
      "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values, in England, ", window$sample, ". Each property is matched to its nearest upstream and its nearest downstream overflow, both the closest of their direction measured along the river, and the sample is restricted to properties that have at least one overflow in each direction. Properties and spill sites are within ", LATERAL_DIST, "m (lateral) of a river, within ", RIVER_DIST, "m of each other along the river, and within ", RAD, "m Euclidean. Properties whose nearest upstream or nearest downstream overflow is snapped to the same point on the river or has no spill record are dropped. The dependent variable is the log transaction price for sales (columns 1--", n_columns, ") or log weekly asking rent for rentals (columns ", n_columns + 1, "--", 2 * n_columns, "). Spill exposure is the average number of spill events per week (12/24 count) recorded at an overflow within ", RIVER_DIST, "m along the river ", window$exposure, ". The two overflows enter as separate regressors, so no restriction is imposed linking their coefficients. Every specification in this table also controls for the along-river distance from the property to each of the two retained sites, in metres; those two coefficients are not reported. Property controls include type, new-build status, and tenure for sales; and type, bedrooms, and bathrooms for rentals. ", if (layout != "district_year") paste0(spec_trend_note(), " "), spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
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
      title = paste0(
        "Effect of Sewage Spills (Count) on Property Values, Nearest Upstream ",
        "and Nearest Downstream Site, Controlling for River Distance (river ",
        RIVER_DIST, "m)", window$title, COUNT_LAYOUT_TITLES[[layout]]
      )
    )

    table_latex <- postprocess_table(
      table_latex,
      label = paste0("tbl:ud-both-dir-count-dist-river-", label_suffix, gsub("_", "-", COUNT_LAYOUT_FILES[[layout]])),
      notes = custom_notes
    )

    output_path <- file.path(output_dir, paste0("ud_both_dir_count_dist_river_", file_suffix, COUNT_LAYOUT_FILES[[layout]], ".tex"))
    writeLines(table_latex, output_path)
    record_export(output_path)
  }


  # ============================================================================
  # Export Tables: t-test, Spill Count Weekly Average
  # ============================================================================
  cat("Exporting spill count t-test table...\n")

  # Null hypothesis: equal upstream and downstream coefficients
  null_hypothesis <- "count_up - count_down = 0"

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
    "count_up-count_down=0" = "Upstream $-$ downstream"
  )

  # Add rows for p-values, fixed effects, and controls
  add_rows <- footer_rows(list(
    "$p$-value, upstream $=$ downstream" = p_cells,
    "River distance to each site" = "Yes"
  ))
  attr(add_rows, "position") <- 2 + seq_len(nrow(add_rows))

  # Notes
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table tests whether spills at the nearest upstream and at the nearest downstream overflow have equal effects on property values, for each specification of the corresponding coefficient table (river ", RIVER_DIST, "m), with the same sample, controls, and fixed effects. Spill exposure is the average number of spill events per week (12/24 count) recorded at each overflow ", window$exposure, ". Upstream $-$ downstream is the difference between the two spill coefficients, both estimated in the same regression; its standard error uses the full variance matrix, including the covariance between the two coefficients. The $p$-value is from a two-sided t-test that the two coefficients are equal. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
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
    title = paste0(
      "t-test of Equal Upstream and Downstream Effects of Sewage Spills (Count), ",
      "Nearest Upstream and Nearest Downstream Site, Controlling for River ",
      "Distance (river ", RIVER_DIST, "m)", window$title
    )
  )

  table_latex <- postprocess_table(
    table_latex,
    label = paste0("tbl:ud-both-dir-count-dist-river-", label_suffix, "-ttest"),
    notes = custom_notes
  )

  output_path <- file.path(output_dir, paste0("ud_both_dir_count_dist_river_", file_suffix, "_ttest.tex"))
  writeLines(table_latex, output_path)
  record_export(output_path)


  # ============================================================================
  # Export Tables: Spill Hours Weekly Average
  # ============================================================================
  cat("Exporting spill hours table...\n")

  # Coefficient labels
  coef_labels <- c(
    "(Intercept)" = "Constant",
    "hrs_up" = "\\quad Nearest upstream site",
    "hrs_down" = "\\quad Nearest downstream site"
  )

  # Combined models for joint table
  panels <- models_hrs

  # Add rows for fixed effects and controls
  add_rows <- footer_rows(
    list("Spill hours per week (avg.)" = "", "River distance to each site" = "Yes")
  )
  attr(add_rows, "position") <- c(3, 7 + seq_len(nrow(add_rows) - 1))

  # Notes
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values, in England, ", window$sample, ". Each property is matched to its nearest upstream and its nearest downstream overflow, both the closest of their direction measured along the river, and the sample is restricted to properties that have at least one overflow in each direction. Properties and spill sites are within ", LATERAL_DIST, "m (lateral) of a river, within ", RIVER_DIST, "m of each other along the river, and within ", RAD, "m Euclidean. Properties whose nearest upstream or nearest downstream overflow is snapped to the same point on the river or has no spill record are dropped. The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is the average total spill hours per week recorded at an overflow within ", RIVER_DIST, "m along the river ", window$exposure, ". The two overflows enter as separate regressors, so no restriction is imposed linking their coefficients. Every specification in this table also controls for the along-river distance from the property to each of the two retained sites, in metres; those two coefficients are not reported. Property controls include type, new-build status, and tenure for sales; and type, bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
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
    title = paste0(
      "Effect of Sewage Spills (Hours) on Property Values, Nearest Upstream ",
      "and Nearest Downstream Site, Controlling for River Distance (river ",
      RIVER_DIST, "m)", window$title
    )
  )

  table_latex <- postprocess_table(
    table_latex,
    label = paste0("tbl:ud-both-dir-hrs-dist-river-", label_suffix),
    notes = custom_notes
  )

  output_path <- file.path(output_dir, paste0("ud_both_dir_hrs_dist_river_", file_suffix, ".tex"))
  writeLines(table_latex, output_path)
  record_export(output_path)


  # ============================================================================
  # Export Tables: t-test, Spill Hours Weekly Average
  # ============================================================================
  cat("Exporting spill hours t-test table...\n")

  # Null hypothesis: equal upstream and downstream coefficients
  null_hypothesis <- "hrs_up - hrs_down = 0"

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
    "hrs_up-hrs_down=0" = "Upstream $-$ downstream"
  )

  # Add rows for p-values, fixed effects, and controls
  add_rows <- footer_rows(list(
    "$p$-value, upstream $=$ downstream" = p_cells,
    "River distance to each site" = "Yes"
  ))
  attr(add_rows, "position") <- 2 + seq_len(nrow(add_rows))

  # Notes
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table tests whether spills at the nearest upstream and at the nearest downstream overflow have equal effects on property values, for each specification of the corresponding coefficient table (river ", RIVER_DIST, "m), with the same sample, controls, and fixed effects. Spill exposure is the average total spill hours per week recorded at each overflow ", window$exposure, ". Upstream $-$ downstream is the difference between the two spill coefficients, both estimated in the same regression; its standard error uses the full variance matrix, including the covariance between the two coefficients. The $p$-value is from a two-sided t-test that the two coefficients are equal. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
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
    title = paste0(
      "t-test of Equal Upstream and Downstream Effects of Sewage Spills (Hours), ",
      "Nearest Upstream and Nearest Downstream Site, Controlling for River ",
      "Distance (river ", RIVER_DIST, "m)", window$title
    )
  )

  table_latex <- postprocess_table(
    table_latex,
    label = paste0("tbl:ud-both-dir-hrs-dist-river-", label_suffix, "-ttest"),
    notes = custom_notes
  )

  output_path <- file.path(output_dir, paste0("ud_both_dir_hrs_dist_river_", file_suffix, "_ttest.tex"))
  writeLines(table_latex, output_path)
  record_export(output_path)
}


# ==============================================================================
# 5. Run for all river distances and exposure windows
# ==============================================================================
for (window in WINDOWS) {
  purrr::walk(RIVER_DISTS, run_for_river_dist, window = window)
}


# ==============================================================================
# 6. Summary
# ==============================================================================
cat("\nLaTeX tables exported to:", output_dir, "\n")
for (file in exported_files) {
  cat("  - ", file, "\n", sep = "")
}
