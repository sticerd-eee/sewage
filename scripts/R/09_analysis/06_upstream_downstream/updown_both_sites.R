# ==============================================================================
# Upstream/Downstream Regression Analysis: Paired Nearest Overflows
# ==============================================================================
#
# Purpose: Estimate whether sewage spills at a property's nearest upstream
#          overflow affect its value differently from spills at its nearest
#          downstream overflow.
#
# Author: Alina Zeltikova
# Date: 2026-10-06
#
# Inputs:
#   - data/processed/analysis_datasets/cross_section/sales/prior_to_sale_site_group_pairs/ - House-site pairs
#   - data/processed/analysis_datasets/cross_section/rentals/prior_to_rental_site_group_pairs/ - Rental-site pairs
#   - data/processed/analysis_datasets/cross_section/sales/prior_12_months_to_sale_site_group_pairs/ - House-site pairs, twelve-month window
#   - data/processed/analysis_datasets/cross_section/rentals/prior_12_months_to_rental_site_group_pairs/ - Rental-site pairs, twelve-month window
#   - data/processed/transactions/sales.parquet - House sales transactions
#   - data/processed/transactions/rentals.parquet - Rental transactions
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
RIVER_DISTS <- c(250L, 500L, 1000L)
RAD         <- 1000L


# ==============================================================================
# 2. Setup
# ==============================================================================

source(here::here("scripts", "R", "utils", "script_setup.R"))

REQUIRED_PACKAGES <- c(
  "arrow",
  "dplyr",
  "fixest",
  "forcats",
  "here",
  "marginaleffects",
  "modelsummary",
  "purrr",
  "rio",
  "tibble"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages(library(dplyr))

source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
source(here::here("scripts", "R", "utils", "district_utils.R"))
source(here::here("scripts", "R", "09_analysis", "06_upstream_downstream", "updown_utils.R"))

# Output Directory Setup -------------------------------------------------------
output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}


# ==============================================================================
# 3. Property and River Data
# ==============================================================================

sales <- load_sales()
rentals <- load_rentals()
ud_sales <- load_river_pairs("spill_house_signed.csv")
ud_rentals <- load_river_pairs("spill_rental_signed.csv")


# ==============================================================================
# 4. Per-River-Distance Analysis
# ==============================================================================
run_for_river_dist <- function(RIVER_DIST, window, dat_cs_sales, dat_cs_rentals) {

  cat("\n====================== River distance:", RIVER_DIST, "m, exposure", window$exposure, "======================\n")

  file_suffix <- paste0(RIVER_DIST, "m", window$suffix)
  label_suffix <- gsub("_", "-", file_suffix)

  # ============================================================================
  # Sales Sample
  # ============================================================================

  # Upstream/downstream pairs within the distance limits
  upstream_downstream_sales <- ud_sales |>
    filter(
      spill_lateral_m <= LATERAL_DIST,
      house_lateral_m <= LATERAL_DIST,
      dist_river_m <= RIVER_DIST,
      spill_house_euclid_m <= RAD
    )

  dat_sales_pairs <- dat_cs_sales |>
    inner_join(upstream_downstream_sales, by = c("house_id", "site_id"))

  # Nearest overflow in each direction along the river. Ties on river distance
  # go to the smaller straight-line distance, and any that remain are summed. An
  # overflow at 0m counts in both directions, and properties nearest to one are
  # dropped below.
  nearest_up_sales <- dat_sales_pairs |>
    filter(direction == 1 | dist_river_m == 0) |>
    group_by(house_id) |>
    filter(dist_river_m == min(dist_river_m)) |>
    filter(distance_m == min(distance_m)) |>
    summarise(
      count_up = sum(spill_count_weekly_avg),
      hrs_up = sum(spill_hrs_weekly_avg),
      dist_river_up_m = first(dist_river_m)
    )

  nearest_down_sales <- dat_sales_pairs |>
    filter(direction == 0 | dist_river_m == 0) |>
    group_by(house_id) |>
    filter(dist_river_m == min(dist_river_m)) |>
    filter(distance_m == min(distance_m)) |>
    summarise(
      count_down = sum(spill_count_weekly_avg),
      hrs_down = sum(spill_hrs_weekly_avg),
      dist_river_down_m = first(dist_river_m)
    )

  # Prepare Sales Data ---------------------------------------------------------
  # Properties with an overflow in each direction, dropping those where either
  # nearest overflow is at 0m or has missing spill data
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
  # Rental Sample
  # ============================================================================

  # Upstream/downstream pairs within the distance limits
  upstream_downstream_rentals <- ud_rentals |>
    filter(
      spill_lateral_m <= LATERAL_DIST,
      rental_lateral_m <= LATERAL_DIST,
      dist_river_m <= RIVER_DIST,
      spill_rental_euclid_m <= RAD
    )

  dat_rental_pairs <- dat_cs_rentals |>
    inner_join(upstream_downstream_rentals, by = c("rental_id", "site_id"))

  # Nearest overflow in each direction, by the same rules as for sales
  nearest_up_rentals <- dat_rental_pairs |>
    filter(direction == 1 | dist_river_m == 0) |>
    group_by(rental_id) |>
    filter(dist_river_m == min(dist_river_m)) |>
    filter(distance_m == min(distance_m)) |>
    summarise(
      count_up = sum(spill_count_weekly_avg),
      hrs_up = sum(spill_hrs_weekly_avg),
      dist_river_up_m = first(dist_river_m)
    )

  nearest_down_rentals <- dat_rental_pairs |>
    filter(direction == 0 | dist_river_m == 0) |>
    group_by(rental_id) |>
    filter(dist_river_m == min(dist_river_m)) |>
    filter(distance_m == min(distance_m)) |>
    summarise(
      count_down = sum(spill_count_weekly_avg),
      hrs_down = sum(spill_hrs_weekly_avg),
      dist_river_down_m = first(dist_river_m)
    )

  # Prepare Rental Data --------------------------------------------------------
  # Properties with an overflow in each direction, dropping those where either
  # nearest overflow is at 0m or has missing spill data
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

  panels_count <- purrr::map(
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

  panels_hrs <- estimate_panels(
    "hrs_up + hrs_down + dist_river_up_m + dist_river_down_m",
    dat_pair_sales, dat_pair_rentals
  )


  # ============================================================================
  # Export Tables: Spill Count Weekly Average
  # ============================================================================
  cat("Exporting spill count tables...\n")

  coef_labels <- c(
    "(Intercept)" = "Constant",
    "count_up" = "\\quad Nearest upstream site",
    "count_down" = "\\quad Nearest downstream site"
  )

  for (layout in window$layouts) {
    count_table <- COUNT_TABLES[COUNT_TABLES$layout == layout, ]
    panels <- panels_count[[layout]]
    n_columns <- length(panels[[1]])

    # Heading above the exposure terms, footer rows below them. The constant
    # takes the first two rows, except in the district-year layout, which has
    # none.
    add_rows <- footer_rows(
      list("Spills per week (avg.)" = "", "River distance to each site" = "Yes"),
      layout
    )
    heading_row <- if (layout == "district_year") 1 else 3
    attr(add_rows, "position") <- c(heading_row, heading_row + 4 + seq_len(nrow(add_rows) - 1))

    custom_notes <- paste0(
      "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values, in England, ", window$sample, ". Each property is matched to its nearest upstream and its nearest downstream overflow, both the closest of their direction measured along the river, and the sample is restricted to properties that have at least one overflow in each direction. Spills are summed over overflows tied for nearest. Properties and spill sites are within ", LATERAL_DIST, "m (lateral) of a river, within ", RIVER_DIST, "m of each other along the river, and within ", RAD, "m Euclidean. Properties whose nearest upstream or nearest downstream overflow is snapped to the same point on the river or has no spill record are dropped. The dependent variable is the log transaction price for sales (columns 1--", n_columns, ") or log weekly asking rent for rentals (columns ", n_columns + 1, "--", 2 * n_columns, "). Spill exposure is the average number of spill events per week (12/24 count) recorded at an overflow within ", RIVER_DIST, "m along the river ", window$exposure, ". The two overflows enter as separate regressors, so no restriction is imposed linking their coefficients. Every specification in this table also controls for the along-river distance from the property to each of the two retained sites, in metres; those two coefficients are not reported. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", if (layout != "district_year") paste0(spec_trend_note(), " "), spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
    )

    write_regression_table(
      panels,
      coef_map = coef_labels,
      title = paste0(
        "Effect of Sewage Spills (Count) on Property Values, Nearest Upstream ",
        "and Nearest Downstream Site, Controlling for River Distance (river ",
        RIVER_DIST, "m)", window$title, count_table$title_suffix
      ),
      label = paste0("tbl:ud-both-dir-count-dist-river-", label_suffix, gsub("_", "-", count_table$file_suffix)),
      notes = custom_notes,
      path = file.path(output_dir, paste0("ud_both_dir_count_dist_river_", file_suffix, count_table$file_suffix, ".tex")),
      add_rows = add_rows,
      hspan = "even"
    )
  }


  # ============================================================================
  # Export Tables: t-test, Spill Count Weekly Average
  # ============================================================================
  cat("Exporting spill count t-test table...\n")

  # Null hypothesis: equal upstream and downstream coefficients
  null_hypothesis <- "count_up - count_down = 0"

  # t-test of the upstream-downstream difference in each column
  panels <- purrr::map_depth(
    panels_count$main, 2,
    function(model) marginaleffects::hypotheses(model, hypothesis = null_hypothesis)
  )

  # p-values, with those below 0.001 shown as <0.001
  p_values <- sapply(unlist(panels, recursive = FALSE), function(test) test$p.value)
  p_cells <- ifelse(
    p_values < 0.001,
    "$<$\\num{0.001}",
    paste0("\\num{", fmt_table(p_values), "}")
  )

  coef_labels <- c(
    "count_up-count_down=0" = "Upstream $-$ downstream"
  )

  add_rows <- footer_rows(list(
    "$p$-value, upstream $=$ downstream" = p_cells,
    "River distance to each site" = "Yes"
  ))
  attr(add_rows, "position") <- "coef_end"

  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table tests whether spills at the nearest upstream and at the nearest downstream overflow have equal effects on property values, for each specification of the corresponding coefficient table (river ", RIVER_DIST, "m), with the same sample, controls, and fixed effects. Spill exposure is the average number of spill events per week (12/24 count) recorded at each overflow ", window$exposure, ". Upstream $-$ downstream is the difference between the two spill coefficients, both estimated in the same regression; its standard error uses the full variance matrix, including the covariance between the two coefficients. The $p$-value is from a two-sided t-test that the two coefficients are equal. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  write_regression_table(
    panels,
    coef_map = coef_labels,
    title = paste0(
      "t-test of Equal Upstream and Downstream Effects of Sewage Spills (Count), ",
      "Nearest Upstream and Nearest Downstream Site, Controlling for River ",
      "Distance (river ", RIVER_DIST, "m)", window$title
    ),
    label = paste0("tbl:ud-both-dir-count-dist-river-", label_suffix, "-ttest"),
    notes = custom_notes,
    path = file.path(output_dir, paste0("ud_both_dir_count_dist_river_", file_suffix, "_ttest.tex")),
    add_rows = add_rows,
    gof_map = gof_map_ttest,
    hspan = "even"
  )


  # ============================================================================
  # Export Tables: Spill Hours Weekly Average
  # ============================================================================
  cat("Exporting spill hours table...\n")

  coef_labels <- c(
    "(Intercept)" = "Constant",
    "hrs_up" = "\\quad Nearest upstream site",
    "hrs_down" = "\\quad Nearest downstream site"
  )

  panels <- panels_hrs

  # Heading above the exposure terms, footer rows below them
  add_rows <- footer_rows(
    list("Spill hours per week (avg.)" = "", "River distance to each site" = "Yes")
  )
  attr(add_rows, "position") <- c(3, 7 + seq_len(nrow(add_rows) - 1))

  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values, in England, ", window$sample, ". Each property is matched to its nearest upstream and its nearest downstream overflow, both the closest of their direction measured along the river, and the sample is restricted to properties that have at least one overflow in each direction. Spills are summed over overflows tied for nearest. Properties and spill sites are within ", LATERAL_DIST, "m (lateral) of a river, within ", RIVER_DIST, "m of each other along the river, and within ", RAD, "m Euclidean. Properties whose nearest upstream or nearest downstream overflow is snapped to the same point on the river or has no spill record are dropped. The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is the average total spill hours per week recorded at an overflow within ", RIVER_DIST, "m along the river ", window$exposure, ". The two overflows enter as separate regressors, so no restriction is imposed linking their coefficients. Every specification in this table also controls for the along-river distance from the property to each of the two retained sites, in metres; those two coefficients are not reported. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  write_regression_table(
    panels,
    coef_map = coef_labels,
    title = paste0(
      "Effect of Sewage Spills (Hours) on Property Values, Nearest Upstream ",
      "and Nearest Downstream Site, Controlling for River Distance (river ",
      RIVER_DIST, "m)", window$title
    ),
    label = paste0("tbl:ud-both-dir-hrs-dist-river-", label_suffix),
    notes = custom_notes,
    path = file.path(output_dir, paste0("ud_both_dir_hrs_dist_river_", file_suffix, ".tex")),
    add_rows = add_rows,
    hspan = "even"
  )


  # ============================================================================
  # Export Tables: t-test, Spill Hours Weekly Average
  # ============================================================================
  cat("Exporting spill hours t-test table...\n")

  # Null hypothesis: equal upstream and downstream coefficients
  null_hypothesis <- "hrs_up - hrs_down = 0"

  # t-test of the upstream-downstream difference in each column
  panels <- purrr::map_depth(
    panels_hrs, 2,
    function(model) marginaleffects::hypotheses(model, hypothesis = null_hypothesis)
  )

  # p-values, with those below 0.001 shown as <0.001
  p_values <- sapply(unlist(panels, recursive = FALSE), function(test) test$p.value)
  p_cells <- ifelse(
    p_values < 0.001,
    "$<$\\num{0.001}",
    paste0("\\num{", fmt_table(p_values), "}")
  )

  coef_labels <- c(
    "hrs_up-hrs_down=0" = "Upstream $-$ downstream"
  )

  add_rows <- footer_rows(list(
    "$p$-value, upstream $=$ downstream" = p_cells,
    "River distance to each site" = "Yes"
  ))
  attr(add_rows, "position") <- "coef_end"

  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table tests whether spills at the nearest upstream and at the nearest downstream overflow have equal effects on property values, for each specification of the corresponding coefficient table (river ", RIVER_DIST, "m), with the same sample, controls, and fixed effects. Spill exposure is the average total spill hours per week recorded at each overflow ", window$exposure, ". Upstream $-$ downstream is the difference between the two spill coefficients, both estimated in the same regression; its standard error uses the full variance matrix, including the covariance between the two coefficients. The $p$-value is from a two-sided t-test that the two coefficients are equal. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  write_regression_table(
    panels,
    coef_map = coef_labels,
    title = paste0(
      "t-test of Equal Upstream and Downstream Effects of Sewage Spills (Hours), ",
      "Nearest Upstream and Nearest Downstream Site, Controlling for River ",
      "Distance (river ", RIVER_DIST, "m)", window$title
    ),
    label = paste0("tbl:ud-both-dir-hrs-dist-river-", label_suffix, "-ttest"),
    notes = custom_notes,
    path = file.path(output_dir, paste0("ud_both_dir_hrs_dist_river_", file_suffix, "_ttest.tex")),
    add_rows = add_rows,
    gof_map = gof_map_ttest,
    hspan = "even"
  )
}


# ==============================================================================
# 5. Run for All River Distances and Exposure Windows
# ==============================================================================
for (window in WINDOWS) {
  # Property-overflow pairs within the radius, with exposure over the window
  dat_cs_sales <- arrow::open_dataset(
    here::here("data", "processed", "analysis_datasets", "cross_section", "sales", window$sales_dataset)
  ) |>
    filter(radius == RAD) |>
    select(
      house_id, site_id, distance_m, spill_count_weekly_avg,
      spill_hrs_weekly_avg
    ) |>
    collect()

  dat_cs_rentals <- arrow::open_dataset(
    here::here("data", "processed", "analysis_datasets", "cross_section", "rentals", window$rentals_dataset)
  ) |>
    filter(radius == RAD) |>
    select(
      rental_id, site_id, distance_m, spill_count_weekly_avg,
      spill_hrs_weekly_avg
    ) |>
    collect()

  purrr::walk(
    RIVER_DISTS,
    run_for_river_dist,
    window = window,
    dat_cs_sales = dat_cs_sales,
    dat_cs_rentals = dat_cs_rentals
  )
}
