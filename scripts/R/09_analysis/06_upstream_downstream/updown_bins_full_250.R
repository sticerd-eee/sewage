# ==============================================================================
# Upstream/Downstream Regression Analysis: Spill Exposure by River Distance Bin
# ==============================================================================
#
# Purpose: Estimate whether the effect of upstream and downstream sewage spills
#          on property values varies with the distance to the overflow along the
#          river.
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
# Outputs:
#   - output/tables/ud_full_bins_count_250m.tex
#   - output/tables/ud_full_bins_count_250m_lsoa.tex
#   - output/tables/ud_full_bins_count_250m_district_year.tex
#   - output/tables/ud_full_bins_count_250m_ttest.tex
#   - output/tables/ud_full_bins_count_250m_12m.tex
#   - output/tables/ud_full_bins_count_250m_12m_ttest.tex
#   - output/tables/ud_full_bins_hrs_250m.tex
#   - output/tables/ud_full_bins_hrs_250m_ttest.tex
#   - output/tables/ud_full_bins_hrs_250m_12m.tex
#   - output/tables/ud_full_bins_hrs_250m_12m_ttest.tex
#
# ==============================================================================


# ==============================================================================
# 1. Configuration
# ==============================================================================
RAD        <- 250L
RIVER_DIST <- 250L
BIN_BREAKS <- c(0, 50, 100, 150, RIVER_DIST)
BIN_LABELS <- c("b0_50", "b50_100", "b100_150", "b150_250")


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

# Table Helpers ----------------------------------------------------------------
# Switch a table to longtblr so it can break across pages
make_longtblr <- function(latex_str) {
  latex_str <- sub("\\\\begin\\{table\\}(\\[H\\])?\\n\\\\centering\\n", "", latex_str)
  latex_str <- sub("\\n\\\\end\\{table\\}", "", latex_str)
  gsub("talltblr", "longtblr", latex_str)
}


# ==============================================================================
# 3. Property and River Data
# ==============================================================================

sales <- load_sales()
rentals <- load_rentals()
ud_sales <- load_river_pairs("spill_house_signed.csv")
ud_rentals <- load_river_pairs("spill_rental_signed.csv")


# ==============================================================================
# 4. Per-Window Analysis
# ==============================================================================
run_for_window <- function(window) {

  cat("\n========== Exposure", window$exposure, "==========\n")

  file_suffix <- paste0(RAD, "m", window$suffix)
  label_suffix <- gsub("_", "-", file_suffix)

  # ============================================================================
  # Sales Sample
  # ============================================================================

  # Load Sales Data ------------------------------------------------------------
  cat("Loading sales data...\n")

  # Property-overflow pairs with spill exposure over the window
  dat_cs_sales <- arrow::open_dataset(
    here::here("data", "processed", "analysis_datasets", "cross_section", "sales", window$sales_dataset)
  ) |>
    filter(radius == RAD) |>
    select(house_id, site_id, spill_count_weekly_avg, spill_hrs_weekly_avg) |>
    collect()

  # Upstream/downstream pairs within the distance limits
  upstream_downstream_sales <- ud_sales |>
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

  # Sentences added to every table note
  sample_note <- paste0(
    "Properties are excluded where any overflow within the radius has an ",
    "incomplete spill record over the exposure window, since measured spill ",
    "exposure would otherwise be understated. Overflows snapped to the same ",
    "point on the river as the property are neither upstream nor downstream ",
    "and are dropped. "
  )

  # Prepare Sales Data ---------------------------------------------------------
  cat("Preparing sales data...\n")

  dat_sales_pairs <- dat_cs_sales |>
    anti_join(houses_spill_na, by = "house_id") |>
    inner_join(upstream_downstream_sales, by = c("house_id", "site_id")) |>
    filter(!is.na(direction)) |>
    mutate(
      bin = cut(dist_river_m, breaks = BIN_BREAKS, labels = BIN_LABELS,
                right = TRUE, include.lowest = TRUE)
    )

  # Exposure summed by direction and river distance bin
  dat_sales_clean <- dat_sales_pairs |>
    group_by(house_id) |>
    summarise(
      up_count_0_50      = sum(spill_count_weekly_avg * (direction == 1) * (bin == BIN_LABELS[1])),
      up_count_50_100    = sum(spill_count_weekly_avg * (direction == 1) * (bin == BIN_LABELS[2])),
      up_count_100_150   = sum(spill_count_weekly_avg * (direction == 1) * (bin == BIN_LABELS[3])),
      up_count_150_250   = sum(spill_count_weekly_avg * (direction == 1) * (bin == BIN_LABELS[4])),
      down_count_0_50    = sum(spill_count_weekly_avg * (direction == 0) * (bin == BIN_LABELS[1])),
      down_count_50_100  = sum(spill_count_weekly_avg * (direction == 0) * (bin == BIN_LABELS[2])),
      down_count_100_150 = sum(spill_count_weekly_avg * (direction == 0) * (bin == BIN_LABELS[3])),
      down_count_150_250 = sum(spill_count_weekly_avg * (direction == 0) * (bin == BIN_LABELS[4])),
      up_hrs_0_50        = sum(spill_hrs_weekly_avg * (direction == 1) * (bin == BIN_LABELS[1])),
      up_hrs_50_100      = sum(spill_hrs_weekly_avg * (direction == 1) * (bin == BIN_LABELS[2])),
      up_hrs_100_150     = sum(spill_hrs_weekly_avg * (direction == 1) * (bin == BIN_LABELS[3])),
      up_hrs_150_250     = sum(spill_hrs_weekly_avg * (direction == 1) * (bin == BIN_LABELS[4])),
      down_hrs_0_50      = sum(spill_hrs_weekly_avg * (direction == 0) * (bin == BIN_LABELS[1])),
      down_hrs_50_100    = sum(spill_hrs_weekly_avg * (direction == 0) * (bin == BIN_LABELS[2])),
      down_hrs_100_150   = sum(spill_hrs_weekly_avg * (direction == 0) * (bin == BIN_LABELS[3])),
      down_hrs_150_250   = sum(spill_hrs_weekly_avg * (direction == 0) * (bin == BIN_LABELS[4]))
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
  # Rental Sample
  # ============================================================================

  # Load Rental Data -----------------------------------------------------------
  cat("Loading rental data...\n")

  # Property-overflow pairs with spill exposure over the window
  dat_cs_rentals <- arrow::open_dataset(
    here::here("data", "processed", "analysis_datasets", "cross_section", "rentals", window$rentals_dataset)
  ) |>
    filter(radius == RAD) |>
    select(rental_id, site_id, spill_count_weekly_avg, spill_hrs_weekly_avg) |>
    collect()

  # Upstream/downstream pairs within the distance limits
  upstream_downstream_rentals <- ud_rentals |>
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
    filter(!is.na(direction)) |>
    mutate(
      bin = cut(dist_river_m, breaks = BIN_BREAKS, labels = BIN_LABELS,
                right = TRUE, include.lowest = TRUE)
    )

  # Exposure summed by direction and river distance bin
  dat_rental_clean <- dat_rental_pairs |>
    group_by(rental_id) |>
    summarise(
      up_count_0_50      = sum(spill_count_weekly_avg * (direction == 1) * (bin == BIN_LABELS[1])),
      up_count_50_100    = sum(spill_count_weekly_avg * (direction == 1) * (bin == BIN_LABELS[2])),
      up_count_100_150   = sum(spill_count_weekly_avg * (direction == 1) * (bin == BIN_LABELS[3])),
      up_count_150_250   = sum(spill_count_weekly_avg * (direction == 1) * (bin == BIN_LABELS[4])),
      down_count_0_50    = sum(spill_count_weekly_avg * (direction == 0) * (bin == BIN_LABELS[1])),
      down_count_50_100  = sum(spill_count_weekly_avg * (direction == 0) * (bin == BIN_LABELS[2])),
      down_count_100_150 = sum(spill_count_weekly_avg * (direction == 0) * (bin == BIN_LABELS[3])),
      down_count_150_250 = sum(spill_count_weekly_avg * (direction == 0) * (bin == BIN_LABELS[4])),
      up_hrs_0_50        = sum(spill_hrs_weekly_avg * (direction == 1) * (bin == BIN_LABELS[1])),
      up_hrs_50_100      = sum(spill_hrs_weekly_avg * (direction == 1) * (bin == BIN_LABELS[2])),
      up_hrs_100_150     = sum(spill_hrs_weekly_avg * (direction == 1) * (bin == BIN_LABELS[3])),
      up_hrs_150_250     = sum(spill_hrs_weekly_avg * (direction == 1) * (bin == BIN_LABELS[4])),
      down_hrs_0_50      = sum(spill_hrs_weekly_avg * (direction == 0) * (bin == BIN_LABELS[1])),
      down_hrs_50_100    = sum(spill_hrs_weekly_avg * (direction == 0) * (bin == BIN_LABELS[2])),
      down_hrs_100_150   = sum(spill_hrs_weekly_avg * (direction == 0) * (bin == BIN_LABELS[3])),
      down_hrs_150_250   = sum(spill_hrs_weekly_avg * (direction == 0) * (bin == BIN_LABELS[4]))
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
  # Estimate Models: Spill Count Weekly Average
  # ============================================================================
  cat("Estimating spill count models...\n")

  panels_count <- purrr::map(
    purrr::set_names(window$layouts),
    function(layout) {
      estimate_panels(
        "up_count_0_50 + up_count_50_100 + up_count_100_150 + up_count_150_250 + down_count_0_50 + down_count_50_100 + down_count_100_150 + down_count_150_250",
        dat_sales_clean, dat_rental_clean, layout
      )
    }
  )


  # ============================================================================
  # Estimate Models: Spill Hours Weekly Average
  # ============================================================================
  cat("Estimating spill hrs models...\n")

  panels_hrs <- estimate_panels(
    "up_hrs_0_50 + up_hrs_50_100 + up_hrs_100_150 + up_hrs_150_250 + down_hrs_0_50 + down_hrs_50_100 + down_hrs_100_150 + down_hrs_150_250",
    dat_sales_clean, dat_rental_clean
  )


  # ============================================================================
  # Export Tables: Spill Count Weekly Average
  # ============================================================================
  cat("Exporting spill count tables...\n")

  coef_labels <- c(
    "(Intercept)" = "Constant",
    "up_count_0_50" = "\\quad Upstream 0--50m",
    "up_count_50_100" = "\\quad Upstream 50--100m",
    "up_count_100_150" = "\\quad Upstream 100--150m",
    "up_count_150_250" = "\\quad Upstream 150--250m",
    "down_count_0_50" = "\\quad Downstream 0--50m",
    "down_count_50_100" = "\\quad Downstream 50--100m",
    "down_count_100_150" = "\\quad Downstream 100--150m",
    "down_count_150_250" = "\\quad Downstream 150--250m"
  )

  for (layout in window$layouts) {
    count_table <- COUNT_TABLES[COUNT_TABLES$layout == layout, ]
    panels <- panels_count[[layout]]
    n_columns <- length(panels[[1]])

    # Heading above the exposure terms, footer rows below them. The constant
    # takes the first two rows, except in the district-year layout, which has
    # none.
    add_rows <- footer_rows(list("Spills per week (avg.)" = ""), layout)
    heading_row <- if (layout == "district_year") 1 else 3
    attr(add_rows, "position") <- c(heading_row, heading_row + 16 + seq_len(nrow(add_rows) - 1))

    custom_notes <- paste0(
      "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, ", window$sample, ", with properties and spill sites within ", LATERAL_DIST, "m of a river and within ", RIVER_DIST, "m of each other along the river. ", sample_note, "The dependent variable is the log transaction price for sales (columns 1--", n_columns, ") or log weekly asking rent for rentals (columns ", n_columns + 1, "--", 2 * n_columns, "). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded at each overflow ", window$exposure, ", summed separately for upstream and downstream overflows within each along-river distance bin (0--50m, 50--100m, 100--150m, 150--250m). All eight exposure terms enter the same regression, so each coefficient holds the other seven bins fixed. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", if (layout != "district_year") paste0(spec_trend_note(), " "), spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
    )

    write_regression_table(
      panels,
      coef_map = coef_labels,
      title = paste0("Effect of Sewage Spills (Count) on Property Values by Direction and River Distance Bin", window$title, count_table$title_suffix),
      label = paste0("tbl:ud-full-bins-count-", label_suffix, gsub("_", "-", count_table$file_suffix)),
      notes = custom_notes,
      path = file.path(output_dir, paste0("ud_full_bins_count_", file_suffix, count_table$file_suffix, ".tex")),
      add_rows = add_rows,
      postprocess = make_longtblr
    )
  }


  # ============================================================================
  # Export Tables: t-test, Spill Count Weekly Average
  # ============================================================================
  cat("Exporting spill count t-test table...\n")

  # Null hypotheses: equal upstream and downstream coefficients in each bin
  null_hypotheses <- c(
    "up_count_0_50 - down_count_0_50 = 0",
    "up_count_50_100 - down_count_50_100 = 0",
    "up_count_100_150 - down_count_100_150 = 0",
    "up_count_150_250 - down_count_150_250 = 0"
  )

  # t-test of the upstream-downstream difference in each bin and column
  panels <- purrr::map_depth(
    panels_count$main, 2,
    function(model) marginaleffects::hypotheses(model, hypothesis = null_hypotheses)
  )

  # p-values of the joint F-test that all four differences are zero, with those
  # below 0.001 shown as <0.001
  joint_p_values <- sapply(
    unlist(panels, recursive = FALSE),
    function(test) marginaleffects::hypotheses(test, joint = TRUE)$p.value
  )
  joint_p_cells <- ifelse(
    joint_p_values < 0.001,
    "$<$\\num{0.001}",
    paste0("\\num{", fmt_table(joint_p_values), "}")
  )

  coef_labels <- c(
    "up_count_0_50-down_count_0_50=0" = "\\quad 0--50m",
    "up_count_50_100-down_count_50_100=0" = "\\quad 50--100m",
    "up_count_100_150-down_count_100_150=0" = "\\quad 100--150m",
    "up_count_150_250-down_count_150_250=0" = "\\quad 150--250m"
  )

  add_rows <- footer_rows(list(
    "Upstream $-$ downstream, spills per week (avg.)" = "",
    "Joint test, all four bins ($p$-value)" = joint_p_cells
  ))
  attr(add_rows, "position") <- c(1, 9 + seq_len(nrow(add_rows) - 1))

  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table tests whether spills at upstream and at downstream overflows in the same along-river distance bin have equal effects on property values, for each specification of the corresponding coefficient table (radius ", RAD, "m), with the same sample, controls, and fixed effects. ", sample_note, "Spill exposure is the average number of spill events per week (12/24 count) recorded at each overflow ", window$exposure, ", summed separately for upstream and downstream overflows within each along-river distance bin. Each row is the difference between the upstream and downstream coefficients for one bin, both estimated in the same regression; its standard error uses the full variance matrix, including the covariance between the two coefficients. Stars are from two-sided t-tests that the two coefficients are equal. The joint test is an F-test that all four differences are zero. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  write_regression_table(
    panels,
    coef_map = coef_labels,
    title = paste0("t-test of Equal Upstream and Downstream Effects of Sewage Spills (Count) on Property Values by River Distance Bin", window$title),
    label = paste0("tbl:ud-full-bins-count-", label_suffix, "-ttest"),
    notes = custom_notes,
    path = file.path(output_dir, paste0("ud_full_bins_count_", file_suffix, "_ttest.tex")),
    add_rows = add_rows,
    gof_map = gof_map_ttest
  )


  # ============================================================================
  # Export Tables: Spill Hours Weekly Average
  # ============================================================================
  cat("Exporting spill hours table...\n")

  coef_labels <- c(
    "(Intercept)" = "Constant",
    "up_hrs_0_50" = "\\quad Upstream 0--50m",
    "up_hrs_50_100" = "\\quad Upstream 50--100m",
    "up_hrs_100_150" = "\\quad Upstream 100--150m",
    "up_hrs_150_250" = "\\quad Upstream 150--250m",
    "down_hrs_0_50" = "\\quad Downstream 0--50m",
    "down_hrs_50_100" = "\\quad Downstream 50--100m",
    "down_hrs_100_150" = "\\quad Downstream 100--150m",
    "down_hrs_150_250" = "\\quad Downstream 150--250m"
  )

  panels <- panels_hrs

  # Heading above the exposure terms, footer rows below them
  add_rows <- footer_rows(list("Spill hours per week (avg.)" = ""))
  attr(add_rows, "position") <- c(3, 19 + seq_len(nrow(add_rows) - 1))

  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, ", window$sample, ", with properties and spill sites within ", LATERAL_DIST, "m of a river and within ", RIVER_DIST, "m of each other along the river. ", sample_note, "The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average total number of spill hours per week recorded at each overflow ", window$exposure, ", summed separately for upstream and downstream overflows within each along-river distance bin (0--50m, 50--100m, 100--150m, 150--250m). All eight exposure terms enter the same regression, so each coefficient holds the other seven bins fixed. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  write_regression_table(
    panels,
    coef_map = coef_labels,
    title = paste0("Effect of Sewage Spills (Hours) on Property Values by Direction and River Distance Bin", window$title),
    label = paste0("tbl:ud-full-bins-hrs-", label_suffix),
    notes = custom_notes,
    path = file.path(output_dir, paste0("ud_full_bins_hrs_", file_suffix, ".tex")),
    add_rows = add_rows,
    postprocess = make_longtblr
  )


  # ============================================================================
  # Export Tables: t-test, Spill Hours Weekly Average
  # ============================================================================
  cat("Exporting spill hours t-test table...\n")

  # Null hypotheses: equal upstream and downstream coefficients in each bin
  null_hypotheses <- c(
    "up_hrs_0_50 - down_hrs_0_50 = 0",
    "up_hrs_50_100 - down_hrs_50_100 = 0",
    "up_hrs_100_150 - down_hrs_100_150 = 0",
    "up_hrs_150_250 - down_hrs_150_250 = 0"
  )

  # t-test of the upstream-downstream difference in each bin and column
  panels <- purrr::map_depth(
    panels_hrs, 2,
    function(model) marginaleffects::hypotheses(model, hypothesis = null_hypotheses)
  )

  # p-values of the joint F-test that all four differences are zero, with those
  # below 0.001 shown as <0.001
  joint_p_values <- sapply(
    unlist(panels, recursive = FALSE),
    function(test) marginaleffects::hypotheses(test, joint = TRUE)$p.value
  )
  joint_p_cells <- ifelse(
    joint_p_values < 0.001,
    "$<$\\num{0.001}",
    paste0("\\num{", fmt_table(joint_p_values), "}")
  )

  coef_labels <- c(
    "up_hrs_0_50-down_hrs_0_50=0" = "\\quad 0--50m",
    "up_hrs_50_100-down_hrs_50_100=0" = "\\quad 50--100m",
    "up_hrs_100_150-down_hrs_100_150=0" = "\\quad 100--150m",
    "up_hrs_150_250-down_hrs_150_250=0" = "\\quad 150--250m"
  )

  add_rows <- footer_rows(list(
    "Upstream $-$ downstream, spill hours per week (avg.)" = "",
    "Joint test, all four bins ($p$-value)" = joint_p_cells
  ))
  attr(add_rows, "position") <- c(1, 9 + seq_len(nrow(add_rows) - 1))

  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table tests whether spills at upstream and at downstream overflows in the same along-river distance bin have equal effects on property values, for each specification of the corresponding coefficient table (radius ", RAD, "m), with the same sample, controls, and fixed effects. ", sample_note, "Spill exposure is the average total number of spill hours per week recorded at each overflow ", window$exposure, ", summed separately for upstream and downstream overflows within each along-river distance bin. Each row is the difference between the upstream and downstream coefficients for one bin, both estimated in the same regression; its standard error uses the full variance matrix, including the covariance between the two coefficients. Stars are from two-sided t-tests that the two coefficients are equal. The joint test is an F-test that all four differences are zero. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  write_regression_table(
    panels,
    coef_map = coef_labels,
    title = paste0("t-test of Equal Upstream and Downstream Effects of Sewage Spills (Hours) on Property Values by River Distance Bin", window$title),
    label = paste0("tbl:ud-full-bins-hrs-", label_suffix, "-ttest"),
    notes = custom_notes,
    path = file.path(output_dir, paste0("ud_full_bins_hrs_", file_suffix, "_ttest.tex")),
    add_rows = add_rows,
    gof_map = gof_map_ttest
  )
}


# ==============================================================================
# 5. Run for All Exposure Windows
# ==============================================================================
purrr::walk(WINDOWS, run_for_window)
