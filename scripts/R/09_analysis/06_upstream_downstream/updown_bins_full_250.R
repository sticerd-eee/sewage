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
#   - data/processed/cross_section/sales/prior_to_sale_house_site/ - House-site pairs
#   - data/processed/cross_section/rentals/prior_to_rental_rental_site/ - Rental-site pairs
#   - data/processed/cross_section/sales/prior_12m_to_sale_house_site/ - House-site pairs, twelve-month window
#   - data/processed/cross_section/rentals/prior_12m_to_rental_rental_site/ - Rental-site pairs, twelve-month window
#   - data/processed/house_price.parquet - House sales transactions
#   - data/processed/zoopla/zoopla_rentals.parquet - Rental transactions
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
RAD          <- 250L
LATERAL_DIST <- 250L
RIVER_DIST   <- 250L
BIN_BREAKS   <- c(0, 50, 100, 150, RIVER_DIST)
BIN_LABELS   <- c("b0_50", "b50_100", "b100_150", "b150_250")

# Layouts of the spill-count tables, with the file-name and title suffix of each
COUNT_TABLES <- tibble::tribble(
  ~layout        , ~file_suffix    , ~title_suffix                      ,
  "main"         , ""              , ""                                 ,
  "lsoa"         , "_lsoa"         , ": LSOA Fixed Effects"             ,
  "district_year", "_district_year", ": District-by-Year Fixed Effects"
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

# Output Directory Setup -------------------------------------------------------
output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}

# Model and Table Helpers ------------------------------------------------------
# Switch a table to longtblr so it can break across pages
make_longtblr <- function(latex_str) {
  latex_str <- sub("\\\\begin\\{table\\}(\\[H\\])?\\n\\\\centering\\n", "", latex_str)
  latex_str <- sub("\\n\\\\end\\{table\\}", "", latex_str)
  gsub("talltblr", "longtblr", latex_str)
}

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

# Rows added to a table: those in `rows`, each with one value per column or a
# single repeated value, then the rows naming each column's specification
footer_rows <- function(rows, layout = "main") {
  spec_rows <- spec_add_rows(layout)
  cells <- do.call(rbind, lapply(rows, rep_len, length.out = ncol(spec_rows) - 1L))
  colnames(cells) <- names(spec_rows)[-1]
  tibble::as_tibble(cells) |>
    tibble::add_column(term = names(rows), .before = 1L) |>
    dplyr::bind_rows(spec_rows)
}


# ==============================================================================
# 3. Property and River Data
# ==============================================================================

# Sale prices, dates, property characteristics, and locations
sales <- rio::import(
  here::here("data", "processed", "house_price.parquet"),
  trust = TRUE
) |>
  select(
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

# Asking rents, dates, property characteristics, and locations
rentals <- rio::import(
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

# Property-overflow pairs, with direction 1 for an upstream overflow, 0 for a
# downstream one, and missing at 0m or where there is no river distance
ud_sales <- rio::import(
  here::here("data", "processed", "upstream_downstream", "spill_house_signed.csv")
) |>
  mutate(
    direction = ifelse(direction == 1, 1, 0),
    dist_river_m = abs(signed_dist_m)
  )
ud_rentals <- rio::import(
  here::here("data", "processed", "upstream_downstream", "spill_rental_signed.csv")
) |>
  mutate(
    direction = ifelse(direction == 1, 1, 0),
    dist_river_m = abs(signed_dist_m)
  )

# Goodness of fit map
gof_map <- tibble::tribble(
  ~raw           , ~clean          , ~fmt ,
  "nobs"         , "Observations"  ,    0 ,
  "adj.r.squared", "Adj. R-squared",    3
)

# Goodness of fit map for t-test tables
gof_map_ttest <- tibble::tribble(
  ~raw   , ~clean         , ~fmt ,
  "nobs" , "Observations" ,    0
)


# ==============================================================================
# 4. Per-Window Analysis
# ==============================================================================
run_for_window <- function(window) {

  cat("\n========== Exposure", window$exposure, "==========\n")

  file_suffix <- paste0(RAD, "m", window$suffix)
  label_suffix <- gsub("_", "-", file_suffix)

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

  # Coefficient labels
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

    # Notes
    custom_notes <- paste0(
      "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, ", window$sample, ", with properties and spill sites within ", LATERAL_DIST, "m of a river and within ", RIVER_DIST, "m of each other along the river. ", sample_note, "The dependent variable is the log transaction price for sales (columns 1--", n_columns, ") or log weekly asking rent for rentals (columns ", n_columns + 1, "--", 2 * n_columns, "). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded at each overflow ", window$exposure, ", summed separately for upstream and downstream overflows within each along-river distance bin (0--50m, 50--100m, 100--150m, 150--250m). All eight exposure terms enter the same regression, so each coefficient holds the other seven bins fixed. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", if (layout != "district_year") paste0(spec_trend_note(), " "), spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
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
      title = paste0("Effect of Sewage Spills (Count) on Property Values by Direction and River Distance Bin", window$title, count_table$title_suffix)
    )

    table_latex <- fit_tblr_latex(
      table_latex,
      label = paste0("tbl:ud-full-bins-count-", label_suffix, gsub("_", "-", count_table$file_suffix)),
      notes = custom_notes
    )
    table_latex <- make_longtblr(table_latex)

    output_path <- file.path(output_dir, paste0("ud_full_bins_count_", file_suffix, count_table$file_suffix, ".tex"))
    writeLines(table_latex, output_path)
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

  # Coefficient labels
  coef_labels <- c(
    "up_count_0_50-down_count_0_50=0" = "\\quad 0--50m",
    "up_count_50_100-down_count_50_100=0" = "\\quad 50--100m",
    "up_count_100_150-down_count_100_150=0" = "\\quad 100--150m",
    "up_count_150_250-down_count_150_250=0" = "\\quad 150--250m"
  )

  # Add rows for the joint test, fixed effects, and controls
  add_rows <- footer_rows(list(
    "Upstream $-$ downstream, spills per week (avg.)" = "",
    "Joint test, all four bins ($p$-value)" = joint_p_cells
  ))
  attr(add_rows, "position") <- c(1, 9 + seq_len(nrow(add_rows) - 1))

  # Notes
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table tests whether spills at upstream and at downstream overflows in the same along-river distance bin have equal effects on property values, for each specification of the corresponding coefficient table (radius ", RAD, "m), with the same sample, controls, and fixed effects. ", sample_note, "Spill exposure is the average number of spill events per week (12/24 count) recorded at each overflow ", window$exposure, ", summed separately for upstream and downstream overflows within each along-river distance bin. Each row is the difference between the upstream and downstream coefficients for one bin, both estimated in the same regression; its standard error uses the full variance matrix, including the covariance between the two coefficients. Stars are from two-sided t-tests that the two coefficients are equal. The joint test is an F-test that all four differences are zero. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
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
    title = paste0("t-test of Equal Upstream and Downstream Effects of Sewage Spills (Count) on Property Values by River Distance Bin", window$title)
  )

  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0("tbl:ud-full-bins-count-", label_suffix, "-ttest"),
    notes = custom_notes
  )

  output_path <- file.path(output_dir, paste0("ud_full_bins_count_", file_suffix, "_ttest.tex"))
  writeLines(table_latex, output_path)


  # ============================================================================
  # Export Tables: Spill Hours Weekly Average
  # ============================================================================
  cat("Exporting spill hours table...\n")

  # Coefficient labels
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

  # Add rows for fixed effects and controls
  add_rows <- footer_rows(list("Spill hours per week (avg.)" = ""))
  attr(add_rows, "position") <- c(3, 19 + seq_len(nrow(add_rows) - 1))

  # Notes
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, ", window$sample, ", with properties and spill sites within ", LATERAL_DIST, "m of a river and within ", RIVER_DIST, "m of each other along the river. ", sample_note, "The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average total number of spill hours per week recorded at each overflow ", window$exposure, ", summed separately for upstream and downstream overflows within each along-river distance bin (0--50m, 50--100m, 100--150m, 150--250m). All eight exposure terms enter the same regression, so each coefficient holds the other seven bins fixed. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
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
    title = paste0("Effect of Sewage Spills (Hours) on Property Values by Direction and River Distance Bin", window$title)
  )

  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0("tbl:ud-full-bins-hrs-", label_suffix),
    notes = custom_notes
  )
  table_latex <- make_longtblr(table_latex)

  output_path <- file.path(output_dir, paste0("ud_full_bins_hrs_", file_suffix, ".tex"))
  writeLines(table_latex, output_path)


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

  # Coefficient labels
  coef_labels <- c(
    "up_hrs_0_50-down_hrs_0_50=0" = "\\quad 0--50m",
    "up_hrs_50_100-down_hrs_50_100=0" = "\\quad 50--100m",
    "up_hrs_100_150-down_hrs_100_150=0" = "\\quad 100--150m",
    "up_hrs_150_250-down_hrs_150_250=0" = "\\quad 150--250m"
  )

  # Add rows for the joint test, fixed effects, and controls
  add_rows <- footer_rows(list(
    "Upstream $-$ downstream, spill hours per week (avg.)" = "",
    "Joint test, all four bins ($p$-value)" = joint_p_cells
  ))
  attr(add_rows, "position") <- c(1, 9 + seq_len(nrow(add_rows) - 1))

  # Notes
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table tests whether spills at upstream and at downstream overflows in the same along-river distance bin have equal effects on property values, for each specification of the corresponding coefficient table (radius ", RAD, "m), with the same sample, controls, and fixed effects. ", sample_note, "Spill exposure is the average total number of spill hours per week recorded at each overflow ", window$exposure, ", summed separately for upstream and downstream overflows within each along-river distance bin. Each row is the difference between the upstream and downstream coefficients for one bin, both estimated in the same regression; its standard error uses the full variance matrix, including the covariance between the two coefficients. Stars are from two-sided t-tests that the two coefficients are equal. The joint test is an F-test that all four differences are zero. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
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
    title = paste0("t-test of Equal Upstream and Downstream Effects of Sewage Spills (Hours) on Property Values by River Distance Bin", window$title)
  )

  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0("tbl:ud-full-bins-hrs-", label_suffix, "-ttest"),
    notes = custom_notes
  )

  output_path <- file.path(output_dir, paste0("ud_full_bins_hrs_", file_suffix, "_ttest.tex"))
  writeLines(table_latex, output_path)
}


# ==============================================================================
# 5. Run for All Exposure Windows
# ==============================================================================
purrr::walk(WINDOWS, run_for_window)
