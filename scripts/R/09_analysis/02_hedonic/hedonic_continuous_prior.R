# ==============================================================================
# Cross-Sectional Regression Analysis: Weekly Average Spill Measures
# ==============================================================================
#
# Purpose: Estimate the effect of average weekly sewage spills before the
#          transaction on property values.
#
# Author: Jacopo Olivieri
# Date: 2024-12-24
#
# Inputs:
#   - data/processed/house_price.parquet - House sales transactions
#   - data/processed/zoopla/zoopla_rentals.parquet - Rental transactions
#   - data/processed/cross_section/sales/prior_to_sale/ - Cross-sectional sales
#   - data/processed/cross_section/rentals/prior_to_rental/ - Cross-sectional rentals
#
# Outputs (one per radius in RADII):
#   - output/tables/hedonic_count_continuous_prior_<RAD>m.tex
#   - output/tables/hedonic_count_continuous_prior_<RAD>m_lsoa.tex
#   - output/tables/hedonic_count_continuous_prior_<RAD>m_district_year.tex
#   - output/tables/hedonic_hrs_continuous_prior_<RAD>m.tex
#
# Output (across radii):
#   - output/tables/hedonic_count_continuous_prior_radius_robustness.tex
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
  "tibble"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages(library(dplyr))

source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(
  here::here("scripts", "R", "09_analysis", "utils_radius_robustness_table.R"),
  local = TRUE
)
source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================
# Radii (m) to run. Each radius writes its own suffixed tables; edit to restrict.
RADII <- c(250L, 500L, 1000L)

# Goodness of fit map
gof_map <- tibble::tribble(
  ~raw           , ~clean          , ~fmt ,
  "nobs"         , "Observations"  ,    0 ,
  "adj.r.squared", "Adj. R-squared",    3
)

# Count tables: the main table and its two companions.
COUNT_TABLES <- tibble::tribble(
  ~layout        , ~file_suffix    , ~title_suffix                      ,
  "main"         , ""              , ""                                 ,
  "lsoa"         , "_lsoa"         , ": LSOA Fixed Effects"             ,
  "district_year", "_district_year", ": District-by-Year Fixed Effects"
)

CONTROLS <- list(
  sales = "property_type + old_new + duration",
  rentals = "property_type + bedrooms + bathrooms"
)

output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}


# ==============================================================================
# 2. Property characteristics (radius-independent; loaded once)
# ==============================================================================

# House price data for property characteristics and LSOA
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

# Rental price data for property characteristics and LSOA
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


# ==============================================================================
# 3. Table export
# ==============================================================================
hedonic_notes <- function(RAD, exposure, layout = "main") {
  n_columns <- nrow(spec_columns(layout))
  paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). Properties are excluded where any overflow within the radius has an incomplete spill record over the exposure window, since measured spill exposure would otherwise be understated. The dependent variable is the log transaction price for sales (columns 1--", n_columns, ") or log weekly asking rent for rentals (columns ", n_columns + 1L, "--", 2L * n_columns, "). Spill exposure is measured as ", exposure, " recorded across all overflows within ", RAD, "m from January 2021 to the transaction date. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ",
    if (layout != "district_year") paste0(spec_trend_note(), " "),
    spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )
}

write_hedonic_table <- function(panels, layout, coef_labels, title, notes, file) {
  table_latex <- modelsummary::modelsummary(
    panels,
    shape = "cbind",
    output = "latex",
    escape = FALSE,
    estimate = "{estimate}{stars}",
    statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table,
    coef_map = coef_labels,
    gof_map = gof_map,
    add_rows = spec_add_rows(layout),
    notes = " ",
    title = title
  )

  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0("tbl:", gsub("_", "-", file)),
    notes = notes
  )

  writeLines(table_latex, file.path(output_dir, paste0(file, ".tex")))
}


# ==============================================================================
# 4. Per-radius analysis
# ==============================================================================
run_for_radius <- function(RAD) {

  cat("\n========================== Radius:", RAD, "m ==========================\n")

  # ============================================================================
  # Panel A: Sales
  # ============================================================================

  # Load Sales Data ------------------------------------------------------------
  cat("Loading sales data...\n")

  # Cross-section data with spill metrics (prior to sale)
  ## Filter for houses with at least one spill site within radius
  dat_cs_sales <- arrow::open_dataset(
    here::here("data", "processed", "cross_section", "sales", "prior_to_sale")
  ) |>
    filter(radius == RAD) |>
    filter(n_spill_sites > 0) |>
    collect()

  # Prepare Sales Data ---------------------------------------------------------
  cat("Preparing sales data...\n")

  dat_sales_clean <- dat_cs_sales |>
    select(-any_of("price")) |>
    inner_join(sales, by = "house_id") |>
    mutate(log_price = log(price)) |>
    filter(
      !is.na(spill_count_weekly_avg),
      !is.na(spill_hrs_weekly_avg),
      !is.na(lsoa),
      !is.na(property_type),
      !is.na(old_new),
      !is.na(duration)
    ) |>
    add_district_year() |>
    mutate(
      trend = year + (quarter - 1) / 4,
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
    here::here("data", "processed", "cross_section", "rentals", "prior_to_rental")
  ) |>
    filter(radius == RAD) |>
    filter(n_spill_sites > 0) |>
    collect()

  # Prepare Rental Data --------------------------------------------------------
  cat("Preparing rental data...\n")

  dat_rental_clean <- dat_cs_rentals |>
    select(-any_of("listing_price")) |>
    inner_join(rentals, by = "rental_id") |>
    mutate(log_price = log(listing_price)) |>
    filter(
      !is.na(spill_count_weekly_avg),
      !is.na(spill_hrs_weekly_avg),
      !is.na(lsoa),
      !is.na(property_type),
      !is.na(bedrooms),
      !is.na(bathrooms)
    ) |>
    add_district_year() |>
    mutate(
      trend = year + (quarter - 1) / 4,
      property_type = forcats::fct_drop(property_type)
    )

  cat("  Rental observations:", nrow(dat_rental_clean), "\n")

  # ============================================================================
  # Estimate Models
  # ============================================================================

  # One model per column of `layout`, numbered across the two panels
  estimate_panels <- function(exposure, layout = "main") {
    estimate <- function(data, controls) {
      purrr::map(
        spec_formulas("log_price", exposure, controls, layout),
        \(formula) fixest::feols(formula, data = data, vcov = spatial_vcov(), lean = TRUE)
      )
    }
    sales <- estimate(dat_sales_clean, CONTROLS$sales)
    rentals <- estimate(dat_rental_clean, CONTROLS$rentals)
    columns <- paste0("(", seq_len(2L * length(sales)), ")")
    list(
      "House Sales" = purrr::set_names(sales, head(columns, length(sales))),
      "House Rentals" = purrr::set_names(rentals, tail(columns, length(rentals)))
    )
  }

  cat("Estimating spill count models...\n")
  panels_count <- purrr::map(
    purrr::set_names(COUNT_TABLES$layout),
    \(layout) estimate_panels("spill_count_weekly_avg", layout)
  )

  cat("Estimating spill hours models...\n")
  panels_hrs <- estimate_panels("spill_hrs_weekly_avg")

  # ============================================================================
  # Export Tables: Spill Count Weekly Average
  # ============================================================================
  cat("Exporting spill count tables...\n")

  files_count <- paste0(
    "hedonic_count_continuous_prior_", RAD, "m", COUNT_TABLES$file_suffix
  )

  purrr::pwalk(
    list(COUNT_TABLES$layout, COUNT_TABLES$title_suffix, files_count),
    \(layout, title_suffix, file) write_hedonic_table(
      panels_count[[layout]],
      layout,
      coef_labels = c(
        "(Intercept)" = "Constant",
        "spill_count_weekly_avg" = "Spills per week (avg.)"
      ),
      title = paste0("Effect of Sewage Spills (Count) on Property Values", title_suffix),
      notes = hedonic_notes(
        RAD, "the average number of spill events per week (12/24 count)", layout
      ),
      file = file
    )
  )

  # ============================================================================
  # Export Tables: Spill Hours Weekly Average
  # ============================================================================
  cat("Exporting spill hours table...\n")

  file_hrs <- paste0("hedonic_hrs_continuous_prior_", RAD, "m")

  write_hedonic_table(
    panels_hrs,
    "main",
    coef_labels = c(
      "(Intercept)" = "Constant",
      "spill_hrs_weekly_avg" = "Spill hours per week (avg.)"
    ),
    title = "Effect of Sewage Spills (Hours) on Property Values",
    notes = hedonic_notes(RAD, "the average total number of spill hours per week"),
    file = file_hrs
  )

  cat("  Wrote:", paste0(c(files_count, file_hrs), ".tex", collapse = ", "), "\n")

  # Headline column of the main and LSOA count tables, for the cross-radius robustness
  # summary.
  list(
    sale_msoa = panels_count$main[["House Sales"]][[HEADLINE_COLUMN]],
    sale_lsoa = panels_count$lsoa[["House Sales"]][[HEADLINE_COLUMN]],
    rent_msoa = panels_count$main[["House Rentals"]][[HEADLINE_COLUMN]],
    rent_lsoa = panels_count$lsoa[["House Rentals"]][[HEADLINE_COLUMN]]
  )
}


# ==============================================================================
# 5. Run for all radii
# ==============================================================================
models_by_radius <- purrr::map(RADII, run_for_radius)
names(models_by_radius) <- paste0(RADII, "m")

cat("\nLaTeX tables exported to:", output_dir, "\n")
cat("  Radii:", paste(RADII, collapse = ", "), "m\n")


# ==============================================================================
# 6. Cross-radius robustness summary (headline column of the main and LSOA tables)
# ==============================================================================
cat("\nBuilding cross-radius robustness summary...\n")

custom_notes_summary <- paste0(
  "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table summarises the robustness of the hedonic spill-count estimates to the house-to-site radius. Each column reports estimates for the sample of properties within the stated radius (250m, 500m, or 1000m) of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). Properties are excluded where any overflow within the radius has an incomplete spill record over the exposure window, since measured spill exposure would otherwise be understated. Each cell is the coefficient on the weekly spill count from the specification with property controls, the stated location fixed effects, and year fixed effects, estimated separately for house sale prices (log transaction price) and house rentals (log weekly asking rent). Property controls include type, new build status, and tenure for sales; and type, bedrooms, and bathrooms for rentals. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
)

write_radius_robustness_table(
  models_by_radius = models_by_radius,
  radii            = RADII,
  coef_map         = c("spill_count_weekly_avg" = "Spills per week (avg.)"),
  custom_notes     = custom_notes_summary,
  label            = "tbl:hedonic-count-continuous-prior-radius-robustness",
  title            = "Sewage Spills and Property Values: Robustness to House-to-Site Radius",
  output_path      = file.path(output_dir, "hedonic_count_continuous_prior_radius_robustness.tex"),
  escape           = TRUE
)
cat("  Wrote: hedonic_count_continuous_prior_radius_robustness.tex\n")
