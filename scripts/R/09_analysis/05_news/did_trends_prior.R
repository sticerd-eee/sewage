# ==============================================================================
# News/Information DiD Analysis (Google Trends Peak) - Prior to Sale/Rental
# ==============================================================================
#
# Purpose: Estimate whether the capitalization of sewage spill exposure into
#          house prices changes after public attention peaks, using a pre/post
#          DiD where treatment is daily average spill count (aggregated from
#          Jan 2021 to transaction date) within RAD and post starts at the
#          quarter of the Google Trends peak month (inclusive).
#
#          The analysis is run for every radius in RADII (see Configuration);
#          each radius writes its own radius-suffixed table.
#
# Author: Jacopo Olivieri
# Date: 2025-01-08
#
# Inputs:
#   - data/raw/google_trends/google_trends_uk.xlsx - Google Trends search data
#   - data/processed/cross_section/sales/prior_to_sale/ - Cross-sectional sales
#   - data/processed/cross_section/rentals/prior_to_rental/ - Cross-sectional rentals
#   - data/processed/house_price.parquet - House sales transactions
#   - data/processed/zoopla/zoopla_rentals.parquet - Rental transactions
#
# Outputs (one per radius in RADII):
#   - output/tables/did_trends_prior_<RAD>m.tex - LaTeX regression table
#
# ==============================================================================


# ==============================================================================
# 1. Configuration
# ==============================================================================
# Radii (m) to run. Each radius writes its own suffixed table; edit to restrict.
RADII <- c(250L, 500L, 1000L)


# ==============================================================================
# 2. Package Management
# ==============================================================================

required_packages <- c(
  "arrow",
  "rio",
  "tidyverse",
  "here",
  "readxl",
  "modelsummary",
  "fixest"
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


# ==============================================================================
# 3. Setup
# ==============================================================================
output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}

# Shared cross-radius robustness-table builder
source(here::here("scripts", "R", "09_analysis", "utils_radius_robustness_table.R"))


# ==============================================================================
# 4. Radius-independent data preparation (loaded once)
# ==============================================================================

# 4.1 Load Google Trends and find peak month ----------------------------------
cat("Loading Google Trends data...\n")

google_trends <- readxl::read_excel(
  here::here("data", "raw", "google_trends", "google_trends_uk.xlsx"),
  sheet = "united_kingdom"
) |>
  filter(Year >= 2021, Year <= 2024)

# Find peak month (earliest if ties)
peak_row <- google_trends |>
  slice_max(`'Sewage Spill' Google Searches`, n = 1, with_ties = FALSE)

# Convert YYYY-MM to month_id (Jan 2021 = 1)
peak_year <- peak_row$Year
peak_month <- as.integer(substr(peak_row$Date, 6, 7))
PEAK_MONTH_ID <- (peak_year - 2021) * 12 + peak_month
PEAK_QTR_ID <- (PEAK_MONTH_ID - 1) %/% 3 + 1

cat(sprintf("  Google Trends peak: %s (month_id = %d)\n", peak_row$Date, PEAK_MONTH_ID))

# 4.2 Load house price data for property characteristics ----------------------
cat("Loading house price data...\n")

sales <- import(
  here::here("data", "processed", "house_price.parquet"),
  trust = TRUE
) |>
  mutate(
    property_type = forcats::as_factor(property_type),
    old_new = forcats::as_factor(old_new),
    duration = forcats::as_factor(duration)
  )

cat(sprintf("  Loaded %d transactions\n", nrow(sales)))

# 4.3 Load rental data for property characteristics ---------------------------
cat("Loading rental transactions...\n")

rentals <- import(
  here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
  trust = TRUE
) |>
  mutate(
    property_type = forcats::as_factor(property_type)
  )

cat(sprintf("  Loaded %d rental transactions\n", nrow(rentals)))

# Goodness of fit map (radius-independent)
gof_map <- tibble::tribble(
  ~raw, ~clean, ~fmt,
  "nobs", "Observations", 0,
  "adj.r.squared", "Adj. R-squared", 3
)


# ==============================================================================
# 5. Per-radius analysis
# ==============================================================================
run_for_radius <- function(RAD) {

  cat("\n========================== Radius:", RAD, "m ==========================\n")

  # 5.1 Load cross-section sales data (prior to sale) -------------------------
  cat("Loading cross-section sales data...\n")

  dat_cs_sales <- arrow::open_dataset(
    here::here("data", "processed", "cross_section", "sales", "prior_to_sale")
  ) |>
    filter(radius == RAD) |>
    select(
      house_id, price, spill_count_weekly_avg, n_spill_sites,
      has_missing_site, annual_returns_na_then_absent
    ) |>
    collect() |>
    filter(n_spill_sites > 0L)

  cat(sprintf("  Found %d sales records within %dm\n", nrow(dat_cs_sales), RAD))

  # 5.2 Merge and create sales analysis variables -----------------------------
  cat("Creating sales analysis dataset...\n")

  dat <- dat_cs_sales |>
    inner_join(sales, by = "house_id") |>
    mutate(
      log_price = log(price.y),
      post = as.integer(qtr_id >= PEAK_QTR_ID)
    ) |>
    filter(
      month_id >= 1L,
      month_id <= 48L,
      !is.na(spill_count_weekly_avg),
      !is.na(lsoa),
      !is.na(month_id),
      !is.na(latitude),
      !is.na(longitude),
      !is.na(property_type),
      !is.na(old_new),
      !is.na(duration),
      !is.na(post),
      is.finite(log_price)
    ) |>
    mutate(
      lad = sub(" [0-9]{3}[A-Z]$", "", lsoa),
      year = 2021L + (month_id - 1L) %/% 12L,
      lsoa = forcats::fct_drop(forcats::as_factor(lsoa)),
      msoa = forcats::fct_drop(forcats::as_factor(msoa)),
      property_type = forcats::fct_drop(property_type),
      old_new = forcats::fct_drop(old_new),
      duration = forcats::fct_drop(duration)
    )

  stopifnot(all(grepl(" [0-9]{3}[A-Z]$", dat$lsoa)))
  cat(sprintf("  Final sales dataset: %d transactions\n", nrow(dat)))
  cat(sprintf("  Pre-period (qtr_id < %d): %d transactions\n",
              PEAK_QTR_ID, sum(dat$post == 0)))
  cat(sprintf("  Post-period (qtr_id >= %d): %d transactions\n",
              PEAK_QTR_ID, sum(dat$post == 1)))
  cat(sprintf("  Spill count weekly avg: mean=%.4f, sd=%.4f, min=%.4f, max=%.4f\n",
              mean(dat$spill_count_weekly_avg, na.rm = TRUE),
              sd(dat$spill_count_weekly_avg, na.rm = TRUE),
              min(dat$spill_count_weekly_avg, na.rm = TRUE),
              max(dat$spill_count_weekly_avg, na.rm = TRUE)))

  # 5.3 Load cross-section rental data (prior to rental) ----------------------
  cat("Loading cross-section rental data...\n")

  dat_cs_rentals <- arrow::open_dataset(
    here::here("data", "processed", "cross_section", "rentals", "prior_to_rental")
  ) |>
    filter(radius == RAD) |>
    select(
      rental_id, listing_price, spill_count_weekly_avg, n_spill_sites,
      has_missing_site, annual_returns_na_then_absent
    ) |>
    collect() |>
    filter(n_spill_sites > 0L)

  cat(sprintf("  Found %d rental records within %dm\n", nrow(dat_cs_rentals), RAD))

  # 5.4 Merge and create rental analysis variables ----------------------------
  cat("Creating rental analysis dataset...\n")

  dat_rental <- dat_cs_rentals |>
    inner_join(rentals, by = "rental_id") |>
    mutate(
      log_price = log(listing_price.y),
      post = as.integer(qtr_id >= PEAK_QTR_ID)
    ) |>
    filter(
      month_id >= 1L,
      month_id <= 36L,
      !is.na(spill_count_weekly_avg),
      !is.na(lsoa),
      !is.na(month_id),
      !is.na(latitude),
      !is.na(longitude),
      !is.na(property_type),
      !is.na(bedrooms),
      !is.na(bathrooms),
      !is.na(post),
      is.finite(log_price)
    ) |>
    mutate(
      lad = sub(" [0-9]{3}[A-Z]$", "", lsoa),
      year = 2021L + (month_id - 1L) %/% 12L,
      lsoa = forcats::fct_drop(forcats::as_factor(lsoa)),
      msoa = forcats::fct_drop(forcats::as_factor(msoa)),
      property_type = forcats::fct_drop(property_type)
    )

  stopifnot(all(grepl(" [0-9]{3}[A-Z]$", dat_rental$lsoa)))
  cat(sprintf("  Final rental dataset: %d transactions\n", nrow(dat_rental)))
  cat(sprintf("  Pre-period (qtr_id < %d): %d transactions\n",
              PEAK_QTR_ID, sum(dat_rental$post == 0)))
  cat(sprintf("  Post-period (qtr_id >= %d): %d transactions\n",
              PEAK_QTR_ID, sum(dat_rental$post == 1)))
  cat(sprintf("  Spill count weekly avg: mean=%.4f, sd=%.4f, min=%.4f, max=%.4f\n",
              mean(dat_rental$spill_count_weekly_avg, na.rm = TRUE),
              sd(dat_rental$spill_count_weekly_avg, na.rm = TRUE),
              min(dat_rental$spill_count_weekly_avg, na.rm = TRUE),
              max(dat_rental$spill_count_weekly_avg, na.rm = TRUE)))

  # ==========================================================================
  # Estimation
  # ==========================================================================
  cat("\nEstimating regression models...\n")

  # Sales models --------------------------------------------------------------

  # Model 1: No controls, no FE
  model_sale_1 <- fixest::feols(
    log_price ~ spill_count_weekly_avg + post + spill_count_weekly_avg:post,
    data = dat,
    vcov = spatial_vcov()
  )
  cat("  Sales Model 1 (no controls, no FE) estimated\n")

  # Model 1b: Property controls, no FE
  model_sale_1b <- fixest::feols(
    log_price ~ spill_count_weekly_avg + post + spill_count_weekly_avg:post +
      property_type + old_new + duration,
    data = dat,
    vcov = spatial_vcov()
  )
  cat("  Sales Model 1b (controls, no FE) estimated\n")

  # Model 3: MSOA + Year-quarter FE + property controls
  model_sale_3 <- fixest::feols(
    log_price ~ spill_count_weekly_avg + spill_count_weekly_avg:post +
      property_type + old_new + duration | msoa + qtr_id,
    data = dat,
    vcov = spatial_vcov()
  )
  cat("  Sales Model 3 (MSOA FE + year-quarter FE + controls) estimated\n")

  # Model 5: LSOA + Year-quarter FE + property controls
  model_sale_5 <- fixest::feols(
    log_price ~ spill_count_weekly_avg + spill_count_weekly_avg:post +
      property_type + old_new + duration | lsoa + qtr_id,
    data = dat,
    vcov = spatial_vcov()
  )
  cat("  Sales Model 5 (LSOA FE + year-quarter FE + controls) estimated\n")

  # Model 6: LSOA + Year-quarter FE + district x year FE + property controls
  model_sale_6 <- fixest::feols(
    log_price ~ spill_count_weekly_avg + spill_count_weekly_avg:post +
      property_type + old_new + duration | lsoa + qtr_id + lad^year,
    data = dat,
    vcov = spatial_vcov()
  )
  cat("  Sales Model 6 (LSOA FE + year-quarter FE + district x year FE + controls) estimated\n")

  # Rental models -------------------------------------------------------------

  # Model 4: No controls, no FE
  model_rent_1 <- fixest::feols(
    log_price ~ spill_count_weekly_avg + post + spill_count_weekly_avg:post,
    data = dat_rental,
    vcov = spatial_vcov()
  )
  cat("  Rental Model 1 (no controls, no FE) estimated\n")

  # Model 4b: Property controls, no FE
  model_rent_1b <- fixest::feols(
    log_price ~ spill_count_weekly_avg + post + spill_count_weekly_avg:post +
      property_type + bedrooms + bathrooms,
    data = dat_rental,
    vcov = spatial_vcov()
  )
  cat("  Rental Model 1b (controls, no FE) estimated\n")

  # Model 3: MSOA + Year-quarter FE + property controls
  model_rent_3 <- fixest::feols(
    log_price ~ spill_count_weekly_avg + spill_count_weekly_avg:post +
      property_type + bedrooms + bathrooms | msoa + qtr_id,
    data = dat_rental,
    vcov = spatial_vcov()
  )
  cat("  Rental Model 3 (MSOA FE + year-quarter FE + controls) estimated\n")

  # Model 5: LSOA + Year-quarter FE + property controls
  model_rent_5 <- fixest::feols(
    log_price ~ spill_count_weekly_avg + spill_count_weekly_avg:post +
      property_type + bedrooms + bathrooms | lsoa + qtr_id,
    data = dat_rental,
    vcov = spatial_vcov()
  )
  cat("  Rental Model 5 (LSOA FE + year-quarter FE + controls) estimated\n")

  # Model 6: LSOA + Year-quarter FE + district x year FE + property controls
  model_rent_6 <- fixest::feols(
    log_price ~ spill_count_weekly_avg + spill_count_weekly_avg:post +
      property_type + bedrooms + bathrooms | lsoa + qtr_id + lad^year,
    data = dat_rental,
    vcov = spatial_vcov()
  )
  cat("  Rental Model 6 (LSOA FE + year-quarter FE + district x year FE + controls) estimated\n")

  cat("  Using Conley 1 km SEs\n")

  # ==========================================================================
  # Export Table
  # ==========================================================================
  cat("\nExporting regression table...\n")

  # Coefficient labels
  coef_labels <- c(
    "spill_count_weekly_avg" = "Spills per week (avg.)",
    "post" = "Post",
    "spill_count_weekly_avg:post" = "{Spills per week (avg.) \\\\ $\\times$ Post}"
  )

  # Add rows for fixed effects
  add_rows <- tibble::tribble(
    ~term, ~`(1)`, ~`(2)`, ~`(3)`, ~`(4)`, ~`(5)`,
    ~`(6)`, ~`(7)`, ~`(8)`, ~`(9)`, ~`(10)`,
    "Property controls", "No", "Yes", "Yes", "Yes", "Yes",
    "No", "Yes", "Yes", "Yes", "Yes",
    "Location FE", "No", "No", "MSOA", "LSOA", "LSOA",
    "No", "No", "MSOA", "LSOA", "LSOA",
    "Time FE", "No", "No", "Year-quarter", "Year-quarter", "Year-quarter",
    "No", "No", "Year-quarter", "Year-quarter", "Year-quarter",
    "District $\\times$ year FE", "No", "No", "No", "No", "Yes",
    "No", "No", "No", "No", "Yes"
  )
  attr(add_rows, "position") <- "coef_end"

  # Notes
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure, public attention, and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). The dependent variable is the log transaction price for sales (columns 1--5) or the log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded across all overflows within ", RAD, "m from January 2021 to the transaction date. Observations with incomplete annual reporting within ", RAD, "m (including overflows that stopped reporting and left the register) are excluded. Post is an indicator equal to one for transactions occurring in or after 2022 Q3, the quarter containing August 2022 (the peak month for Google Trends searches and news coverage of sewage spills). Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  # Set option to avoid siunitx wrapping
  # options("modelsummary_format_numeric_latex" = "plain")

  # Structure models into panels
  panels <- list(
    "House Sales" = list(
      "(1)" = model_sale_1,
      "(2)" = model_sale_1b,
      "(3)" = model_sale_3,
      "(4)" = model_sale_5,
      "(5)" = model_sale_6
    ),
    "House Rentals" = list(
      "(6)" = model_rent_1,
      "(7)" = model_rent_1b,
      "(8)" = model_rent_3,
      "(9)" = model_rent_5,
      "(10)" = model_rent_6
    )
  )

  # Generate table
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
    add_rows = add_rows,
    notes = " ",
    title = "Effect of Sewage Spills on Property Values: Pre/Post Google Trends Peak (Prior to Transaction)"
  )

  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0("tbl:did-trends-prior-", RAD, "m"),
    notes = custom_notes
  )

  # Write to file
  output_path <- file.path(output_dir, paste0("did_trends_prior_", RAD, "m.tex"))
  writeLines(table_latex, output_path)

  cat(sprintf("LaTeX table exported to: %s\n", output_path))

  # Return the four preferred models (property controls + MSOA/LSOA FE, year-quarter FE)
  # so the post-loop step can build a cross-radius robustness summary.
  list(
    sale_msoa = model_sale_3, sale_lsoa = model_sale_5,
    rent_msoa = model_rent_3, rent_lsoa = model_rent_5
  )
}


# ==============================================================================
# 6. Run for all radii
# ==============================================================================
models_by_radius <- purrr::map(RADII, run_for_radius)
names(models_by_radius) <- paste0(RADII, "m")

cat("\nScript completed successfully.\n")
cat("  Radii:", paste(RADII, collapse = ", "), "m\n")


# ==============================================================================
# 7. Cross-radius robustness summary (preferred specifications only)
# ==============================================================================
cat("\nBuilding cross-radius robustness summary...\n")

custom_notes_summary <- paste0(
  "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table summarises the robustness of the pre/post Google Trends peak estimates to the house-to-site radius. Each column reports estimates for the sample of properties within the stated radius (250m, 500m, or 1000m) of a storm overflow in England, 2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available). Each cell is the coefficient on the interaction between the weekly spill count and the post-peak indicator (equal to one for transactions in or after 2022 Q3, the quarter containing August 2022, the peak month for Google Trends searches) from the fully-saturated specification including property controls, the stated location fixed effects, and year-quarter fixed effects, estimated separately for house sale prices (log transaction price) and house rentals (log weekly asking rent). Observations with incomplete annual reporting within the stated radius (including overflows that stopped reporting and left the register) are excluded. Property controls include type, new build status, and tenure for sales; and type, bedrooms, and bathrooms for rentals. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
)

write_radius_robustness_table(
  models_by_radius = models_by_radius,
  radii            = RADII,
  coef_map         = c("spill_count_weekly_avg:post" = "{Spills per week (avg.) \\\\ $\\times$ Post}"),
  custom_notes     = custom_notes_summary,
  label            = "tbl:did-trends-prior-radius-robustness",
  title            = "Public Attention and Property Values: Robustness to House-to-Site Radius (Pre/Post Google Trends Peak)",
  output_path      = file.path(output_dir, "did_trends_prior_radius_robustness.tex"),
  fmt              = fmt_table,
  escape           = FALSE
)
cat("  Wrote: did_trends_prior_radius_robustness.tex\n")
