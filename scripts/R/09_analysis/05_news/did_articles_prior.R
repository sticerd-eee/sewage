# ==============================================================================
# News/Information DiD Analysis (Cumulative Article Count) - Prior to Sale/Rental
# ==============================================================================
#
# Purpose: Estimate whether cumulative media coverage amplifies the capitalization
#          of sewage spill exposure into house prices. Uses cumulative LexisNexis
#          article counts (from Jan 2021 to the end of the quarter before the
#          transaction quarter) as a continuous measure of public attention,
#          interacted with spill exposure.
#
#          The analysis is run for every radius in RADII (see Configuration);
#          each radius writes its own radius-suffixed table.
#
# Author: Jacopo Olivieri
# Date: 2026-01-09
#
# Inputs:
#   - data/processed/lexis_nexis/search1_monthly.parquet - Monthly article counts
#   - data/processed/cross_section/sales/prior_to_sale/ - Cross-sectional sales
#   - data/processed/cross_section/rentals/prior_to_rental/ - Cross-sectional rentals
#   - data/processed/house_price.parquet - House sales transactions
#   - data/processed/zoopla/zoopla_rentals.parquet - Rental transactions
#
# Outputs (one per radius in RADII):
#   - output/tables/did_articles_prior_<RAD>m.tex - LaTeX regression table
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
source(here::here("scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"))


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

# 4.1 Load LexisNexis article counts and compute cumulative -----------------------
cat("Loading LexisNexis article counts...\n")

articles <- load_quarterly_articles_data(
  here::here("data", "processed", "lexis_nexis", "search1_monthly.parquet")
)

cat(sprintf("  Article counts: %d quarters\n", nrow(articles)))
cat(sprintf("  Cumulative range: %d to %d articles\n",
            min(articles$cumulative_articles),
            max(articles$cumulative_articles)))
cat(sprintf("  Log cumulative range: %.2f to %.2f\n",
            min(articles$log_cumulative_articles),
            max(articles$log_cumulative_articles)))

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
    inner_join(
      articles |> select(qtr_id, cumulative_articles, log_cumulative_articles),
      by = "qtr_id"
    ) |>
    mutate(log_price = log(price.y)) |>
    filter(
      month_id >= 1L,
      month_id <= 48L,
      !is.na(spill_count_weekly_avg),
      is.finite(log_cumulative_articles),
      !is.na(lsoa),
      !is.na(month_id),
      !is.na(latitude),
      !is.na(longitude),
      !is.na(property_type),
      !is.na(old_new),
      !is.na(duration),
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
  cat(sprintf("  Spill count weekly avg: mean=%.4f, sd=%.4f, min=%.4f, max=%.4f\n",
              mean(dat$spill_count_weekly_avg, na.rm = TRUE),
              sd(dat$spill_count_weekly_avg, na.rm = TRUE),
              min(dat$spill_count_weekly_avg, na.rm = TRUE),
              max(dat$spill_count_weekly_avg, na.rm = TRUE)))
  cat(sprintf("  Cumulative articles: mean=%.1f, sd=%.1f, min=%d, max=%d\n",
              mean(dat$cumulative_articles, na.rm = TRUE),
              sd(dat$cumulative_articles, na.rm = TRUE),
              min(dat$cumulative_articles, na.rm = TRUE),
              max(dat$cumulative_articles, na.rm = TRUE)))
  cat(sprintf("  Log cumulative articles: mean=%.2f, sd=%.2f, min=%.2f, max=%.2f\n",
              mean(dat$log_cumulative_articles, na.rm = TRUE),
              sd(dat$log_cumulative_articles, na.rm = TRUE),
              min(dat$log_cumulative_articles, na.rm = TRUE),
              max(dat$log_cumulative_articles, na.rm = TRUE)))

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
    inner_join(
      articles |> select(qtr_id, cumulative_articles, log_cumulative_articles),
      by = "qtr_id"
    ) |>
    mutate(log_price = log(listing_price.y)) |>
    filter(
      month_id >= 1L,
      month_id <= 36L,
      !is.na(spill_count_weekly_avg),
      is.finite(log_cumulative_articles),
      !is.na(lsoa),
      !is.na(month_id),
      !is.na(latitude),
      !is.na(longitude),
      !is.na(property_type),
      !is.na(bedrooms),
      !is.na(bathrooms),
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
  cat(sprintf("  Spill count weekly avg: mean=%.4f, sd=%.4f, min=%.4f, max=%.4f\n",
              mean(dat_rental$spill_count_weekly_avg, na.rm = TRUE),
              sd(dat_rental$spill_count_weekly_avg, na.rm = TRUE),
              min(dat_rental$spill_count_weekly_avg, na.rm = TRUE),
              max(dat_rental$spill_count_weekly_avg, na.rm = TRUE)))
  cat(sprintf("  Cumulative articles: mean=%.1f, sd=%.1f, min=%d, max=%d\n",
              mean(dat_rental$cumulative_articles, na.rm = TRUE),
              sd(dat_rental$cumulative_articles, na.rm = TRUE),
              min(dat_rental$cumulative_articles, na.rm = TRUE),
              max(dat_rental$cumulative_articles, na.rm = TRUE)))
  cat(sprintf("  Log cumulative articles: mean=%.2f, sd=%.2f, min=%.2f, max=%.2f\n",
              mean(dat_rental$log_cumulative_articles, na.rm = TRUE),
              sd(dat_rental$log_cumulative_articles, na.rm = TRUE),
              min(dat_rental$log_cumulative_articles, na.rm = TRUE),
              max(dat_rental$log_cumulative_articles, na.rm = TRUE)))

  # ==========================================================================
  # Estimation
  # ==========================================================================
  cat("\nEstimating regression models...\n")

  # Sales models --------------------------------------------------------------

  # Model 1: No controls, no FE
  model_sale_1 <- fixest::feols(
    log_price ~ spill_count_weekly_avg + log_cumulative_articles +
                spill_count_weekly_avg:log_cumulative_articles,
    data = dat,
    vcov = spatial_vcov()
  )
  cat("  Sales Model 1 (no controls, no FE) estimated\n")

  # Model 1b: Property controls, no FE
  model_sale_1b <- fixest::feols(
    log_price ~ spill_count_weekly_avg + log_cumulative_articles +
                spill_count_weekly_avg:log_cumulative_articles +
                property_type + old_new + duration,
    data = dat,
    vcov = spatial_vcov()
  )
  cat("  Sales Model 1b (controls, no FE) estimated\n")

  # Model 3: MSOA + Year-quarter FE + property controls
  model_sale_3 <- fixest::feols(
    log_price ~ spill_count_weekly_avg +
                spill_count_weekly_avg:log_cumulative_articles +
                property_type + old_new + duration | msoa + qtr_id,
    data = dat,
    vcov = spatial_vcov()
  )
  cat("  Sales Model 3 (MSOA FE + year-quarter FE + controls) estimated\n")

  # Model 5: LSOA + Year-quarter FE + property controls
  model_sale_5 <- fixest::feols(
    log_price ~ spill_count_weekly_avg +
                spill_count_weekly_avg:log_cumulative_articles +
                property_type + old_new + duration | lsoa + qtr_id,
    data = dat,
    vcov = spatial_vcov()
  )
  cat("  Sales Model 5 (LSOA FE + year-quarter FE + controls) estimated\n")

  # Model 6: LSOA + Year-quarter FE + district x year FE + property controls
  model_sale_6 <- fixest::feols(
    log_price ~ spill_count_weekly_avg +
                spill_count_weekly_avg:log_cumulative_articles +
                property_type + old_new + duration | lsoa + qtr_id + lad^year,
    data = dat,
    vcov = spatial_vcov()
  )
  cat("  Sales Model 6 (LSOA FE + year-quarter FE + district x year FE + controls) estimated\n")

  # Rental models -------------------------------------------------------------

  # Model 4: No controls, no FE
  model_rent_1 <- fixest::feols(
    log_price ~ spill_count_weekly_avg + log_cumulative_articles +
                spill_count_weekly_avg:log_cumulative_articles,
    data = dat_rental,
    vcov = spatial_vcov()
  )
  cat("  Rental Model 1 (no controls, no FE) estimated\n")

  # Model 4b: Property controls, no FE
  model_rent_1b <- fixest::feols(
    log_price ~ spill_count_weekly_avg + log_cumulative_articles +
                spill_count_weekly_avg:log_cumulative_articles +
                property_type + bedrooms + bathrooms,
    data = dat_rental,
    vcov = spatial_vcov()
  )
  cat("  Rental Model 1b (controls, no FE) estimated\n")

  # Model 3: MSOA + Year-quarter FE + property controls
  model_rent_3 <- fixest::feols(
    log_price ~ spill_count_weekly_avg +
                spill_count_weekly_avg:log_cumulative_articles +
                property_type + bedrooms + bathrooms | msoa + qtr_id,
    data = dat_rental,
    vcov = spatial_vcov()
  )
  cat("  Rental Model 3 (MSOA FE + year-quarter FE + controls) estimated\n")

  # Model 5: LSOA + Year-quarter FE + property controls
  model_rent_5 <- fixest::feols(
    log_price ~ spill_count_weekly_avg +
                spill_count_weekly_avg:log_cumulative_articles +
                property_type + bedrooms + bathrooms | lsoa + qtr_id,
    data = dat_rental,
    vcov = spatial_vcov()
  )
  cat("  Rental Model 5 (LSOA FE + year-quarter FE + controls) estimated\n")

  # Model 6: LSOA + Year-quarter FE + district x year FE + property controls
  model_rent_6 <- fixest::feols(
    log_price ~ spill_count_weekly_avg +
                spill_count_weekly_avg:log_cumulative_articles +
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
    "log_cumulative_articles" = "$\\log (\\text{Articles})$",
    "spill_count_weekly_avg:log_cumulative_articles" = "{Spills per week (avg.) \\\\ $\\times$ $\\log (\\text{Articles})$}"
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
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure, public attention, and property values. The sample includes all properties within ", RAD, "m of a storm overflow in England, 2021 Q2--2024 Q4 for sales and 2021 Q2--2023 Q4 for rentals (no 2024 rental data are available). The dependent variable is the log transaction price for sales (columns 1--5) or the log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded across all overflows within ", RAD, "m from January 2021 to the transaction date. Observations with incomplete annual reporting within ", RAD, "m (including overflows that stopped reporting and left the register) are excluded. $\\\\log (\\\\text{Articles})$ is the natural logarithm of cumulative UK news coverage of sewage spills from LexisNexis from January 2021 to the end of the quarter before the transaction quarter. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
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
    title = "Effect of Sewage Spills on Property Values: Log Cumulative Media Coverage (Prior to Transaction)"
  )

  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0("tbl:did-articles-prior-", RAD, "m"),
    notes = custom_notes
  )

  # Write to file
  output_path <- file.path(output_dir, paste0("did_articles_prior_", RAD, "m.tex"))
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
  "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table summarises the robustness of the cumulative media coverage estimates to the house-to-site radius. Each column reports estimates for the sample of properties within the stated radius (250m, 500m, or 1000m) of a storm overflow in England, 2021 Q2--2024 Q4 for sales and 2021 Q2--2023 Q4 for rentals (no 2024 rental data are available). Each cell is the coefficient on the interaction between the weekly spill count and $\\\\log (\\\\text{Articles})$, the natural logarithm of cumulative UK news coverage of sewage spills from January 2021 to the end of the quarter before the transaction quarter, from the fully-saturated specification including property controls, the stated location fixed effects, and year-quarter fixed effects, estimated separately for house sale prices (log transaction price) and house rentals (log weekly asking rent). Observations with incomplete annual reporting within the stated radius (including overflows that stopped reporting and left the register) are excluded. Property controls include type, new build status, and tenure for sales; and type, bedrooms, and bathrooms for rentals. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
)

write_radius_robustness_table(
  models_by_radius = models_by_radius,
  radii            = RADII,
  coef_map         = c(
    "spill_count_weekly_avg:log_cumulative_articles" =
      "{Spills per week (avg.) \\\\ $\\times$ $\\log (\\text{Articles})$}"
  ),
  custom_notes     = custom_notes_summary,
  label            = "tbl:did-articles-prior-radius-robustness",
  title            = "Media Coverage and Property Values: Robustness to House-to-Site Radius (Log Cumulative Coverage)",
  output_path      = file.path(output_dir, "did_articles_prior_radius_robustness.tex"),
  fmt              = fmt_table,
  escape           = FALSE
)
cat("  Wrote: did_articles_prior_radius_robustness.tex\n")
