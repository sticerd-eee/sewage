# ==============================================================================
# Hedonic Robustness: Twelve-Month Exposure Window
# ==============================================================================
#
# Purpose: Check whether the main hedonic count estimates hold when spill
#          exposure is measured over the twelve months before the transaction,
#          for transactions from 2022 onward.
#
# Author: Jacopo Olivieri
# Date: 2026-11-19
#
# Inputs:
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/cross_section/sales/prior_12m_to_sale/
#   - data/processed/cross_section/rentals/prior_12m_to_rental/
#
# Outputs (one per radius in CONFIG$radii):
#   - output/tables/hedonic_count_continuous_prior_12m_capped_<RAD>m.tex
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

source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  radii = c(250L, 500L, 1000L),
  sales_path = here::here("data", "processed", "house_price.parquet"),
  rentals_path = here::here(
    "data", "processed", "zoopla", "zoopla_rentals.parquet"
  ),
  exposure_paths = c(
    sale = here::here(
      "data", "processed", "cross_section", "sales", "prior_12m_to_sale"
    ),
    rental = here::here(
      "data", "processed", "cross_section", "rentals", "prior_12m_to_rental"
    )
  ),
  controls = c(
    sale = "property_type + old_new + duration",
    rental = "property_type + bedrooms + bathrooms"
  ),
  file_stem = "hedonic_count_continuous_prior_12m_capped",
  output_dir = here::here("output", "tables")
)


# ==============================================================================
# 2. Setup
# ==============================================================================

initialise_environment <- function() {
  invisible(lapply("dplyr", function(pkg) {
    suppressPackageStartupMessages(library(pkg, character.only = TRUE))
  }))
}


# ==============================================================================
# 3. Data Preparation
# ==============================================================================

load_sales <- function() {
  rio::import(CONFIG$sales_path, trust = TRUE) |>
    select(
      -date_of_transfer, -quality, -paon, -saon, -street, -locality,
      -town_city, -district, -county, -ppd_category, -record_status
    ) |>
    mutate(
      property_type = forcats::as_factor(property_type),
      old_new = forcats::as_factor(old_new),
      duration = forcats::as_factor(duration)
    )
}

load_rentals <- function() {
  rio::import(CONFIG$rentals_path, trust = TRUE) |>
    select(
      -postcode, -listing_created, -latest_to_rent, -rented, -rented_est,
      -address_line_01, -address_line_02, -address_line_03
    ) |>
    mutate(property_type = forcats::as_factor(property_type))
}

# Same estimation sample as hedonic_continuous_prior.R.
load_market_sample <- function(market, radius_m, properties) {
  exposure <- arrow::open_dataset(CONFIG$exposure_paths[[market]]) |>
    filter(radius == radius_m) |>
    filter(n_spill_sites > 0) |>
    collect()

  if (market == "sale") {
    exposure |>
      select(-any_of("price")) |>
      inner_join(properties, by = "house_id") |>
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
      filter(year >= 2022L) |>
      mutate(
        trend = year + (quarter - 1) / 4,
        lsoa = forcats::fct_drop(forcats::as_factor(lsoa)),
        msoa = forcats::fct_drop(forcats::as_factor(msoa)),
        property_type = forcats::fct_drop(property_type),
        old_new = forcats::fct_drop(old_new),
        duration = forcats::fct_drop(duration)
      )
  } else {
    exposure |>
      select(-any_of("listing_price")) |>
      inner_join(properties, by = "rental_id") |>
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
      filter(year >= 2022L) |>
      mutate(
        trend = year + (quarter - 1) / 4,
        lsoa = forcats::fct_drop(forcats::as_factor(lsoa)),
        msoa = forcats::fct_drop(forcats::as_factor(msoa)),
        property_type = forcats::fct_drop(property_type)
      )
  }
}


# ==============================================================================
# 4. Estimation
# ==============================================================================

estimate_columns <- function(data, market) {
  formulas <- spec_formulas(
    "log_price", "spill_count_weekly_avg", CONFIG$controls[[market]]
  )
  purrr::imap(formulas, function(formula, column) {
    model <- fixest::feols(formula, data = data, vcov = spatial_vcov())
    if ("spill_count_weekly_avg" %in% model$collin.var) {
      stop("Column ", column, " (", market,
           ") lost the spill coefficient to collinearity.", call. = FALSE)
    }
    model
  })
}

estimate_table <- function(radius, properties) {
  purrr::imap(properties, function(market_properties, market) {
    data <- load_market_sample(market, radius, market_properties)
    cat(sprintf("  %s: %s observations\n", market, format(nrow(data), big.mark = ",")))
    models <- estimate_columns(data, market)
    rm(data)
    gc(verbose = FALSE)
    models
  })
}


# ==============================================================================
# 5. Table Export
# ==============================================================================

table_note <- function(radius) {
  paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", radius, "m of a storm overflow in England, 2022--2024 for sales and 2022--2023 for rentals (no 2024 rental data are available), so that every transaction has a full twelve-month window. Properties are excluded where any overflow within the radius has an incomplete spill record over the exposure window, since measured spill exposure would otherwise be understated. The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded across all overflows within ", radius, "m over the twelve months before the transaction date. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )
}

write_hedonic_table <- function(radius, models) {
  n <- length(models$sale)
  sales_models <- stats::setNames(models$sale, sprintf("(%d)", seq_len(n)))
  rental_models <- stats::setNames(models$rental, sprintf("(%d)", n + seq_len(n)))
  file <- paste0(CONFIG$file_stem, "_", radius, "m")

  latex <- modelsummary::modelsummary(
    list("House Sales" = sales_models, "House Rentals" = rental_models),
    shape = "cbind",
    output = "latex",
    escape = FALSE,
    estimate = "{estimate}{stars}",
    statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table,
    coef_map = c(
      "(Intercept)" = "Constant",
      "spill_count_weekly_avg" = "Spills per week (avg.)"
    ),
    gof_map = tibble::tribble(
      ~raw           , ~clean          , ~fmt ,
      "nobs"         , "Observations"  ,    0 ,
      "adj.r.squared", "Adj. R-squared",    3
    ),
    add_rows = spec_add_rows(),
    notes = " ",
    title = "Effect of Sewage Spills (Count) on Property Values"
  )
  latex <- fit_tblr_latex(
    latex,
    label = paste0("tbl:", gsub("_", "-", file)),
    notes = table_note(radius)
  )
  path <- file.path(CONFIG$output_dir, paste0(file, ".tex"))
  dir.create(CONFIG$output_dir, recursive = TRUE, showWarnings = FALSE)
  writeLines(latex, path)
  cat(sprintf("LaTeX table exported to: %s\n", path))
}


# ==============================================================================
# 6. Execution
# ==============================================================================

main <- function() {
  initialise_environment()

  properties <- list(sale = load_sales(), rental = load_rentals())

  for (radius in CONFIG$radii) {
    cat("\nRadius: ", radius, "m\n", sep = "")
    models <- estimate_table(radius, properties)
    write_hedonic_table(radius, models)
    rm(models)
    gc(verbose = FALSE)
  }

  cat("\nScript completed successfully.\n")

  invisible(NULL)
}

if (sys.nframe() == 0) {
  main()
}
