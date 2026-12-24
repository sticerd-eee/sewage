# ==============================================================================
# Hedonic Robustness: Twelve-Month Exposure Window
# ==============================================================================
#
# Purpose: Check whether the main hedonic count estimates hold when spill
#          exposure is measured over the twelve months before the transaction.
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
#   - output/tables/hedonic_count_continuous_prior_12m_<RAD>m.tex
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
source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  radii = c(250L, 500L, 1000L),
  file_stem = "hedonic_count_continuous_prior_12m",
  output_dir = here::here("output", "tables")
)

MARKETS <- list(
  sale = list(
    id = "house_id",
    price = "price",
    properties = here::here("data", "processed", "house_price.parquet"),
    exposure = here::here(
      "data", "processed", "cross_section", "sales", "prior_12m_to_sale"
    ),
    required = c("property_type", "old_new", "duration"),
    factors = c("property_type", "old_new", "duration"),
    columns = c(
      "house_id", "price", "property_type", "old_new", "duration", "month_id",
      "longitude", "latitude", "lsoa", "msoa"
    )
  ),
  rental = list(
    id = "rental_id",
    price = "listing_price",
    properties = here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
    exposure = here::here(
      "data", "processed", "cross_section", "rentals", "prior_12m_to_rental"
    ),
    required = c("property_type", "bedrooms", "bathrooms"),
    factors = "property_type",
    columns = c(
      "rental_id", "property_type", "bedrooms", "bathrooms", "listing_price",
      "month_id", "longitude", "latitude", "lsoa", "msoa"
    )
  )
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

load_properties <- function(market) {
  rio::import(market$properties, trust = TRUE, col_select = market$columns) |>
    mutate(across(all_of(market$factors), forcats::as_factor))
}

load_market_sample <- function(market, radius_m, properties) {
  # Spill hours must be observed too, as in hedonic_continuous_prior.R.
  observed <- c(
    "spill_count_weekly_avg", "spill_hrs_weekly_avg", "lsoa", market$required
  )

  arrow::open_dataset(market$exposure) |>
    filter(radius == radius_m) |>
    filter(n_spill_sites > 0) |>
    select(
      all_of(market$id), spill_count_weekly_avg, spill_hrs_weekly_avg
    ) |>
    collect() |>
    inner_join(properties, by = market$id) |>
    mutate(log_price = log(.data[[market$price]])) |>
    filter(if_all(all_of(observed), ~ !is.na(.x))) |>
    add_district_year() |>
    # Spill records start in January 2021, so only transactions from 2022 have a
    # full twelve-month window.
    filter(year >= 2022L) |>
    mutate(
      trend = year + (quarter - 1) / 4,
      across(all_of(market$factors), forcats::fct_drop)
    )
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

estimate_table <- function(radius, properties) {
  samples <- purrr::imap(MARKETS, function(market, name) {
    data <- load_market_sample(market, radius, properties[[name]])
    cat(sprintf("  %s: %s observations\n", name, format(nrow(data), big.mark = ",")))
    data
  })
  estimate_panels(
    "spill_count_weekly_avg", samples$sale, samples$rental, lean = TRUE
  )
}


# ==============================================================================
# 4. Table Export
# ==============================================================================

table_note <- function(radius) {
  paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents hedonic estimates of the relationship between sewage spill exposure and property values. The sample includes all properties within ", radius, "m of a storm overflow in England, 2022--2024 for sales and 2022--2023 for rentals (no 2024 rental data are available), so that every transaction has a full twelve-month window. Properties are excluded where any overflow within the radius has an incomplete spill record over the exposure window, since measured spill exposure would otherwise be understated. The dependent variable is the log transaction price for sales (columns 1--5) or log weekly asking rent for rentals (columns 6--10). Spill exposure is measured as the average number of spill events per week (12/24 count) recorded across all overflows within ", radius, "m over the twelve months before the transaction date. Property controls include type (flat, semi-detached, terraced, other), new build status, and tenure for sales; and type (bungalow, detached, semi-detached, terraced), bedrooms, and bathrooms for rentals. ", spec_trend_note(), " ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )
}

write_hedonic_table <- function(radius, panels) {
  file <- paste0(CONFIG$file_stem, "_", radius, "m")
  path <- file.path(CONFIG$output_dir, paste0(file, ".tex"))
  dir.create(CONFIG$output_dir, recursive = TRUE, showWarnings = FALSE)
  write_regression_table(
    panels,
    coef_map = c(
      "(Intercept)" = "Constant",
      "spill_count_weekly_avg" = "Spills per week (avg.)"
    ),
    title = "Effect of Sewage Spills (Count) on Property Values: Twelve-Month Exposure Window",
    label = paste0("tbl:", gsub("_", "-", file)),
    notes = table_note(radius),
    path = path
  )
  cat(sprintf("LaTeX table exported to: %s\n", path))
}


# ==============================================================================
# 5. Execution
# ==============================================================================

main <- function() {
  properties <- purrr::map(MARKETS, load_properties)

  for (radius in CONFIG$radii) {
    cat("\nRadius: ", radius, "m\n", sep = "")
    panels <- estimate_table(radius, properties)
    write_hedonic_table(radius, panels)
  }

  cat("\nScript completed successfully.\n")

  invisible(NULL)
}

if (sys.nframe() == 0) {
  main()
}
