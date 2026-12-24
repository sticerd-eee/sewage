# ==============================================================================
# Long Difference Regression Analysis
# ==============================================================================
#
# Purpose: Estimate the relationship between changes in property values and
#          changes in sewage spill exposure across 250m x 250m grid cells.
#
# Author: Jacopo Olivieri
# Date: 2026-01-06
#
# Inputs:
#   - data/processed/long_difference/long_diff_grid_house_sales/
#   - data/processed/long_difference/long_diff_grid_rentals/
#
# Outputs:
#   - output/tables/longdiff_unweighted_all.tex
#   - output/tables/longdiff_unweighted_exposed.tex
#
# ==============================================================================


# ==============================================================================
# 1. Configuration
# ==============================================================================
RAD <- 1000L
YEAR_START <- 2021L
WEEKS_PER_YEAR <- 52

MARKETS <- list(
  sales = list(
    dataset = "long_diff_grid_house_sales",
    year_end = 2024L
  ),
  rentals = list(
    dataset = "long_diff_grid_rentals",
    year_end = 2023L
  )
)

SAMPLES <- list(
  all = list(
    exposed_only = FALSE,
    note = "have at least one property transaction in both endpoint years.",
    title = "Long Difference: Effect of Changes in Sewage Spills on Property Values",
    label = "tbl:longdiff-unweighted-all",
    output_file = "longdiff_unweighted_all.tex"
  ),
  exposed = list(
    exposed_only = TRUE,
    note = "(i) have at least one property transaction in both endpoint years and (ii) have a positive average spill count from storm overflows within 1km in at least one endpoint year.",
    title = "Long Difference: Effect of Changes in Sewage Spills on Property Values (Exposed Cells)",
    label = "tbl:longdiff-unweighted-exposed",
    output_file = "longdiff_unweighted_exposed.tex"
  )
)


# ==============================================================================
# 2. Package Management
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
  "here",
  "modelsummary",
  "purrr",
  "tibble"
)
check_required_packages(REQUIRED_PACKAGES)

# Shared table formatting helpers
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))


# Output Directory Setup -------------------------------------------------------
output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}


# ==============================================================================
# 3. Compute Long Differences
# ==============================================================================
build_long_difference <- function(market, market_name) {
  cat("\nComputing long differences for ", market_name, "...\n", sep = "")

  dat_grid <- arrow::open_dataset(
    here::here("data", "processed", "long_difference", market$dataset)
  ) |>
    dplyr::filter(radius == RAD) |>
    dplyr::collect()
  cat("  Grid-cell-year rows:", nrow(dat_grid), "\n")

  # Filter to start and end years
  dat_start <- dat_grid |>
    dplyr::filter(year == YEAR_START) |>
    dplyr::select(
      grid_cell_id,
      mean_log_price_start = mean_log_price,
      mean_spill_count_start = mean_spill_count,
      mean_spill_hrs_start = mean_spill_hrs,
      latitude,
      longitude
    )

  dat_end <- dat_grid |>
    dplyr::filter(year == market$year_end) |>
    dplyr::select(
      grid_cell_id,
      mean_log_price_end = mean_log_price,
      mean_spill_count_end = mean_spill_count,
      mean_spill_hrs_end = mean_spill_hrs
    )

  # Join and compute differences
  dat_start |>
    dplyr::inner_join(dat_end, by = "grid_cell_id") |>
    dplyr::mutate(
      delta_log_price = mean_log_price_end - mean_log_price_start,
      delta_spill_count = (mean_spill_count_end - mean_spill_count_start) / WEEKS_PER_YEAR,
      delta_spill_hrs = (mean_spill_hrs_end - mean_spill_hrs_start) / WEEKS_PER_YEAR
    ) |>
    # Keep only cells with prices and known spill exposure in both years
    dplyr::filter(
      !is.na(delta_log_price),
      !is.na(delta_spill_count),
      !is.na(delta_spill_hrs)
    )
}

long_differences <- purrr::imap(MARKETS, build_long_difference)


# ==============================================================================
# 4. Estimate Models
# ==============================================================================
estimate_models <- function(dat_diff, exposed_only) {
  if (exposed_only) {
    # Restrict to grid cells with a positive spill count in at least one endpoint year
    dat_diff <- dat_diff |>
      dplyr::filter(mean_spill_count_start > 0 | mean_spill_count_end > 0)
  }

  list(
    count = fixest::feols(
      delta_log_price ~ delta_spill_count,
      data = dat_diff,
      vcov = spatial_vcov()
    ),
    hrs = fixest::feols(
      delta_log_price ~ delta_spill_hrs,
      data = dat_diff,
      vcov = spatial_vcov()
    )
  )
}


# ==============================================================================
# 5. Export LaTeX Tables
# ==============================================================================
# Coefficient labels
coef_labels <- c(
  "(Intercept)" = "Constant",
  "delta_spill_count" = "$\\Delta$ Spills per week (avg.)",
  "delta_spill_hrs" = "$\\Delta$ Spill hours per week (avg.)"
)

# Goodness of fit map
gof_map <- tibble::tribble(
  ~raw           , ~clean          , ~fmt ,
  "nobs"         , "Observations"  ,    0 ,
  "adj.r.squared", "Adj. R-squared",    3
)

for (sample_name in names(SAMPLES)) {
  sample_spec <- SAMPLES[[sample_name]]
  cat("\nEstimating long difference models (", sample_name, " cells)...\n", sep = "")
  models <- lapply(long_differences, estimate_models, exposed_only = sample_spec$exposed_only)

  # Combined models for joint table
  panels <- list(
    "House Sales" = list(
      "(1)" = models$sales$count,
      "(2)" = models$sales$hrs
    ),
    "House Rentals" = list(
      "(3)" = models$rentals$count,
      "(4)" = models$rentals$hrs
    )
  )

  # Notes
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents long-difference estimates of the relationship between changes in sewage spill exposure and changes in property values in England over 2021--2024 (sales) / 2021--2023 (rentals). The sample includes all 250m $\\\\times$ 250m grid cells that ", sample_spec$note, " The dependent variable is the change in mean log transaction price for sales (columns 1--2) or the change in mean log weekly asking rent for rentals (columns 3--4), computed at the grid-cell level. Spill exposure is constructed by summing annual spill counts (12/24 count) or total spill hours across all storm overflows within 1km of each transacted property, averaging these property-level totals within the grid cell, dividing by 52 to express them per week, and then taking the 2024--2021 difference for sales or 2023--2021 difference for rentals. Grid cells are excluded where any storm overflow within 1km of a transacted property has an incomplete spill record in either endpoint year, or stopped reporting and later left the register. No additional covariates are included. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )

  # Export table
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
    notes = " ",
    title = sample_spec$title
  )

  table_latex <- fit_tblr_latex(
    table_latex,
    label = sample_spec$label,
    notes = custom_notes,
    width = "0.9\\linewidth"
  )

  # Write to file
  output_path <- file.path(output_dir, sample_spec$output_file)
  writeLines(table_latex, output_path)
  cat("LaTeX table exported to:", output_path, "\n")
}
