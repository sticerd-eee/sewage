# ==============================================================================
# Repeat Sales & Rentals Regression Analysis (Palmquist 1982 Specification)
# ==============================================================================
#
# Purpose: Estimate how a change in sewage spills near a property affects its
#          price or rent between consecutive transactions.
#
# Reference: Palmquist, R.B. (1982). "Measuring Environmental Effects on
#            Property Values without Hedonic Regressions." Journal of Urban
#            Economics, 11(3), 333-347.
#
# Author: Jacopo Olivieri
# Date: 2025-12-26
#
# Inputs:
#   - data/processed/analysis_datasets/repeat_transactions/sales_repeat_mapping.parquet
#   - data/processed/analysis_datasets/repeat_transactions/rentals_repeat_mapping.parquet
#   - data/processed/transactions/sales.parquet
#   - data/processed/transactions/rentals.parquet
#   - data/processed/proximity/sales_site_group_pairs_within_10km.parquet
#   - data/processed/proximity/rentals_site_group_pairs_within_10km.parquet
#   - data/processed/spills/site_group_spills_quarterly.parquet
#   - data/processed/spills/matched_events/site_group_crosswalk.parquet
#
# Outputs:
#   - output/tables/repeat_sales.tex
#
# ==============================================================================


# ==============================================================================
# 1. Configuration
# ==============================================================================
RAD <- 1000L
SPILL_WINDOW <- 4L  # Number of quarters in the rolling spill window
WARMUP_QUARTERS <- SPILL_WINDOW  # Quarters to drop due to rolling window
WINDOW_WEEKS <- 13 * SPILL_WINDOW
DEPRECIATION_RATE <- 0.01  # 1% annual depreciation rate (UK literature)

MARKETS <- list(
  sales = list(
    name = "sale",
    repeat_file = "sales_repeat_mapping.parquet",
    transactions_path = "transactions/sales.parquet",
    lookup_path = "proximity/sales_site_group_pairs_within_10km.parquet",
    id_col = "house_id",
    price_col = "price",
    date_col = "date_of_transfer"
  ),
  rentals = list(
    name = "rental",
    repeat_file = "rentals_repeat_mapping.parquet",
    transactions_path = "transactions/rentals.parquet",
    lookup_path = "proximity/rentals_site_group_pairs_within_10km.parquet",
    id_col = "rental_id",
    price_col = "listing_price",
    date_col = "rented_est"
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
  "data.table",
  "dplyr",
  "fixest",
  "here",
  "modelsummary",
  "rio",
  "tibble"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(data.table)
  library(dplyr)
})

source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
source(here::here("scripts", "R", "utils", "site_group_utils.R"))


# ==============================================================================
# 3. Setup
# ==============================================================================
output_dir <- here::here("output", "tables")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}


# ==============================================================================
# 4. Data Preparation
# ==============================================================================

# 4.1 Load repeat transactions -------------------------------------------------
load_repeat_transactions <- function(market) {
  cat(sprintf("\nLoading repeat %s data...\n", market$name))

  repeat_ids <- rio::import(
    here::here("data", "processed", "analysis_datasets", "repeat_transactions", market$repeat_file),
    trust = TRUE,
    col_select = c(market$id_col, "repeat_id")
  ) |>
    select(record_id = all_of(market$id_col), repeat_id)

  transactions <- rio::import(
    here::here("data", "processed", market$transactions_path),
    trust = TRUE,
    col_select = c(
      market$id_col, market$price_col, market$date_col,
      "qtr_id", "latitude", "longitude"
    )
  ) |>
    select(
      record_id = all_of(market$id_col),
      price = all_of(market$price_col),
      transaction_date = all_of(market$date_col),
      qtr_id, latitude, longitude
    )

  # The mapping covers the long-run history, so keep properties with at least
  # two transactions in the study window.
  repeat_transactions <- repeat_ids |>
    inner_join(transactions, by = "record_id") |>
    group_by(repeat_id) |>
    filter(n() > 1) |>
    ungroup()

  cat(sprintf("  Found %d transactions from %d repeat-%s properties\n",
              nrow(repeat_transactions), n_distinct(repeat_transactions$repeat_id), market$name))

  repeat_transactions
}

# 4.2 Link to nearby Site Groups -----------------------------------------------
load_spill_lookup <- function(market) {
  cat(sprintf("Loading spill-%s lookup...\n", market$name))

  spill_lookup <- rio::import(
    here::here("data", "processed", market$lookup_path),
    trust = TRUE,
    col_select = c(market$id_col, "site_id", "distance_m")
  ) |>
    filter(distance_m <= RAD) |>
    select(record_id = all_of(market$id_col), site_group_id = site_id, distance_m) |>
    distinct()

  cat(sprintf("  Found %d %s-Site Group pairs within %dm\n",
              nrow(spill_lookup), market$name, RAD))

  spill_lookup
}

# 4.3 Compute rolling spill exposure -------------------------------------------
cat("Computing 4-quarter rolling spill exposure...\n")

gap_site_ids <- load_reporting_gap_site_groups(
  here::here(
    "data", "processed", "spills",
    "matched_events", "site_group_crosswalk.parquet"
  )
)

cat(sprintf(
  "  Excluding %d Site Groups with an annual_returns_na_then_absent reporting gap\n",
  length(gap_site_ids)
))

agg_spill <- rio::import(
  here::here("data", "processed", "spills", "site_group_spills_quarterly.parquet"),
  trust = TRUE,
  col_select = c(
    "site_id", "qtr_id", "annual_status", "spill_count_qt", "spill_hrs_qt"
  )
) |>
  transmute(
    site_group_id = site_id,
    qtr_id,
    annual_status,
    spill_count_qt,
    spill_hrs_qt
  ) |>
  # Exposure is unknown, not zero, in quarters without complete evidence and in
  # every quarter of a Site Group with a reporting gap (see "NA-Propagation
  # Convention" in CONCEPTS.md).
  mutate(
    evidence_complete = !is.na(annual_status) &
      annual_status %in% c("reported_zero", "reported_positive") &
      is.finite(spill_count_qt) & is.finite(spill_hrs_qt),
    spill_count_qt = if_else(evidence_complete, spill_count_qt, NA_real_),
    spill_hrs_qt = if_else(evidence_complete, spill_hrs_qt, NA_real_),
    reporting_gap = site_group_id %in% gap_site_ids,
    spill_count_qt = if_else(reporting_gap, NA_real_, spill_count_qt),
    spill_hrs_qt = if_else(reporting_gap, NA_real_, spill_hrs_qt)
  )

agg_spill_dt <- as.data.table(agg_spill)
setorder(agg_spill_dt, site_group_id, qtr_id)

# Spills over the SPILL_WINDOW quarters before the transaction quarter
agg_spill_dt[, `:=`(
  spill_count_roll_raw = frollsum(spill_count_qt, n = SPILL_WINDOW, align = "right"),
  spill_hrs_roll_raw = frollsum(spill_hrs_qt, n = SPILL_WINDOW, align = "right")
), by = site_group_id]

agg_spill_dt[, `:=`(
  spill_count_roll = shift(spill_count_roll_raw, n = 1, type = "lag"),
  spill_hrs_roll = shift(spill_hrs_roll_raw, n = 1, type = "lag")
), by = site_group_id]

agg_spill_clean <- agg_spill_dt[, .(
  site_group_id, qtr_id, spill_count_roll, spill_hrs_roll
)]

cat(sprintf("  Computed rolling exposure for %d Site Group-quarter observations\n",
            nrow(agg_spill_clean)))

# 4.4 Build panel --------------------------------------------------------------
build_panel <- function(market) {
  repeat_transactions <- load_repeat_transactions(market)
  spill_lookup <- load_spill_lookup(market)

  cat(sprintf("Building %s panel dataset...\n", market$name))

  dat_panel <- repeat_transactions |>
    inner_join(spill_lookup, by = "record_id", relationship = "many-to-many") |>
    inner_join(agg_spill_clean, by = c("site_group_id", "qtr_id")) |>
    group_by(record_id, repeat_id, transaction_date, qtr_id, price, latitude, longitude) |>
    summarise(
      # One Site Group with unknown exposure makes the property's total unknown.
      spill_count_roll = sum(spill_count_roll),
      spill_hrs_roll = sum(spill_hrs_roll),
      .groups = "drop"
    ) |>
    # Spill records start in 2021 Q1, so the first quarters lack a full prior
    # window.
    filter(qtr_id > WARMUP_QUARTERS)

  cat(sprintf("  Final %s panel: %d transactions from %d properties\n",
              market$name, nrow(dat_panel), n_distinct(dat_panel$repeat_id)))

  dat_panel
}

# 4.5 Build consecutive transaction pairs (Palmquist 1982) ---------------------
build_repeat_pairs <- function(dat_panel, market) {
  cat(sprintf("Building consecutive %s pairs...\n", market$name))

  repeat_pairs <- dat_panel |>
    arrange(repeat_id, transaction_date, record_id) |>
    group_by(repeat_id) |>
    mutate(
      # Lagged values from previous transaction
      lag_price = lag(price),
      lag_qtr_id = lag(qtr_id),
      lag_spill_count_roll = lag(spill_count_roll),
      lag_spill_hrs_roll = lag(spill_hrs_roll)
    ) |>
    # First transactions have no earlier price, and exposure cannot change
    # within a quarter.
    filter(!is.na(lag_price), qtr_id != lag_qtr_id) |>
    ungroup()

  cat(sprintf("  Created %d consecutive %s pairs from %d properties\n",
              nrow(repeat_pairs), market$name, n_distinct(repeat_pairs$repeat_id)))

  repeat_pairs |>
    # Depreciation-adjusted log price ratio, from Palmquist Eq. (4):
    # r = ln(P_t'/P_t) + δ(A_t' - A_t)
    # where δ is the depreciation rate and A is age
    mutate(
      years_between = (qtr_id - lag_qtr_id) / 4,

      log_price_ratio = log(price) - log(lag_price),

      # Depreciation-adjusted ratio (Palmquist's r)
      r = log_price_ratio + DEPRECIATION_RATE * years_between
    ) |>
    # Change in average weekly spill exposure, N_t' - N_t in Palmquist Eq. (5)
    mutate(
      delta_spill_count = (spill_count_roll - lag_spill_count_roll) / WINDOW_WEEKS,
      delta_spill_hrs = (spill_hrs_roll - lag_spill_hrs_roll) / WINDOW_WEEKS
    ) |>
    # Unknown exposure is dropped after pairing, so that no pair skips over a
    # transaction with unknown exposure.
    filter(
      !is.na(r),
      !is.na(delta_spill_count),
      !is.na(delta_spill_hrs),
      !is.na(latitude),
      !is.na(longitude)
    )
}


# ==============================================================================
# 5. Regressions (Palmquist 1982 Specification)
# ==============================================================================

# 5.1 Estimate models with time dummies ----------------------------------------
# Bailey-Muth-Nourse (BMN) time dummies (Palmquist 1982, Eq. 5-6): -1 in the
# quarter of the initial transaction, +1 in the quarter of the final transaction,
# 0 elsewhere
estimate_models <- function(repeat_pairs, market) {
  cat(sprintf("Estimating Palmquist (1982) %s models...\n", market$name))

  # Get all unique quarters and set reference (earliest quarter omitted)
  all_qtrs <- sort(unique(c(repeat_pairs$qtr_id, repeat_pairs$lag_qtr_id)))
  ref_qtr <- all_qtrs[1]
  cat(sprintf("  Reference quarter (omitted): %d\n", ref_qtr))
  cat(sprintf("  Total time dummies: %d\n", length(all_qtrs) - 1))

  for (q in all_qtrs[-1]) {
    col_name <- paste0("time_", q)
    repeat_pairs[[col_name]] <- case_when(
      repeat_pairs$qtr_id == q ~ 1L,
      repeat_pairs$lag_qtr_id == q ~ -1L,
      TRUE ~ 0L
    )
  }

  time_vars <- paste0("time_", all_qtrs[-1])
  time_formula <- paste(time_vars, collapse = " + ")

  model_count <- fixest::feols(
    as.formula(paste("r ~ delta_spill_count +", time_formula)),
    data = repeat_pairs,
    vcov = spatial_vcov()
  )

  model_hrs <- fixest::feols(
    as.formula(paste("r ~ delta_spill_hrs +", time_formula)),
    data = repeat_pairs,
    vcov = spatial_vcov()
  )

  list(count = model_count, hrs = model_hrs)
}

# 5.2 Run each market ----------------------------------------------------------
models <- lapply(MARKETS, function(market) {
  dat_panel <- build_panel(market)
  repeat_pairs <- build_repeat_pairs(dat_panel, market)
  estimate_models(repeat_pairs, market)
})


# ==============================================================================
# 6. Export Tables
# ==============================================================================
cat("\nExporting regression table...\n")

coef_labels <- c(
  "delta_spill_count" = sprintf("$\\Delta$ Spills per week (%dQ avg.)", SPILL_WINDOW),
  "delta_spill_hrs" = sprintf("$\\Delta$ Spill hours per week (%dQ avg.)", SPILL_WINDOW)
)

gof_map <- tibble::tribble(
  ~raw, ~clean, ~fmt,
  "nobs", "Observations", 0,
  "adj.r.squared", "Adj. R-squared", 3
)

add_rows <- tibble::tribble(
  ~term, ~`(1)`, ~`(2)`, ~`(3)`, ~`(4)`,
  "Time FE (BMN)", "Yes", "Yes", "Yes", "Yes"
)
attr(add_rows, "position") <- "coef_end"

custom_notes <- paste0(
  "note{}={\\\\footnotesize{\\\\textbf{Notes:} This table presents repeat-transaction estimates of the effect of changes in sewage spill exposure on property values, following Palmquist (1982). The sample includes properties within 1km of a storm overflow in England that have at least two transactions during 2022--2024 (sales) / 2022--2023 (rentals). The dependent variable is the depreciation-adjusted change in log transaction price for sales (columns 1--2) or in log weekly asking rent for rentals (columns 3--4) between consecutive transactions, assuming 1\\\\% annual depreciation. Spill exposure is measured as the change in average weekly spill events (12/24 count) or average weekly spill hours recorded across all storm overflows within 1km during the four quarters preceding each transaction. Pairs of transactions are excluded where any storm overflow within 1km of the property has an incomplete spill record in the four quarters before either transaction, or stopped reporting and later left the register. Pairs with both transactions in the same quarter are also excluded. Time fixed effects are implemented using Bailey--Muth--Nourse (BMN) dummies, which take value $+1$ for the final transaction quarter and $-1$ for the initial transaction quarter. All regressions include a constant. No additional covariates are included. ", spatial_se_note(), " *** p<0.01, ** p<0.05, * p<0.1.}},"
)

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
  title = "Effect of Sewage Spills on Property Values: Palmquist (1982) Repeat Transactions"
)

table_latex <- fit_tblr_latex(
  table_latex,
  label = "tbl:repeat-sales",
  notes = custom_notes,
  width = "0.9\\linewidth"
)

output_path <- file.path(output_dir, "repeat_sales.tex")
writeLines(table_latex, output_path)

cat(sprintf("LaTeX table exported to: %s\n", output_path))
cat("\nScript completed successfully.\n")
