# ==============================================================================
# SAS Alerts DiD Analysis (Local Notifications via Overflow Links, Intensive)
# ==============================================================================
#
# Purpose: Is the price penalty per spill larger when the spills of the nearby
#          overflows trigger more SAS alerts?
#
#            log p = b1 S + b2 A_it + k S x A_it + X'g + FE + e
#
#          S: average weekly spills within RAD (as did_sas_alerts_prior.R).
#          A_it: log SAS notifications at the SSRS locations linked to the
#          overflows within the same RAD, to the end of the quarter before the
#          transaction quarter (sas_local_attention_utils.R).
#
# Author: Thoriq Akbar
# Date: 2026-11-16
# Date Modified: 2026-12-07
#
# Inputs:
#   - data/processed/sas/{site_group_ssrs_link,site_group_bw_status,
#     ssrs_coverage,sas_notifications}.parquet
#   - data/processed/cross_section/{sales/prior_to_sale,rentals/prior_to_rental}
#   - data/processed/{house_price,spill_house_lookup}.parquet
#   - data/processed/zoopla/{zoopla_rentals,spill_rental_lookup}.parquet
#
# Outputs (output/tables/):
#   - did_sas_alerts_local_prior_<RAD>m.tex (one per radius)
#   - did_sas_alerts_local_prior_radius.tex
#   - did_sas_alerts_local_prior_estimates.csv
#   - did_sas_alerts_local_prior_attrition.csv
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
  "tibble",
  "tidyr",
  "tinytable"
)


# ==============================================================================
# 1. Configuration
# ==============================================================================
RADII <- c(250L, 500L, 1000L)
SAS_DIR <- here::here("data", "processed", "sas")

PATHS <- list(
  sales_lookup = here::here("data", "processed", "spill_house_lookup.parquet"),
  rental_lookup = here::here("data", "processed", "zoopla", "spill_rental_lookup.parquet")
)


# ==============================================================================
# 2. Package Management
# ==============================================================================
check_required_packages(REQUIRED_PACKAGES)
suppressPackageStartupMessages(library(dplyr))

source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
source(here::here("scripts", "R", "09_analysis", "05_news", "sas_local_attention_utils.R"),
       local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news", "sas_spec_utils.R"), local = TRUE)

output_dir <- here::here("output", "tables")
dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)


# ==============================================================================
# 3. Specification
# ==============================================================================
CORE <- "spill_count_weekly_avg + attention + spill_count_weekly_avg:attention"
TERMS <- c("spill_count_weekly_avg:attention", "attention")
CONTROLS <- c(
  sales = "property_type + old_new + duration",
  rentals = "property_type + bedrooms + bathrooms"
)
gof_map <- tibble::tribble(
  ~raw, ~clean, ~fmt,
  "nobs", "Observations", 0,
  "adj.r.squared", "Adj. R-squared", 3
)

SAS_LOCAL_NOTE <- paste0(
  "$\\\\log (\\\\text{local SAS notifications})$ is the natural logarithm of the cumulative ",
  "number of reconstructed Surfers Against Sewage subscriber notifications, ", SAS_TIMING,
  ", summed over the distinct Safer Seas and Rivers Service (SSRS) ",
  "locations linked to the overflows within the stated radius. Overflows are linked to SSRS ",
  "locations through the bathing water named in the Environment Agency annual returns. The ",
  "sample keeps properties with at least one such linked overflow, no overflow of unknown ",
  "bathing-water status within the radius, all linked SSRS locations on the SSRS platform in ",
  "the transaction year, and at least one notification."
)


# ==============================================================================
# 4. Data
# ==============================================================================
cat("Loading SAS overflow link and notifications...\n")
sas <- load_sas_overflow_link(SAS_DIR, end_qtr_id = 16L)
cat(sprintf("  Linked Site Groups: %d, SSRS locations: %d\n",
            dplyr::n_distinct(sas$link$site_id), dplyr::n_distinct(sas$link$location_key)))

cat("Loading house price data...\n")
sales <- arrow::read_parquet(here::here("data", "processed", "house_price.parquet")) |>
  mutate(
    property_type = forcats::as_factor(property_type),
    old_new = forcats::as_factor(old_new),
    duration = forcats::as_factor(duration)
  )
cat("Loading rental transactions...\n")
rentals <- arrow::read_parquet(here::here("data", "processed", "zoopla", "zoopla_rentals.parquet")) |>
  mutate(property_type = forcats::as_factor(property_type))

#' Cross-section sample within RAD (as did_sas_alerts_prior.R), then the
#' local SAS restrictions
build_analysis_data <- function(RAD) {
  cat("\n========================== Radius:", RAD, "m ==========================\n")

  prior <- function(dir, id) {
    arrow::open_dataset(here::here("data", "processed", "cross_section", dir)) |>
      filter(radius == RAD) |>
      select(all_of(c(id, "spill_count_weekly_avg", "n_spill_sites"))) |>
      collect() |>
      filter(n_spill_sites > 0L)
  }

  dat_sale <- prior(file.path("sales", "prior_to_sale"), "house_id") |>
    inner_join(sales, by = "house_id") |>
    mutate(log_price = log(price)) |>
    filter(
      qtr_id >= sas$first_qtr_id, month_id <= 48L,
      !is.na(spill_count_weekly_avg), !is.na(lsoa),
      !is.na(latitude), !is.na(longitude),
      !is.na(property_type), !is.na(old_new), !is.na(duration),
      is.finite(log_price)
    ) |>
    rename(id = "house_id")

  dat_rent <- prior(file.path("rentals", "prior_to_rental"), "rental_id") |>
    inner_join(rentals, by = "rental_id") |>
    mutate(log_price = log(listing_price)) |>
    filter(
      qtr_id >= sas$first_qtr_id, month_id <= 36L,  # no 2024 rental data
      !is.na(spill_count_weekly_avg), !is.na(lsoa),
      !is.na(latitude), !is.na(longitude),
      !is.na(property_type), !is.na(bedrooms), !is.na(bathrooms),
      is.finite(log_price)
    ) |>
    rename(id = "rental_id")

  n_national <- c(sales = nrow(dat_sale), rentals = nrow(dat_rent))
  cat(sprintf("  National sample: sales %d, rentals %d\n", n_national[1], n_national[2]))

  dat_sale <- attach_overflow_attention(dat_sale, PATHS$sales_lookup, "house_id", RAD, sas)
  dat_rent <- attach_overflow_attention(dat_rent, PATHS$rental_lookup, "rental_id", RAD, sas)
  print_overflow_attrition(dat_sale, "Sales")
  print_overflow_attrition(dat_rent, "Rentals")

  finalise <- function(d, factors, end) {
    a <- attr(d, "attrition")
    d |>
      mutate(across(all_of(factors), ~ forcats::fct_drop(forcats::as_factor(.x)))) |>
      add_time_vars(end) |>
      structure(attrition = a)
  }
  list(
    sales = finalise(dat_sale, c("lsoa", "msoa", "property_type", "old_new", "duration"), 48L),
    rentals = finalise(dat_rent, c("lsoa", "msoa", "property_type"), 36L),
    n_national = n_national
  )
}


# ==============================================================================
# 5. Per-radius analysis
# ==============================================================================

#' Full two-market table for one radius
write_radius_table <- function(models, RAD) {
  k <- length(MAIN_COLUMNS)
  coef_labels <- c(
    "spill_count_weekly_avg" = "Spills per week (avg.)",
    "attention" = "$\\log (\\text{local SAS notifications})$",
    "spill_count_weekly_avg:attention" = "{Spills per week (avg.) \\\\ $\\times$ $\\log (\\text{local SAS notifications})$}"
  )
  outcome <- sprintf(
    paste0("The dependent variable is the log transaction price for sales (columns ",
           "1--%d) or the log weekly asking rent for rentals (columns %d--%d). "),
    k, k + 1L, 2L * k
  )
  custom_notes <- paste0(
    "note{}={\\\\footnotesize{\\\\textbf{Notes:} ",
    "The sample includes properties within ", RAD, "m of a storm overflow in England, ",
    SAS_PERIOD, ". ", outcome,
    "Spill exposure is the average number of spill events per week (12/24 count) recorded ",
    "across all overflows within ", RAD, "m from January 2021 to the transaction date. ",
    "Observations with incomplete annual reporting within ", RAD, "m are excluded. ",
    SAS_LOCAL_NOTE, " Property controls include type, new build status, and tenure for sales, ",
    "and type, bedrooms, and bathrooms for rentals. ", spatial_se_note(),
    " *** p<0.01, ** p<0.05, * p<0.1.}},"
  )
  table_latex <- modelsummary::modelsummary(
    market_panels(models$sales, models$rentals),
    shape = "cbind", output = "latex", escape = FALSE,
    estimate = "{estimate}{stars}", statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table, coef_map = coef_labels, gof_map = gof_map,
    add_rows = columns_add_rows(MAIN_COLUMNS), notes = " ",
    title = paste0("Effect of Sewage Spills on Property Values: Local SAS Alert ",
                   "Notifications via Overflow Links (", RAD, "m)")
  )
  table_latex <- fit_tblr_latex(
    table_latex,
    label = paste0("tbl:did-sas-alerts-local-prior-", RAD, "m"),
    notes = custom_notes
  )
  output_path <- file.path(output_dir, paste0("did_sas_alerts_local_prior_", RAD, "m.tex"))
  writeLines(table_latex, output_path)
  cat(sprintf("LaTeX table exported to: %s\n", output_path))
}

run_for_radius <- function(RAD) {
  dat <- build_analysis_data(RAD)
  samples <- dat[c("sales", "rentals")]

  cat("\nEstimating regression models...\n")
  main <- purrr::imap(samples, function(d, m) {
    fit_columns(d, CORE, CONTROLS[[m]], MAIN_COLUMNS)
  })
  write_radius_table(main, RAD)

  attrition <- purrr::imap_dfr(samples, function(d, m) {
    tibble::tibble(market = m, n_national = dat$n_national[[m]], attr(d, "attrition"))
  })
  list(
    estimates = purrr::imap_dfr(main, function(ms, m) {
      tidy_columns(ms, TERMS, market = m, radius = RAD)
    }),
    attrition = attrition
  )
}


# ==============================================================================
# 6. Run for all radii and robustness table
# ==============================================================================
results <- purrr::map(RADII, run_for_radius)
estimates <- purrr::map_dfr(results, "estimates")
attrition <- purrr::map_dfr(results, "attrition")
utils::write.csv(estimates, file.path(output_dir, "did_sas_alerts_local_prior_estimates.csv"),
                 row.names = FALSE)
utils::write.csv(attrition, file.path(output_dir, "did_sas_alerts_local_prior_attrition.csv"),
                 row.names = FALSE)

# S x A across radii, one block per FE column
cells <- estimates |>
  filter(.data$term == "spill_count_weekly_avg:attention",
         .data$column %in% names(FE_BLOCKS)) |>
  mutate(
    block = FE_BLOCKS[.data$column],
    row = "Spills per week $\\times$ $A$",
    col = (.data$market == "rentals") * length(RADII) + match(.data$radius, RADII)
  ) |>
  arrange(match(.data$column, names(FE_BLOCKS)))
write_compact_table(
  cells,
  header = c(paste0("& House Sales", strrep(" &", length(RADII) - 1L),
                    " & House Rentals", strrep(" &", length(RADII) - 1L), " \\\\"),
             paste0("& ", paste(rep(paste0(RADII, "m"), 2L), collapse = " & "), " \\\\")),
  n_header = 2L,
  caption = "Local SAS Alerts via Overflow Links: House-to-Overflow Radius (Intensive Margin)",
  label = "tbl:did-sas-alerts-local-prior-radius",
  notes = paste0(
    "Each cell is from a separate regression with property controls and the stated fixed ",
    "effects, for properties within the stated radius of an overflow. Spills per week and ",
    "$A$ (log cumulative SAS notifications at the SSRS locations linked to the overflows) ",
    "use the overflows within the same radius. Conley standard errors with a 1 km cutoff in ",
    "parentheses."
  ),
  path = file.path(output_dir, "did_sas_alerts_local_prior_radius.tex"),
  spec_extra = c(sprintf("cell{1}{2}={c=%d}{halign=c},", length(RADII)),
                 sprintf("cell{1}{%d}={c=%d}{halign=c},", length(RADII) + 2L, length(RADII))),
  show_n = TRUE
)

estimates |>
  transmute(column, market, radius, term = substr(term, 1, 12),
            estimate = round(estimate, 4), se = round(std_error, 4),
            p = round(p_value, 3), nobs) |>
  print(n = Inf)
print(attrition, width = Inf)
cat("\nScript completed successfully.\n")
