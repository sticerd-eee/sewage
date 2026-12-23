# ==============================================================================
# Repeat-Property Attention DiD with Own-District and Elsewhere Coverage
# ==============================================================================
#
# Purpose: Estimate how the repeat-property near-far price gap (0-1000m vs
#          1000-2000m) varies with cumulative LexisNexis sewage-pollution
#          coverage in a property's own district versus elsewhere.
#
# Author: Jacopo Olivieri
# Date: 2026-12-08
#
# Inputs:
#   - data/processed/lexis_nexis/district_month.parquet
#   - data/raw/uk_postcodes/Documents/LSOA (2011) names and codes UK as at 12_12.csv
#   - data/raw/uk_postcodes/2602_uk_postcodes.csv
#   - scripts/R/09_analysis/05_news/attention_repeat_sample_utils.R
#
# Outputs:
#   - output/tables/ln_own_elsewhere_within.tex
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.",
       call. = FALSE)
}
source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
REQUIRED_PACKAGES <- c("arrow", "data.table", "fixest", "here")
check_required_packages(REQUIRED_PACKAGES)
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news",
                  "attention_repeat_sample_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  samples = c(sales = "sales_recent", rentals = "rentals"),
  panel = here::here("data", "processed", "lexis_nexis", "district_month.parquet"),
  lsoa_names = here::here("data", "raw", "uk_postcodes", "Documents",
                          "LSOA (2011) names and codes UK as at 12_12.csv"),
  postcodes = here::here("data", "raw", "uk_postcodes", "2602_uk_postcodes.csv"),
  # repeat_id + <time FE> + msoa^year, with <time FE> set by SEWAGE_TIME_FE.
  fixed_effects = ATTENTION_REPEAT_FIXED_EFFECTS$baseline,
  output_path = here::here("output", "tables", "ln_own_elsewhere_within.tex")
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

# Map each English 2011 LSOA ("E01") to the May 2025 district holding most of
# its postcodes, keyed by LSOA name to match the repeat-property panels.
lsoa_districts <- function() {
  lsoa_names <- data.table::fread(CONFIG$lsoa_names, encoding = "UTF-8",
                                  col.names = c("lsoa11cd", "lsoa"))
  postcodes <- data.table::fread(CONFIG$postcodes, select = c("lsoa11cd", "lad25cd"),
                                 colClasses = "character")

  counts <- postcodes[startsWith(lsoa11cd, "E01"), .N, by = .(lsoa11cd, lad25cd)]
  data.table::setorder(counts, lsoa11cd, -N)
  modal <- unique(counts, by = "lsoa11cd")
  modal[
    lsoa_names, on = "lsoa11cd", nomatch = NULL,
    .(lsoa = i.lsoa, LAD25CD = lad25cd)
  ]
}

# Quarter-end (Mar/Jun/Sep/Dec) article stocks keyed to the following quarter,
# so each transaction carries only articles published before its own quarter.
load_exposure <- function() {
  exposure <- data.table::as.data.table(arrow::read_parquet(
    CONFIG$panel, col_select = c("LAD25CD", "month", "own", "elsewhere")
  ))
  exposure[data.table::month(month) %% 3L == 0L, .(
    LAD25CD,
    year_quarter = attention_repeat_panel_env$date_year_quarter(month) + 1L,
    own,
    elsewhere
  )]
}

# Load the pre-pruned repeat-property sample (0-1000m vs 1000-2000m), attach
# each property's district and prior-quarter stocks, and verify complete joins.
prepare_market_data <- function(market, districts, exposure) {
  dat <- build_attention_repeat_samples(CONFIG$samples[[market]])[[1L]]
  dat[districts, on = "lsoa", LAD25CD := i.LAD25CD]
  dat[
    exposure, on = .(LAD25CD, year_quarter),
    `:=`(own = i.own, elsewhere = i.elsewhere)
  ]
  stopifnot(!anyNA(dat$own))
  dat
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

# Property fixed effects absorb the Near main effect; own and elsewhere vary by
# district and quarter, so both main effects stay identified under the baseline
# fixed effects. Inference uses 1 km Conley standard errors via spatial_vcov().
estimate_market <- function(market, districts, exposure) {
  cat(sprintf("\nBuilding %s repeat-property sample...\n", market))
  dat <- prepare_market_data(market, districts, exposure)
  cat(sprintf("Estimating %s model on %s rows...\n",
              market, format(nrow(dat), big.mark = ",")))

  model <- fixest::feols(
    stats::as.formula(paste(
      "log_price ~ near_bin:own + near_bin:elsewhere + own + elsewhere |",
      CONFIG$fixed_effects
    )),
    data = dat,
    vcov = spatial_vcov(),
    mem.clean = TRUE
  )
  # Pre-pruned sample should drop no rows; verify FE solver convergence.
  stopifnot(
    stats::nobs(model) == nrow(dat),
    all(model$iterations < model$fixef.iter)
  )

  terms <- c("near_bin:own", "near_bin:elsewhere", "own", "elsewhere")
  coef_table <- fixest::coeftable(model)[terms, ]

  data.table::data.table(
    market = market,
    term = terms,
    time_fe = if ("year_quarter" %in% model$fixef_vars) {
      "Year-quarter"
    } else {
      "Calendar quarter"
    },
    estimate = coef_table[, "Estimate"],
    std_error = coef_table[, "Std. Error"],
    p_value = coef_table[, "Pr(>|t|)"],
    first_year = min(dat$year),
    last_year = max(dat$year),
    nobs = stats::nobs(model),
    adj_r2 = fixest::fitstat(model, "ar2")[[1L]]
  )
}


# ==============================================================================
# 4. Table Export
# ==============================================================================

significance_stars <- function(p_value) {
  ifelse(p_value < 0.01, "***", ifelse(p_value < 0.05, "**", ifelse(p_value < 0.1, "*", "")))
}

table_row <- function(label, values) {
  paste0(paste(c(label, values), collapse = " & "), " \\\\")
}

coefficient_rows <- function(label, coefficients) {
  c(
    table_row(label, sprintf("\\num{%.3f}%s", coefficients$estimate,
                             significance_stars(coefficients$p_value))),
    table_row("", sprintf("(\\num{%.3f})", coefficients$std_error))
  )
}

# Write a bare booktabs/siunitx tabular fragment with columns in CONFIG$samples
# order (sales, then rentals).
write_table <- function(results) {
  # One row per market column; also supplies column-level sample metadata.
  own <- results[term == "near_bin:own"]
  yes <- rep("Yes", nrow(own))

  rows <- c(
    "\\begin{tabular}{lcc}",
    "\\toprule",
    table_row("", c("House Sales", "House Rentals")),
    table_row("", sprintf("%d--%d", own$first_year, own$last_year)),
    table_row("", sprintf("(%d)", seq_len(nrow(own)))),
    "\\midrule",
    coefficient_rows("Near $\\times$ log(1 + Own-district articles)", own),
    coefficient_rows("Near $\\times$ log(1 + Articles not assigned to own district)",
                     results[term == "near_bin:elsewhere"]),
    coefficient_rows("log(1 + Own-district articles)", results[term == "own"]),
    coefficient_rows("log(1 + Articles not assigned to own district)",
                     results[term == "elsewhere"]),
    table_row("Property FE", yes),
    table_row("Time FE", own$time_fe),
    table_row("MSOA $\\times$ year FE", yes),
    table_row("Observations", sprintf("\\num{%d}", as.integer(own$nobs))),
    table_row("Adj. $R^2$", sprintf("\\num{%.3f}", own$adj_r2)),
    "\\bottomrule",
    "\\end{tabular}"
  )

  dir.create(dirname(CONFIG$output_path), recursive = TRUE, showWarnings = FALSE)
  writeLines(rows, CONFIG$output_path)
  cat(sprintf("LaTeX table exported to: %s\n", CONFIG$output_path))
  invisible(CONFIG$output_path)
}


# ==============================================================================
# 5. Execution
# ==============================================================================

main <- function() {
  districts <- lsoa_districts()
  exposure <- load_exposure()
  results <- data.table::rbindlist(lapply(
    names(CONFIG$samples), estimate_market, districts = districts, exposure = exposure
  ))
  write_table(results)

  cat("\nScript completed successfully.\n")

  invisible(results)
}

if (sys.nframe() == 0) {
  main()
}
