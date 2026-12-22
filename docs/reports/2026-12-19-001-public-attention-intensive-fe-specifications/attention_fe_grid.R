# ==============================================================================
# Public Attention (Intensive Margin) Fixed-Effects Specification Grid
# ==============================================================================
#
# Purpose: Estimate weekly spill count x log(Articles) across location FE x
#          time controls x Near radius for the across- and within-property
#          intensive-margin designs.
#
# Author: Jacopo Olivieri
# Date: 2026-12-19
#
# Inputs:
#   - data/processed/cross_section/{sales,rentals}/prior_to_{sale,rental}
#   - data/processed/house_price.parquet (or zoopla/zoopla_rentals.parquet)
#   - Quarterly LexisNexis articles & repeat-ID lookup via attention_repeat_sample_utils.R
#
# Outputs:
#   - docs/reports/2026-12-19-001-public-attention-intensive-fe-specifications/results/
#     {cross,repeat}_{sales,rentals}_{250,500,1000}m.json
#
# Usage: Rscript docs/reports/2026-12-19-001-public-attention-intensive-fe-specifications/attention_fe_grid.R <cross|repeat> <sales|rentals> <250|500|1000>
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Run `rv sync` first.", call. = FALSE)
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "data.table",
  "dplyr",
  "fixest",
  "forcats",
  "here",
  "jsonlite"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(data.table)
  library(fixest)
  library(here)
})


# ==============================================================================
# 1. Configuration
# ==============================================================================

NEWS <- here("scripts", "R", "09_analysis", "05_news")
REPORT <- here("docs", "reports", "2026-12-19-001-public-attention-intensive-fe-specifications")
CONTROLS <- list(
  sales = c("property_type", "old_new", "duration"),
  rentals = c("property_type", "bedrooms", "bathrooms")
)

source(here("scripts", "R", "utils", "district_utils.R"), local = TRUE)
source(here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(file.path(NEWS, "attention_repeat_sample_utils.R"), local = TRUE)
source(here("docs", "reports", "_fe_grid_utils.R"), local = TRUE)
setDTthreads(1)


# ==============================================================================
# 2. Sample Construction
# ==============================================================================

# Use did_articles_prior.R's complete-case sample even in the uncontrolled fits.
load_sample <- function(market, rad, panel, spec, controls) {
  sales <- market == "sales"
  path <- here("data", "processed", "cross_section", market,
               if (sales) "prior_to_sale" else "prior_to_rental")
  exposure <- arrow::open_dataset(path) |>
    dplyr::filter(radius == rad, n_spill_sites > 0L, !is.na(spill_count_weekly_avg)) |>
    dplyr::select(dplyr::all_of(spec$id), spill_count_weekly_avg,
                  has_missing_site, annual_returns_na_then_absent) |>
    dplyr::collect() |>
    as.data.frame()
  stopifnot(
    !anyDuplicated(exposure[[spec$id]]),
    !any(exposure$has_missing_site),
    !any(exposure$annual_returns_na_then_absent)
  )

  cols <- c(
    spec$id, spec$date, spec$price, controls, "month_id", "qtr_id", "lsoa",
    "msoa", "latitude", "longitude", "easting", "northing", "country"
  )
  transactions <- arrow::read_parquet(
    if (sales) here("data", "processed", "house_price.parquet")
    else here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
    col_select = dplyr::all_of(cols)
  )
  articles <- panel$load_quarterly_articles_data(
    panel$CONFIG$articles, origin = as.Date("2021-01-01"), end = as.Date("2024-12-01")
  )
  # One-quarter lag from the Jan 2021 origin leaves 15 quarters (2021 Q2 - 2024 Q4).
  stopifnot(identical(as.integer(articles$qtr_id), 2:16))

  last_month <- if (sales) 48L else 36L
  d <- exposure |>
    dplyr::inner_join(transactions, by = spec$id) |>
    dplyr::inner_join(articles, by = "qtr_id") |>
    dplyr::mutate(log_price = log(.data[[spec$price]])) |>
    dplyr::filter(
      month_id >= 1L, month_id <= last_month,
      is.finite(log_price), is.finite(log_cumulative_articles),
      !is.na(lsoa), !is.na(latitude), !is.na(longitude)
    ) |>
    add_district_year() |>
    as.data.table()
  d <- d[complete.cases(d[, ..controls])]
  for (v in if (sales) controls else "property_type") {
    d[, (v) := forcats::as_factor(get(v))]
  }
  stopifnot(!anyDuplicated(d[[spec$id]]), !anyNA(d[[spec$id]]))

  d[, `:=`(
    date = as_transaction_date(get(spec$date)),
    spill = spill_count_weekly_avg,
    log_articles = log_cumulative_articles,
    trend = (qtr_id - 1L) / 4,
    cq = quarter,
    cm = (month_id - 1L) %% 12L + 1L,
    ym = month_id,
    yq = qtr_id
  )]
  d <- panel$attach_repeat_ids(d, spec)
  d[, property := match(repeat_id, unique(repeat_id))]
  # Give every unmatched transaction a unique ID outside the repeat mapping.
  d[is.na(repeat_id), property := -.I]
  d
}

repeat_sample <- function(d, market, panel, spec) {
  d <- d[!is.na(repeat_id)]
  stopifnot(!anyNA(d$date), all(panel$geography_contradictions(d) == 0L))
  d <- d[repeat_id %chin% panel$repeat_eligible_ids(d)]
  d <- d[!repeat_id %chin% panel$changed_property_ids(d, spec$change_cols)]
  if (market == "sales") {
    d <- d[as.character(property_type) %chin% ATTENTION_REPEAT_SALES_TYPES]
  }
  d[, type_fixed := as.character(property_type)]
  # Re-check multi-date eligibility if pruning removes one date of a same-day pair.
  repeat {
    n_before <- nrow(d)
    d <- prune_attention_repeat_sample(d)
    d <- d[repeat_id %chin% panel$repeat_eligible_ids(d)]
    if (nrow(d) == n_before) break
  }
  d
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

estimate_spec <- function(d, s, design, market, radius, loc_terms, controls) {
  cross <- design == "cross"
  fs <- fe_grid_fe_str(s$location, s$time, loc_terms, FE_GRID_TIME_TERMS_ATTENTION,
                       strip_redundant_loc = cross)
  # A complete set of dated quarter or month effects spans the national article series.
  rhs <- c(
    "spill",
    if (!grepl("yq|ym", fs)) "log_articles",
    "x",
    if (s$controls) controls,
    if (startsWith(s$time, "Linear trend")) "trend"
  )
  fml <- as.formula(paste(
    "log_price ~", paste(rhs, collapse = " + "),
    if (nzchar(fs)) paste("|", fs)
  ))
  m <- feols(fml, d, vcov = spatial_vcov(), demeaned = TRUE, mem.clean = TRUE, notes = FALSE)
  fe_grid_check_converged(m)
  panel_label <- if (market == "sales") "Sales" else "Rentals"
  # Under saturated fine-geography x time FEs, `x` can be collinear and dropped
  # by fixest; record an explicit unidentified row so the HTML greys out the cell.
  if (!"x" %in% names(coef(m))) {
    return(data.frame(
      panel = panel_label, radius = radius, s, fe = fs,
      n = nobs(m), identified = FALSE, coef = NA_real_, se_conley = NA_real_
    ))
  }
  stopifnot(is.null(m$collin.var))
  coef_val <- unname(coef(m)["x"])
  cbind(
    data.frame(
      panel = panel_label, radius = radius, s, fe = fs,
      n = nobs(m), identified = TRUE, coef = coef_val
    ),
    fe_grid_variation(m, d, "x", d$spill > 0),
    fe_grid_ses(m, "x", coef_val)
  )
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function() {
  args <- commandArgs(trailingOnly = TRUE)
  design <- match.arg(args[1], c("cross", "repeat"))
  market <- match.arg(args[2], c("sales", "rentals"))
  radius <- as.integer(match.arg(args[3], c("250", "500", "1000")))
  cross <- design == "cross"
  out_path <- file.path(REPORT, "results", sprintf("%s_%s_%dm.json", design, market, radius))

  panel <- attention_repeat_panel_env
  spec <- panel$MARKETS[[market]]
  controls <- CONTROLS[[market]]

  d <- load_sample(market, radius, panel, spec, controls)
  if (!cross) d <- repeat_sample(d, market, panel, spec)
  d[, x := spill * log_articles]

  # Property effects absorb every location effect in the repeat panel.
  # Keep uncontrolled cross-sectional time specs for the page's #extra toggle.
  loc_terms <- if (cross) FE_GRID_LOC_TERMS else c("Property" = "property")
  specs <- fe_grid_specs(
    loc_terms, FE_GRID_TIME_TERMS_ATTENTION,
    controls = if (cross) c(TRUE, FALSE) else FALSE,
    keep_uncontrolled_time = TRUE,
    filter_area_cols = cross
  )
  stopifnot(
    !anyNA(d$property), all(is.finite(d$x)), all(d$spill >= 0),
    !anyNA(d$ym), !anyNA(d$msoa), !anyNA(d$lsoa), !anyNA(d$lad),
    nrow(specs) == if (cross) 122L else 20L
  )
  # Log cross-border Welsh transactions retained in Land Registry / Zoopla frames for auditability.
  message(nrow(d), " transactions, ", uniqueN(d$property), " properties, ",
          sum(d$country == "Wales"), " Welsh transactions")

  rows <- vector("list", nrow(specs))
  for (i in seq_len(nrow(specs))) {
    s <- specs[i]
    rows[[i]] <- estimate_spec(d, s, design, market, radius, loc_terms, controls)
    cat(sprintf(
      "[%d/%d] %s %s %dm | controls %s | %s | %s: %.5f (%.5f) N=%d\n",
      i, nrow(specs), design, market, radius, s$controls,
      s$location, s$time, rows[[i]]$coef, rows[[i]]$se_conley, rows[[i]]$n
    ))
  }
  jsonlite::write_json(rbindlist(rows, fill = TRUE), out_path, digits = NA, na = "null")
  message("Wrote ", out_path)
}

if (sys.nframe() == 0L) main()
