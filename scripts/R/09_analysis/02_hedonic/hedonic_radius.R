# ==============================================================================
# Hedonic Exposure Radius and Distance-Band Comparison
# ==============================================================================
#
# Purpose: Check whether the hedonic spill estimate depends on the exposure
#          radius, and whether overflows within 500 m and those 500 m to 1 km
#          away carry the same price effect.
#
# Author: Jacopo Olivieri
# Date: 2026-12-16
#
# Inputs:
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/cross_section/sales/prior_to_sale/
#   - data/processed/cross_section/rentals/prior_to_rental/
#
# Outputs:
#   - output/tables/hedonic_radius.tex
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
  "here"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(dplyr)
  library(fixest)
})

source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)
source(
  here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"),
  local = TRUE
)


# ==============================================================================
# 1. Configuration
# ==============================================================================

RADII <- c(250L, 500L, 1000L)

MARKETS <- list(
  Sales = list(
    key = "house_id",
    price = "price",
    property_path = here::here("data", "processed", "house_price.parquet"),
    exposure_dir = here::here(
      "data", "processed", "cross_section", "sales", "prior_to_sale"
    ),
    controls = c("property_type", "old_new", "duration")
  ),
  Rentals = list(
    key = "rental_id",
    price = "listing_price",
    property_path = here::here(
      "data", "processed", "zoopla", "zoopla_rentals.parquet"
    ),
    exposure_dir = here::here(
      "data", "processed", "cross_section", "rentals", "prior_to_rental"
    ),
    controls = c("property_type", "bedrooms", "bathrooms")
  )
)


# ==============================================================================
# 2. Estimation
# ==============================================================================

read_market <- function(spec) {
  variables <- c(
    spec$key, spec$price, spec$controls,
    "lsoa", "msoa", "month_id", "latitude", "longitude"
  )
  arrow::read_parquet(spec$property_path, col_select = all_of(variables)) |>
    filter(if_all(all_of(c("lsoa", spec$controls)), ~ !is.na(.x))) |>
    mutate(
      log_price = log(.data[[spec$price]]),
      across(all_of(spec$controls) & where(is.character), factor)
    ) |>
    select(-all_of(spec$price))
}

estimate_market <- function(market, spec) {
  cat("Loading", market, "...\n")
  properties <- read_market(spec)
  exposure <- arrow::open_dataset(spec$exposure_dir)

  fit <- function(d, terms, seasonal = FALSE, outcome = "log_price") {
    rhs <- paste(c(terms, spec$controls), collapse = " + ")
    fes <- if (seasonal) "msoa + lad^year + quarter" else "msoa + lad^year"
    feols(
      stats::as.formula(paste(outcome, "~", rhs, "|", fes)),
      data = d,
      vcov = if (outcome == "log_price") spatial_vcov() else "iid",
      notes = FALSE
    )
  }

  estimates <- list()
  inner_band <- NULL
  d_1km <- NULL

  for (r in RADII) {
    cat(sprintf("  %s / %d m\n", market, r))
    d <- exposure |>
      filter(
        radius == r,
        n_spill_sites > 0,
        !is.na(spill_count_weekly_avg),
        !is.na(spill_hrs_weekly_avg)
      ) |>
      select(all_of(spec$key), spills = spill_count_weekly_avg) |>
      collect() |>
      inner_join(properties, by = spec$key, relationship = "one-to-one") |>
      add_district_year()

    model <- fit(d, "spills")
    residual_model <- fit(d, NULL, outcome = "spills")
    estimates[[as.character(r)]] <- list(
      n = nobs(model),
      b = stats::coef(model)["spills"],
      se = se(model)["spills"],
      p = pvalue(model)["spills"],
      variation = stats::sd(stats::resid(residual_model))
    )
    if (r == 500L) inner_band <- select(d, all_of(spec$key), inner = spills)
    if (r == 1000L) d_1km <- d
  }

  # Keep the entire 1 km sample, including homes with no overflow within 500 m.
  d_1km <- left_join(d_1km, inner_band, by = spec$key, relationship = "one-to-one")
  d_1km <- mutate(d_1km, inner = coalesce(inner, 0), outer = spills - inner)

  cat(sprintf("  %s / distance bands\n", market))
  bands <- lapply(c(FALSE, TRUE), function(seasonal) {
    terms <- c("inner", "outer")
    f <- fit(d_1km, terms, seasonal)
    # Wald test of equal slopes using the full Conley covariance matrix.
    contrast <- c(1, -1)
    v <- stats::vcov(f)[terms, terms]
    t_stat <- drop(contrast %*% stats::coef(f)[terms]) /
      sqrt(drop(contrast %*% v %*% contrast))
    list(
      n = nobs(f),
      b = stats::coef(f)[terms],
      se = se(f)[terms],
      p = pvalue(f)[terms],
      equality = 2 * stats::pt(-abs(t_stat), df = degrees_freedom(f, "t"))
    )
  })

  rm(properties, d_1km, inner_band)
  gc(verbose = FALSE)
  list(radius = estimates, bands = bands)
}


# ==============================================================================
# 3. Table Export
# ==============================================================================

row_tex <- function(label, cells) {
  paste0(paste(c(label, cells), collapse = " & "), " \\\\")
}

estimate_rows <- function(models, term, label) {
  cells <- vapply(models, function(m) {
    stars <- c("", "*", "**", "***")[1L + sum(m$p[term] < c(0.1, 0.05, 0.01))]
    est <- sub("^-0\\.000$", "0.000", sprintf("%.3f", 100 * m$b[term]))
    est_cell <- if (nzchar(stars)) sprintf("$%s^{%s}$", est, stars) else sprintf("$%s$", est)
    c(est_cell, sprintf("$(%.3f)$", 100 * m$se[term]))
  }, character(2L))
  c(row_tex(label, cells[1L, ]), row_tex("", cells[2L, ]))
}

observations <- function(models) {
  row_tex(
    "Observations",
    format(
      vapply(models, function(m) m$n, numeric(1L)),
      big.mark = ",",
      trim = TRUE,
      scientific = FALSE
    )
  )
}

render_table <- function(panel_a, panel_b) {
  c(
    r"(% Generated by hedonic_radius.R. Requires booktabs and setspace.
\begin{table}[H]
\centering
\caption{Spill frequency and property values by exposure radius and distance band}
\label{tab:hedonic_radius}
\begingroup
\setstretch{1}
\fontsize{10.5}{13}\selectfont
\setlength{\tabcolsep}{2pt}
\renewcommand{\arraystretch}{1.18}
\begin{tabular*}{\linewidth}{@{\extracolsep{\fill}}lrrrrrr@{}}
\toprule
\multicolumn{7}{@{}l}{\textbf{Panel A.\quad Exposure radius and statistical precision}}\\
\addlinespace[.3em]
& \multicolumn{3}{c}{Sales} & \multicolumn{3}{c}{Rentals}\\
\cmidrule(lr){2-4}\cmidrule(l){5-7}
Exposure radius & 250\,m & 500\,m & 1\,km & 250\,m & 500\,m & 1\,km\\
\midrule)",
    estimate_rows(panel_a, "spills", "Spills per week"),
    "\\addlinespace",
    row_tex(
      "Residual SD of spills per week",
      sprintf("%.3f", vapply(panel_a, function(m) m$variation, numeric(1L)))
    ),
    observations(panel_a),
    r"(\bottomrule
\end{tabular*}
\par\bigskip
\begin{tabular*}{\linewidth}{@{\extracolsep{\fill}}lrrrr@{}}
\toprule
\multicolumn{5}{@{}l}{\textbf{Panel B.\quad Spill frequency by distance band within 1\,km}}\\
\addlinespace[.3em]
& \multicolumn{2}{c}{Sales} & \multicolumn{2}{c}{Rentals}\\
\cmidrule(lr){2-3}\cmidrule(l){4-5}
Calendar-quarter FEs & No & Yes & No & Yes\\
\midrule)",
    estimate_rows(panel_b, "inner", "Spills per week within 500\\,m"),
    "\\addlinespace",
    estimate_rows(panel_b, "outer", "Spills per week between 500\\,m and 1\\,km"),
    "\\addlinespace",
    row_tex(
      "Equality of coefficients ($p$-value)",
      sprintf("%.3f", vapply(panel_b, function(m) m$equality, numeric(1L)))
    ),
    observations(panel_b),
    r"(\bottomrule
\end{tabular*}
\par\medskip
\begin{minipage}{\linewidth}
\fontsize{10}{12.5}\selectfont)",
    paste0(
      "\\textbf{Notes:} Each column within a panel reports a separate regression of log sale price (2021--2024) or log weekly asking rent (2021--2023) on historical spill frequency. All regressions include property characteristics, MSOA FEs and district $\\times$ year FEs. We multiply coefficients and standard errors by 100. ",
      spatial_se_note(),
      " $^{*}p<0.10$, $^{**}p<0.05$, $^{***}p<0.01$."
    ),
    r"(\par\smallskip
Panel A includes properties with at least one overflow within the stated radius and complete spill records for all such overflows from January 2021 to the transaction date. The residual standard deviation measures the variation in historical spill frequency remaining after we account for the controls in each regression.
\par\smallskip
Panel B uses the 1\,km sample from Panel A. We include both distance bands in each regression and set spill frequency to zero in a band containing no overflows. The reported $p$-value tests whether the coefficients on the two bands are equal. Imposing equality gives the specification with a single spill count within 1\,km, holding the controls fixed.
\end{minipage}
\endgroup
\end{table})"
  )
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function(output_dir = here::here("output", "tables")) {
  markets <- Map(estimate_market, names(MARKETS), MARKETS)
  panel_a <- c(markets$Sales$radius, markets$Rentals$radius)
  panel_b <- c(markets$Sales$bands, markets$Rentals$bands)

  dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)
  output_path <- file.path(output_dir, "hedonic_radius.tex")
  writeLines(render_table(panel_a, panel_b), output_path)
  cat("LaTeX table exported to:", output_path, "\n")
  invisible(markets)
}

if (sys.nframe() == 0L) {
  main()
}
