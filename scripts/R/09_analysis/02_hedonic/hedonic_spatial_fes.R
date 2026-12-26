# ==============================================================================
# Hedonic Spatial Fixed Effects: Local Comparisons and Identifying Variation
# ==============================================================================
#
# Purpose: Measure how local the comparisons behind the hedonic estimates are,
#          and how much identifying variation in spill frequency remains, under
#          district, MSOA and LSOA fixed effects.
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
#   - output/tables/hedonic_spatial_fes.tex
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
  "data.table",
  "dplyr",
  "fixest",
  "here",
  "matrixStats",
  "tibble"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(dplyr)
  library(fixest)
})

source(here::here("scripts", "R", "09_analysis", "utils_exposure_sample.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  radii = c(250L, 500L, 1000L),
  locations = c(District = "lad", MSOA = "msoa", LSOA = "lsoa"),
  # Descriptive flag for limited local comparisons; never filters the sample.
  low_count = 10L,
  markets = list(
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
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

# Load property characteristics and locations.
read_market <- function(spec) {
  variables <- c(
    spec$key, spec$price, "month_id", "lsoa", "msoa",
    "easting", "northing", spec$controls
  )
  arrow::read_parquet(spec$property_path, col_select = all_of(variables))
}

# Join radius exposure and drop lsoa + lad^year singletons once so District,
# MSOA, and LSOA rows share the exact same estimation sample.
common_sample <- function(properties, market, spec, radius_m) {
  d <- build_radius_sample(
    market = tolower(market),
    radius_m = radius_m,
    window = "prior",
    exposure_path = spec$exposure_dir,
    transactions = properties,
    exposure_columns = c(
      count = "spill_count_weekly_avg", hours = "spill_hrs_weekly_avg"
    ),
    required = c("msoa", "easting", "northing"),
    price_policy = "positive",
    spatial_policy = "any_overflow",
    # Require non-missing hours too to match hedonic_continuous_prior.R.
    exposure_policy = "count_and_hours_observed",
    calendar = "month"
  ) |>
    select(-spill_hrs_weekly_avg, -log_price, -all_of(spec$price))

  sample_fit <- feols(
    spill_count_weekly_avg ~ 1 | lsoa + lad^year,
    data = d,
    vcov = "iid",
    notes = FALSE
  )
  common <- d[obs(sample_fit), ]
  log_sample_step(
    tolower(market), radius_m, "prior", "lsoa and lad^year singletons removed",
    nrow(d), nrow(common)
  )
  common
}


# ==============================================================================
# 3. Within-Location Distances and Identifying Variation
# ==============================================================================

# Each sale or listing counts separately, even at an identical coordinate; only
# the focal record is excluded. Reuse medians for identical coordinates and
# batch large districts to bound memory.
transaction_distances <- function(x, y) {
  n <- length(x)
  # Coordinates arrive sorted within each location.
  first <- which(c(TRUE, diff(x) != 0 | diff(y) != 0))
  batch_size <- max(1L, 1000000L %/% n)
  medians <- numeric(length(first))

  for (start in seq.int(1L, length(first), by = batch_size)) {
    j <- start:min(start + batch_size - 1L, length(first))
    i <- first[j]
    distances <- sqrt(outer(x, x[i], "-")^2 + outer(y, y[i], "-")^2)
    distances[cbind(i, seq_along(i))] <- NA_real_
    medians[j] <- matrixStats::colMedians(
      distances,
      na.rm = TRUE,
      useNames = FALSE
    )
  }

  rep(medians, diff(c(first, n + 1L)))
}

# Residualise spill frequency under one location-FE specification and summarise
# within-location distances, identifying variation, and concentration.
location_summary <- function(d, market, spec, radius_m, location) {
  cat(sprintf("  %s / %d m / %s\n", market, radius_m, location))
  unit <- CONFIG$locations[[location]]
  # District x year already absorbs district effects.
  fes <- c(if (unit != "lad") unit, "lad^year")
  formula <- stats::as.formula(paste(
    "spill_count_weekly_avg ~",
    paste(spec$controls, collapse = " + "),
    "|",
    paste(fes, collapse = " + ")
  ))
  # Singletons were already removed in common_sample(); hold N fixed across FEs.
  model <- feols(
    formula,
    data = d,
    vcov = "iid",
    fixef.rm = "none",
    notes = FALSE
  )

  # Every transaction contributes its own squared residual, including repeats.
  records <- data.table::data.table(
    location_id = d[[unit]],
    x = as.double(d$easting),
    y = as.double(d$northing),
    sq = stats::resid(model)^2
  )
  data.table::setorder(records, location_id, x, y)
  distances <- records[
    ,
    .(distance = transaction_distances(x, y)),
    by = location_id
  ]$distance
  locations <- records[, .(count = .N, sq = sum(sq)), by = location_id]

  total_ss <- sum(records$sq)
  n80 <- sum(cumsum(sort(records$sq, decreasing = TRUE)) < 0.8 * total_ss) + 1L

  low_count <- locations$count < CONFIG$low_count
  tibble::tibble(
    market = market,
    radius = radius_m,
    location = location,
    transactions = nrow(d),
    locations_n = nrow(locations),
    distance_m = stats::median(distances),
    median_transactions = stats::median(locations$count),
    ss = total_ss,
    n80 = n80,
    share80 = n80 / nrow(d),
    small_locations = mean(low_count),
    small_share = sum(locations$sq[low_count]) / total_ss
  )
}

# Run all radii and location-FE specifications for one market, expressing each
# specification's identifying variation relative to district FEs.
analyse_market <- function(market, spec) {
  cat("Loading", market, "...\n")
  properties <- read_market(spec)
  bind_rows(lapply(CONFIG$radii, function(radius_m) {
    d <- common_sample(properties, market, spec, radius_m)
    result <- bind_rows(lapply(names(CONFIG$locations), function(location) {
      location_summary(d, market, spec, radius_m, location)
    }))
    mutate(result, remaining = ss / first(ss[location == "District"]))
  }))
}


# ==============================================================================
# 4. Table Export
# ==============================================================================

format_number <- function(x) {
  format(x, big.mark = ",", scientific = FALSE, trim = TRUE)
}

format_share <- function(x) {
  ifelse(x > 0 & x < 0.0005, "$<\\!0.1$", sprintf("%.1f", x * 100))
}

panel_rows <- function(panel) {
  groups <- lapply(CONFIG$radii, function(r) {
    z <- filter(panel, radius == r)
    # Format each median separately so a .5 value does not pad integers to .0.
    medians <- vapply(z$median_transactions, format_number, character(1L))
    rows <- paste(
      c(format_number(r), rep("", nrow(z) - 1L)),
      z$location,
      format_number(round(z$distance_m)),
      medians,
      format_share(z$small_locations),
      format_share(z$remaining),
      format_share(z$small_share),
      format_number(z$n80),
      paste0("(", format_share(z$share80), "\\%) \\\\"),
      sep = " & "
    )
    space <- if (r == CONFIG$radii[1L]) "0.32" else "0.75"
    c(paste0("\\addlinespace[", space, "em]"), rows)
  })
  unlist(groups, use.names = FALSE)
}

render_table <- function(panel) {
  heading <- r"---(% Generated by hedonic_spatial_fes.R. Requires booktabs and setspace.
\begin{table}[H]
\centering
\caption{Local comparisons and identifying variation in the hedonic regressions}
\label{tab:hedonic_spatial_fes}
\begingroup
\setstretch{1}
\setlength{\tabcolsep}{2pt}
\renewcommand{\arraystretch}{1.14}
\fontsize{11}{13.5}\selectfont
\begin{tabular*}{\linewidth}{@{\extracolsep{\fill}}rlrrrrrr@{\hspace{.4em}}r@{}}
\toprule
& & \multicolumn{3}{c}{\textbf{Local comparisons}} & \multicolumn{4}{c}{\textbf{Identifying variation}} \\
\cmidrule(lr){3-5}\cmidrule(l){6-9}
\footnotesize\shortstack[r]{Exposure\\radius\\(m)} &
\footnotesize\shortstack[l]{Location\\FEs} &
\footnotesize\shortstack[r]{Median\\within-location\\distance (m)} &
\footnotesize\shortstack[r]{Transactions\\per location\\(median)} &
\footnotesize\shortstack[r]{Locations\\with $<\!CUTOFF$\\transactions\\(\%)} &
\footnotesize\shortstack[r]{Relative to\\district FEs\\(\%)} &
\footnotesize\shortstack[r]{From locations\\with $<\!CUTOFF$\\transactions\\(\%)} &
\multicolumn{2}{c@{}}{\footnotesize\shortstack{Transactions\\accounting for\\80\% of variation\\No. (\%)}} \\
\midrule
\multicolumn{9}{@{}l}{\textbf{Panel A.\quad Sales}\enspace (2021--2024)} \\)---"

  second_panel <- r"---(\addlinespace[0.35em]\midrule
\multicolumn{9}{@{}l}{\textbf{Panel B.\quad Rentals}\enspace (2021--2023)} \\)---"

  notes <- r"---(\bottomrule
\end{tabular*}
\par\smallskip
\begin{minipage}{\linewidth}
\fontsize{10}{12.2}\selectfont
\textbf{Notes:} A location is a district, MSOA or LSOA, depending on the fixed effects (FEs) used. Within each market and exposure radius, the sample is held fixed across location FEs: properties with at least one overflow within the stated radius, complete spill records from January 2021 to the transaction date, non-missing property characteristics, and LSOA and district $\times$ year singletons removed. Each sale or rental listing counts as one transaction. For each transaction, we calculate the median straight-line distance to all other transactions in the same location. We report the median across transactions.
\par\smallskip
Identifying variation is the sum of squared residuals from regressing historical spill frequency on property characteristics, location FEs and district $\times$ year FEs. For the last column, we rank transactions by squared residual, from largest to smallest.
\end{minipage}
\endgroup
\end{table})---"

  c(
    gsub("CUTOFF", as.character(CONFIG$low_count), heading, fixed = TRUE),
    panel_rows(filter(panel, market == "Sales")),
    second_panel,
    panel_rows(filter(panel, market == "Rentals")),
    notes
  )
}


# ==============================================================================
# 5. Execution
# ==============================================================================

main <- function(output_dir = here::here("output", "tables")) {
  results <- bind_rows(Map(analyse_market, names(CONFIG$markets), CONFIG$markets))
  cat("\nSummary:\n")
  print(results, n = nrow(results), width = Inf)
  dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)
  output_path <- file.path(output_dir, "hedonic_spatial_fes.tex")
  writeLines(render_table(results), output_path)
  cat("LaTeX table exported to:", output_path, "\n")
  invisible(results)
}

if (sys.nframe() == 0L) {
  main()
}
