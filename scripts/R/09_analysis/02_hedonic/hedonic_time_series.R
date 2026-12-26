# ==============================================================================
# Hedonic Time Series: Quarterly Trends in Spill Frequency and Property Values
# ==============================================================================
#
# Purpose: Show how historical spill frequency and property values near
#          overflows have moved since 2021 Q1.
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
#   - output/figures/hedonic_time_series.pdf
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
  "ggplot2",
  "here",
  "tibble",
  "tidyr"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(dplyr)
  library(ggplot2)
})

source(here::here("scripts", "R", "09_analysis", "utils_exposure_sample.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  radii = c(250L, 500L, 1000L),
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
# 2. Data Preparation and Estimation
# ==============================================================================

# Load property attributes; include lsoa because the sample requires it, as in
# hedonic_continuous_prior.R.
read_market <- function(spec) {
  columns <- c(
    spec$key, spec$price, "qtr_id", "lsoa", "msoa",
    "latitude", "longitude", "easting", "northing", spec$controls
  )
  arrow::read_parquet(spec$property_path, col_select = all_of(columns))
}

# Estimate quarterly changes since 2021 Q1 in spill frequency (% of fitted
# 2021 Q1 baseline) and property values (% via expm1) for one radius.
quarterly_changes <- function(properties, market, spec, radius_m) {
  d <- build_radius_sample(
    market = tolower(market),
    radius_m = radius_m,
    window = "prior",
    exposure_path = spec$exposure_dir,
    transactions = properties,
    exposure_columns = c(
      count = "spill_count_weekly_avg", hours = "spill_hrs_weekly_avg"
    ),
    required = "qtr_id",
    price_policy = "positive",
    spatial_policy = "any_overflow",
    # Require non-missing hours too to match hedonic_continuous_prior.R.
    exposure_policy = "count_and_hours_observed"
  ) |>
    select(-spill_hrs_weekly_avg, -lsoa, -all_of(spec$price))

  # Estimate each time path separately without conditioning one on the other.
  model <- stats::as.formula(paste(
    "c(spill_count_weekly_avg, log_price) ~",
    paste(spec$controls, collapse = " + "),
    "| qtr_id + msoa"
  ))
  fits <- fixest::feols(model, d, vcov = "iid", notes = FALSE)
  rows <- fixest::obs(fits[[1L]])
  transaction_quarter <- d$qtr_id[rows]
  periods <- seq_len(max(transaction_quarter))

  changes <- function(fit) {
    effects <- fixest::fixef(fit)$qtr_id[as.character(periods)]
    unname(effects - effects[1L])
  }
  spills <- changes(fits[[1L]])
  values <- changes(fits[[2L]])

  # Average the counterfactual 2021 Q1 spill level over the full sample mix so
  # level spill changes are on a % scale comparable to expm1(values).
  baseline <- mean(
    d$spill_count_weekly_avg[rows] - spills[match(transaction_quarter, periods)]
  )

  tibble::tibble(
    radius = radius_m,
    quarter = periods,
    spill_change = 100 * spills / baseline,
    value_change = 100 * expm1(values)
  )
}

# Load one market's property records and compute quarterly series for all radii.
market_series <- function(market, spec) {
  cat("Loading", market, "...\n")
  properties <- read_market(spec)
  bind_rows(lapply(CONFIG$radii, function(r) {
    cat(sprintf("  %s / %d m\n", market, r))
    quarterly_changes(properties, market, spec, r)
  })) |>
    mutate(market = market)
}


# ==============================================================================
# 3. Figure
# ==============================================================================

plot_series <- function(series) {
  labels <- c(
    spill_change = "Historical spill frequency",
    value_change = "Property values"
  )
  lines <- series |>
    mutate(
      market = factor(market, levels = names(CONFIG$markets)),
      radius = factor(
        radius,
        levels = CONFIG$radii,
        labels = c("250 m", "500 m", "1 km")
      )
    ) |>
    tidyr::pivot_longer(
      c(value_change, spill_change),
      names_to = "series",
      values_to = "change"
    )

  ggplot(lines, aes(quarter, change, colour = series, shape = series)) +
    facet_grid(radius ~ market, scales = "free_x", space = "free_x") +
    geom_hline(yintercept = 0, linewidth = 0.35, colour = "grey55") +
    geom_line(linewidth = 0.58) +
    geom_point(size = 1.55) +
    scale_colour_manual(
      values = c(spill_change = "#21908C", value_change = "#B63679"),
      labels = labels
    ) +
    scale_shape_manual(
      values = c(spill_change = 16, value_change = 17),
      labels = labels
    ) +
    # Centre year labels across four quarters (2.5, 6.5, ...) and draw minor
    # gridlines at year boundaries (4.5, 8.5, ...), excluding the right edge.
    scale_x_continuous(
      breaks = function(limits) seq(2.5, limits[2L], by = 4),
      labels = function(x) 2021 + (x - 2.5) / 4,
      minor_breaks = function(limits) seq(4.5, limits[2L] - 0.5, by = 4),
      expand = expansion(add = 0.5)
    ) +
    scale_y_continuous(
      breaks = function(limits) {
        seq(floor(limits[1L] / 20) * 20, ceiling(limits[2L] / 20) * 20, by = 20)
      },
      expand = expansion(add = 5)
    ) +
    labs(
      x = NULL,
      y = "Change since 2021 Q1 (%)",
      colour = NULL,
      shape = NULL
    ) +
    theme_minimal(base_family = "Libertinus Serif", base_size = 11) +
    theme(
      panel.grid.major.x = element_blank(),
      panel.grid.minor.y = element_blank(),
      panel.grid.minor.x = element_line(colour = "grey90", linewidth = 0.3),
      panel.grid.major.y = element_line(colour = "grey88", linewidth = 0.3),
      panel.spacing = grid::unit(11, "pt"),
      strip.text = element_text(face = "bold", size = 11),
      strip.text.y = element_text(angle = 0),
      axis.text = element_text(colour = "grey20", size = 9.5),
      legend.position = "top",
      legend.margin = margin(0, 0, 5, 0),
      legend.text = element_text(size = 10.5)
    )
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function(output_dir = here::here("output", "figures")) {
  series <- bind_rows(Map(market_series, names(CONFIG$markets), CONFIG$markets))
  dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)
  output_path <- file.path(output_dir, "hedonic_time_series.pdf")
  ggsave(
    output_path,
    plot_series(series),
    device = grDevices::cairo_pdf,
    width = 15.5,
    height = 16,
    units = "cm",
    bg = "white"
  )
  cat("Figure exported to:", output_path, "\n")
  invisible(series)
}

if (sys.nframe() == 0L) {
  main()
}
