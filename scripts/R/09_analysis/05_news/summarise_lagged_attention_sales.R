# ==============================================================================
# Summary of Lagged Public-Attention Results
# ==============================================================================
#
# Purpose: Compare how the effect of public attention on property values varies
#          with the lag of attention.
#
# Author: Jacopo Olivieri
# Date: 2026-08-06
#
# Inputs:
#   - output/tables/did_trends_lagged_sales_extensive_effect_sizes.csv
#   - output/tables/did_articles_lagged_sales_extensive_effect_sizes.csv
#   - output/tables/did_trends_lagged_sales_effect_sizes.csv
#   - output/tables/did_articles_lagged_sales_effect_sizes.csv
#
# Outputs:
#   - output/tables/did_news_lagged_sales_effect_sizes.csv
#   - output/figures/did_news_lagged_sales_coefficient_paths.{pdf,png}
#   - output/figures/did_news_lagged_sales_intensive_extension.{pdf,png}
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

REQUIRED_PACKAGES <- c("ggplot2", "here")
check_required_packages(REQUIRED_PACKAGES)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  lags = c(0L, 1L, 2L, 4L),
  component_paths = file.path(here::here("output", "tables"), c(
    "did_trends_lagged_sales_extensive_effect_sizes.csv",
    "did_articles_lagged_sales_extensive_effect_sizes.csv",
    "did_trends_lagged_sales_effect_sizes.csv",
    "did_articles_lagged_sales_effect_sizes.csv"
  )),
  results_path = here::here(
    "output", "tables", "did_news_lagged_sales_effect_sizes.csv"
  ),
  core_figure_stem = here::here(
    "output", "figures", "did_news_lagged_sales_coefficient_paths"
  ),
  intensive_figure_stem = here::here(
    "output", "figures", "did_news_lagged_sales_intensive_extension"
  )
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

read_component <- function(path) {
  utils::read.csv(
    path, stringsAsFactors = FALSE, check.names = FALSE,
    # In the column order of lag_result_row() in news_lag_utils.R.
    colClasses = c(
      "character", "character", "character", "integer", "integer",
      "character", rep("numeric", 5L), "integer"
    )
  )
}

combine_components <- function() {
  out <- do.call(rbind, lapply(CONFIG$component_paths, read_component))
  stopifnot(!anyDuplicated(
    out[c("margin", "market", "measure", "radius", "lag", "sample")]
  ))
  out <- out[order(
    match(out$margin, c("extensive", "intensive")),
    match(out$measure, c("post", "articles")),
    match(out$market, c("sales", "rentals")),
    out$radius, out$lag
  ), ]
  rownames(out) <- NULL
  out
}

core_figure_data <- function(data) {
  out <- data[data$margin == "extensive", ]
  out$outcome_label <- ifelse(
    out$market == "sales",
    "Sales: log transaction price\nNear: 0-1km vs far: 1-2km",
    paste0(
      "Rentals: log weekly asking rent\n",
      "Near: 0-1km vs far: 1-2km (placebo)"
    )
  )
  out$interaction_label <- ifelse(
    out$measure == "post",
    "Binary attention\nNear × post indicator at t - L",
    "Article attention\nNear × log cumulative articles at t - L"
  )
  out$outcome_label <- factor(
    out$outcome_label,
    levels = c(
      "Sales: log transaction price\nNear: 0-1km vs far: 1-2km",
      paste0(
        "Rentals: log weekly asking rent\n",
        "Near: 0-1km vs far: 1-2km (placebo)"
      )
    )
  )
  out$interaction_label <- factor(
    out$interaction_label,
    levels = c(
      "Binary attention\nNear × post indicator at t - L",
      "Article attention\nNear × log cumulative articles at t - L"
    )
  )
  out
}

intensive_figure_data <- function(data) {
  # Intensive-margin rentals have only a lag-0 benchmark, so they have no path.
  out <- data[data$margin == "intensive" & data$market == "sales", ]
  out$series <- factor(
    paste0(out$radius, "m radius"),
    levels = c("250m radius", "500m radius", "1000m radius")
  )
  out$interaction_label <- ifelse(
    out$measure == "post",
    paste0(
      "Binary attention\n",
      "Weekly spill exposure × post indicator at t - L"
    ),
    paste0(
      "Article attention\n",
      "Weekly spill exposure × log cumulative articles at t - L"
    )
  )
  out$interaction_label <- factor(
    out$interaction_label,
    levels = c(
      paste0(
        "Binary attention\n",
        "Weekly spill exposure × post indicator at t - L"
      ),
      paste0(
        "Article attention\n",
        "Weekly spill exposure × log cumulative articles at t - L"
      )
    )
  )
  out
}


# ==============================================================================
# 3. Figures
# ==============================================================================

save_figure <- function(plot, stem, width, height) {
  dir.create(dirname(stem), recursive = TRUE, showWarnings = FALSE)
  for (extension in c("pdf", "png")) {
    path <- paste0(stem, ".", extension)
    ggplot2::ggsave(
      path, plot = plot, width = width, height = height, units = "in",
      dpi = 320, bg = "white"
    )
    cat("Figure exported to: ", path, "\n", sep = "")
  }
}

create_core_coefficient_figure <- function(data) {
  plot_data <- core_figure_data(data)

  ggplot2::ggplot(
    plot_data,
    ggplot2::aes(
      x = .data$lag, y = .data$estimate, colour = .data$market,
      group = .data$market
    )
  ) +
    ggplot2::geom_hline(yintercept = 0, colour = "grey65", linewidth = 0.35) +
    ggplot2::geom_line(linewidth = 0.55) +
    ggplot2::geom_errorbar(
      ggplot2::aes(ymin = .data$conf_low, ymax = .data$conf_high),
      width = 0.18, linewidth = 0.45
    ) +
    ggplot2::geom_point(size = 1.8) +
    ggplot2::facet_grid(
      rows = ggplot2::vars(.data$outcome_label),
      cols = ggplot2::vars(.data$interaction_label),
      scales = "free_y", switch = "y"
    ) +
    ggplot2::scale_x_continuous(breaks = CONFIG$lags) +
    ggplot2::scale_colour_manual(values = c(
      "sales" = "#1b6ca8", "rentals" = "#a4512a"
    ), guide = "none") +
    ggplot2::labs(
      title = paste(
        "Does earlier public attention change the near-far price or rent gap?"
      ),
      subtitle = paste(
        "Each point is the interaction coefficient from a separate regression with MSOA",
        "and year fixed effects."
      ),
      x = "Attention lag, L (quarters)",
      y = "Estimated near × attention coefficient (95% CI)",
      caption = paste(
        "Models include property controls, a linear time trend, and a linear near-far trend; intervals use",
        "Conley standard errors with a 1 km cutoff.",
        "\nSales use 2021 Q1-2024 Q4; rentals end in 2023 Q4."
      )
    ) +
    ggplot2::theme_minimal(base_size = 10) +
    ggplot2::theme(
      panel.grid.minor = ggplot2::element_blank(),
      strip.placement = "outside",
      strip.text = ggplot2::element_text(face = "bold", lineheight = 1.1),
      strip.text.y.left = ggplot2::element_text(angle = 0, hjust = 1),
      plot.caption = ggplot2::element_text(hjust = 0, lineheight = 1.05),
      plot.caption.position = "plot",
      plot.title.position = "plot"
    )
}

create_intensive_coefficient_figure <- function(data) {
  plot_data <- intensive_figure_data(data)

  ggplot2::ggplot(
    plot_data,
    ggplot2::aes(
      x = .data$lag, y = .data$estimate, colour = .data$series,
      group = .data$series
    )
  ) +
    ggplot2::geom_hline(yintercept = 0, colour = "grey65", linewidth = 0.35) +
    ggplot2::geom_line(linewidth = 0.55) +
    ggplot2::geom_errorbar(
      ggplot2::aes(ymin = .data$conf_low, ymax = .data$conf_high),
      width = 0.18, linewidth = 0.45
    ) +
    ggplot2::geom_point(size = 1.8) +
    ggplot2::facet_wrap(
      ggplot2::vars(.data$interaction_label), nrow = 1L, scales = "free_y"
    ) +
    ggplot2::scale_x_continuous(breaks = CONFIG$lags) +
    ggplot2::scale_colour_manual(values = c(
      "250m radius" = "#4477aa", "500m radius" = "#228833",
      "1000m radius" = "#aa3377"
    )) +
    ggplot2::labs(
      title = paste(
        "Does earlier public attention change the spill-intensity price gradient?"
      ),
      subtitle = paste(
        "Outcome: log transaction price. Exposure: weekly average spill count",
        "within the indicated radius. Each point is a separate regression."
      ),
      x = "Attention lag, L (quarters)",
      y = "Estimated spill exposure × attention coefficient (95% CI)",
      colour = "Exposure radius",
      caption = paste(
        "Models include property controls, MSOA fixed effects, and year fixed effects;",
        "intervals use Conley standard errors with a 1 km cutoff.",
        "\nSales use 2021 Q1-2024 Q4."
      )
    ) +
    ggplot2::theme_minimal(base_size = 10) +
    ggplot2::theme(
      legend.position = "bottom",
      panel.grid.minor = ggplot2::element_blank(),
      strip.text = ggplot2::element_text(face = "bold", lineheight = 1.1),
      plot.caption = ggplot2::element_text(hjust = 0, lineheight = 1.05),
      plot.caption.position = "plot",
      plot.title.position = "plot"
    )
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function() {
  results <- combine_components()
  dir.create(dirname(CONFIG$results_path), recursive = TRUE, showWarnings = FALSE)
  utils::write.csv(results, CONFIG$results_path, row.names = FALSE, na = "")
  cat("Combined results exported to: ", CONFIG$results_path, "\n", sep = "")

  save_figure(
    create_core_coefficient_figure(results), CONFIG$core_figure_stem,
    width = 10.5, height = 6.6
  )
  save_figure(
    create_intensive_coefficient_figure(results), CONFIG$intensive_figure_stem,
    width = 10.5, height = 5.5
  )
  invisible(results)
}

if (sys.nframe() == 0L) main()
