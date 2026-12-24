# ==============================================================================
# Lagged Public-Attention Results (Extensive-Margin Slide Figure)
# ==============================================================================
#
# Purpose: Show how the effect of public attention on the near-far price and
#          rent gaps varies with the lag of attention.
#
# Author: Jacopo Olivieri
# Date: 2026-08-22
#
# Inputs:
#   - output/tables/did_news_lagged_sales_effect_sizes.csv
#     (written by summarise_lagged_attention_sales.R, which must run first)
#
# Outputs:
#   - output/figures/lagged_attention_extensive_response_slides.pdf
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

REQUIRED_PACKAGES <- c("dplyr", "ggplot2", "here", "showtext", "sysfonts")
check_required_packages(REQUIRED_PACKAGES)


# ==============================================================================
# 1. Configuration
# ==============================================================================

INPUT_PATH <- here::here(
  "output", "tables", "did_news_lagged_sales_effect_sizes.csv"
)
OUTPUT_PATH <- here::here(
  "output", "figures", "lagged_attention_extensive_response_slides.pdf"
)

LAGS <- c(0L, 1L, 2L, 4L)
MARKET_COLOURS <- c(sales = "#B63679FF", rentals = "#21908CFF")
FONT_FAMILY <- "libertinus"

# The deck includes this figure at 0.80\linewidth (about 11.7 cm at
# aspectratio=169 with 7mm margins). Export at that size so the text is shown
# 1:1 rather than shrunk by LaTeX.
FIGURE_WIDTH_IN <- 4.6
FIGURE_HEIGHT_IN <- 2.4


# ==============================================================================
# 2. Font
# ==============================================================================

register_libertinus <- function() {
  font_dir <- path.expand("~/Library/Fonts")
  font_files <- c(
    regular = file.path(font_dir, "LibertinusSerif-Regular.ttf"),
    bold = file.path(font_dir, "LibertinusSerif-Bold.ttf"),
    italic = file.path(font_dir, "LibertinusSerif-Italic.ttf"),
    bolditalic = file.path(font_dir, "LibertinusSerif-BoldItalic.ttf")
  )

  do.call(
    sysfonts::font_add,
    c(list(family = FONT_FAMILY), as.list(font_files))
  )
  showtext::showtext_auto()
  showtext::showtext_opts(dpi = 300)
}


# ==============================================================================
# 3. Data Preparation
# ==============================================================================

load_figure_data <- function() {
  utils::read.csv(INPUT_PATH, stringsAsFactors = FALSE) |>
    dplyr::filter(.data$margin == "extensive") |>
    dplyr::mutate(
      estimate_100 = 100 * .data$estimate,
      conf_low_100 = 100 * .data$conf_low,
      conf_high_100 = 100 * .data$conf_high,
      market = factor(
        .data$market,
        levels = c("sales", "rentals"),
        labels = c("Sales", "Rentals")
      )
    ) |>
    dplyr::arrange(.data$measure, .data$market, .data$lag)
}


# ==============================================================================
# 4. Figure
# ==============================================================================

theme_lagged_attention_slides <- function() {
  ggplot2::theme_minimal(base_family = FONT_FAMILY, base_size = 10) +
    ggplot2::theme(
      text = ggplot2::element_text(family = FONT_FAMILY),
      axis.title = ggplot2::element_text(face = "bold", size = 10),
      axis.text = ggplot2::element_text(size = 9),
      panel.spacing.x = grid::unit(12, "pt"),
      panel.spacing.y = grid::unit(9, "pt"),
      panel.grid.minor = ggplot2::element_blank(),
      panel.grid.major.x = ggplot2::element_line(colour = "grey95"),
      panel.grid.major.y = ggplot2::element_line(colour = "grey92"),
      panel.background = ggplot2::element_rect(fill = "white", colour = NA),
      plot.background = ggplot2::element_rect(fill = "white", colour = NA),
      strip.text.x = ggplot2::element_text(
        face = "bold", size = 10, margin = ggplot2::margin(b = 3, unit = "pt")
      ),
      strip.text.y = ggplot2::element_text(face = "bold", size = 9.5),
      strip.background = ggplot2::element_blank(),
      legend.position = "none",
      plot.margin = ggplot2::margin(t = 2, r = 4, b = 1, l = 2, unit = "pt")
    )
}

MEASURE_LABELS <- c(
  post = "Post-attention indicator\nNear \u00d7 Post(t \u2212 L)",
  articles = "Cumulative media coverage\nNear \u00d7 log articles(t \u2212 L)"
)

# Row scales are free but shared across columns, so each market's zero line sits
# at the same height in both columns.
build_figure <- function(data) {
  plot_data <- data |>
    dplyr::mutate(
      measure = factor(
        .data$measure,
        levels = names(MEASURE_LABELS),
        labels = MEASURE_LABELS
      )
    )

  ggplot2::ggplot(
    plot_data,
    ggplot2::aes(
      x = .data$lag,
      y = .data$estimate_100,
      colour = .data$market,
      group = .data$market
    )
  ) +
    ggplot2::geom_hline(
      yintercept = 0, colour = "grey40", linewidth = 0.45
    ) +
    ggplot2::geom_line(linewidth = 0.55) +
    ggplot2::geom_errorbar(
      ggplot2::aes(ymin = .data$conf_low_100, ymax = .data$conf_high_100),
      width = 0.15,
      linewidth = 0.45
    ) +
    ggplot2::geom_point(size = 1.8) +
    ggplot2::facet_grid(
      rows = ggplot2::vars(.data$market),
      cols = ggplot2::vars(.data$measure),
      scales = "free_y"
    ) +
    ggplot2::scale_x_continuous(
      breaks = LAGS,
      expand = ggplot2::expansion(mult = c(0.06, 0.06))
    ) +
    ggplot2::scale_y_continuous(expand = ggplot2::expansion(mult = 0.1)) +
    ggplot2::scale_colour_manual(
      values = c(
        Sales = MARKET_COLOURS[["sales"]],
        Rentals = MARKET_COLOURS[["rentals"]]
      ),
      drop = FALSE
    ) +
    ggplot2::labs(x = "Response lag (quarters)", y = "Coefficient \u00d7 100") +
    theme_lagged_attention_slides()
}

save_figure <- function(figure) {
  dir.create(dirname(OUTPUT_PATH), recursive = TRUE, showWarnings = FALSE)
  grDevices::cairo_pdf(
    OUTPUT_PATH, width = FIGURE_WIDTH_IN, height = FIGURE_HEIGHT_IN
  )
  print(figure)
  grDevices::dev.off()
  cat("Slide figure exported to: ", OUTPUT_PATH, "\n", sep = "")
}


# ==============================================================================
# 5. Execution
# ==============================================================================

main <- function() {
  register_libertinus()
  figure <- build_figure(load_figure_data())
  save_figure(figure)
  invisible(figure)
}

if (sys.nframe() == 0L) {
  main()
}
