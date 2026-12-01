# ==============================================================================
# Across-Property Attention Event Studies by Estimation Window
# ==============================================================================
#
# Purpose: Plot the across-property near-far event studies (0-500m vs
#          1000-2000m) fitted by did_attention_cross_long_window.R. The annual
#          figure shows the price gap by calendar year relative to 2019 on the
#          2014 and 2011 windows. The quarterly figure shows the 2021 windows
#          relative to 2022 Q2, the quarter before the one containing the
#          August 2022 Google Trends peak. Effects are shown as
#          100 * (exp(b) - 1) with 95% intervals from Conley standard errors
#          (1 km cutoff) and normal critical values.
#
# Author: Jacopo Olivieri
# Date: 2026-12-01
#
# Inputs:
#   - output/tables/did_attention_cross_long_window_event_study.csv
#       (written by did_attention_cross_long_window.R, which must run first)
#
# Outputs:
#   - output/figures/event_study_cross_long_run.pdf
#       Frame pa-event-cross-annual (slides/meetings/261022_meeting.tex)
#   - output/figures/event_study_cross_sectional.pdf
#       Frame pa-event-cross-quarterly (slides/meetings/261022_meeting.tex)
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
  "data.table",
  "ggplot2",
  "here",
  "showtext",
  "sysfonts"
)

check_required_packages(REQUIRED_PACKAGES)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  input_path = here::here(
    "output", "tables", "did_attention_cross_long_window_event_study.csv"
  ),
  long_run_path = here::here("output", "figures", "event_study_cross_long_run.pdf"),
  quarterly_path = here::here("output", "figures", "event_study_cross_sectional.pdf"),
  font_family = "libertinus",
  # 2019 is the year before the Environment Agency first made the EDM
  # dataset available.
  reference_year = 2019L,
  # Quarters are indexed from the peak quarter, 2022 Q3, so -1 is 2022 Q2.
  reference_quarter = -1L,
  # Peak quarter as year * 4 + (quarter - 1), used only to label the axis.
  peak_quarter_index = 2022L * 4L + 2L,
  market_colours = c(Sales = "#B63679", Rentals = "#21908C"),
  window_colours = c(
    "Sales, 2014–2024" = "#B63679",
    "Sales, 2011–2024" = "#E69F00",
    "Rentals, 2014–2023" = "#21908C"
  ),
  # Horizontal offsets that separate the two overlapping sales windows.
  window_offsets = c(
    "Sales, 2014–2024" = -0.10,
    "Sales, 2011–2024" = 0.10,
    "Rentals, 2014–2023" = 0
  )
)


# ==============================================================================
# 2. Setup
# ==============================================================================

initialise_environment <- function() {
  invisible(lapply(c("data.table", "ggplot2"), function(pkg) {
    suppressPackageStartupMessages(library(pkg, character.only = TRUE))
  }))
}

add_libertinus_font <- function() {
  local_font_files <- path.expand(c(
    regular = "~/Library/Fonts/LibertinusSerif-Regular.ttf",
    bold = "~/Library/Fonts/LibertinusSerif-Bold.ttf",
    italic = "~/Library/Fonts/LibertinusSerif-Italic.ttf",
    bolditalic = "~/Library/Fonts/LibertinusSerif-BoldItalic.ttf"
  ))
  if (all(file.exists(local_font_files))) {
    do.call(sysfonts::font_add, c(list(family = CONFIG$font_family), as.list(local_font_files)))
  } else {
    sysfonts::font_add_google("Libertinus Serif", CONFIG$font_family, db_cache = TRUE)
  }
  showtext::showtext_auto()
  showtext::showtext_opts(dpi = 300)
  invisible(CONFIG$font_family)
}

slide_theme <- function() {
  ggplot2::theme_minimal(base_family = CONFIG$font_family, base_size = 9) +
    ggplot2::theme(
      axis.title = ggplot2::element_text(face = "bold", size = 9),
      axis.text = ggplot2::element_text(size = 8),
      panel.grid.minor = ggplot2::element_blank(),
      panel.grid.major.x = ggplot2::element_blank(),
      panel.grid.major.y = ggplot2::element_line(colour = "gray93", linewidth = 0.25),
      strip.text = ggplot2::element_text(face = "bold", size = 10),
      panel.spacing = grid::unit(10, "pt"),
      plot.background = ggplot2::element_rect(fill = "white", colour = NA),
      plot.margin = ggplot2::margin(3, 5, 2, 3)
    )
}

save_figure <- function(plot, path, width, height) {
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  ggplot2::ggsave(path, plot, width = width, height = height, units = "cm",
                  device = grDevices::cairo_pdf, bg = "white")
  cat(sprintf("Event-study plot exported to: %s\n", path))
}


# ==============================================================================
# 3. Event-Study Estimates
# ==============================================================================

#' Add percentage effects and 95% intervals with normal critical values
add_percent_effects <- function(data) {
  critical <- stats::qnorm(0.975)
  data[, `:=`(
    effect_pct = 100 * expm1(estimate),
    ci_low_pct = 100 * expm1(estimate - critical * std_error),
    ci_high_pct = 100 * expm1(estimate + critical * std_error)
  )]
  data[]
}

market_factor <- function(market) {
  factor(fifelse(market == "sales", "Sales", "Rentals"), levels = c("Sales", "Rentals"))
}

load_event_study <- function() {
  events <- fread(CONFIG$input_path)
  # 15 sales (2021-2024) and 11 rental (2021-2023) quarters, reference omitted.
  stopifnot(events[measure == "event_quarter", .N] == 26L)
  events
}

#' Annual coefficients with the normalised 2019 point added
annual_profile <- function(events) {
  annual <- events[measure == "event_year"]
  reference <- unique(annual[, .(market, start_year, end_year, nobs)])[
    , `:=`(period = CONFIG$reference_year, estimate = 0, std_error = 0)
  ]
  annual <- rbind(annual, reference, fill = TRUE)
  annual[, reference := period == CONFIG$reference_year]
  annual[, year := period]
  setorder(annual, market, start_year, year)
  add_percent_effects(annual)
}


# ==============================================================================
# 4. Figures
# ==============================================================================

plot_long_run <- function(events) {
  annual <- annual_profile(events)
  annual[, `:=`(
    market_label = market_factor(market),
    series = factor(
      fifelse(
        market == "rentals",
        paste0("Rentals, ", start_year, "–", end_year),
        paste0("Sales, ", start_year, "–", end_year)
      ),
      levels = names(CONFIG$window_colours)
    )
  )]
  stopifnot(!anyNA(annual$series))
  annual[, plot_year := year + CONFIG$window_offsets[as.character(series)]]

  p <- ggplot(annual, aes(plot_year, effect_pct, colour = series)) +
    geom_hline(yintercept = 0, colour = "gray40", linewidth = .3) +
    geom_vline(
      xintercept = CONFIG$reference_year,
      colour = "gray65", linetype = "dotted", linewidth = .3
    ) +
    geom_line(linewidth = .3, alpha = .8) +
    geom_errorbar(
      data = annual[reference == FALSE],
      aes(ymin = ci_low_pct, ymax = ci_high_pct),
      width = .12, linewidth = .3
    ) +
    geom_point(aes(shape = reference), size = 1.4, stroke = .45) +
    # Extends the rentals panel to 2024, the last year of the sales panel.
    geom_blank(data = data.table(
      plot_year = 2024, effect_pct = 0, series = "Rentals, 2014–2023",
      market_label = factor("Rentals", levels = c("Sales", "Rentals"))
    )) +
    facet_wrap(~market_label, nrow = 1, scales = "free_x") +
    scale_x_continuous(
      breaks = seq(2012, 2024, 2), minor_breaks = NULL,
      expand = expansion(mult = .03)
    ) +
    scale_colour_manual(values = CONFIG$window_colours) +
    scale_shape_manual(values = c("FALSE" = 16, "TRUE" = 1), guide = "none") +
    labs(x = NULL, y = "Near–far price gap (%)\nrelative to 2019") +
    slide_theme() +
    theme(
      legend.position = "bottom",
      legend.title = element_blank(),
      legend.text = element_text(size = 8),
      legend.margin = margin(t = 0, b = 0)
    )

  save_figure(p, CONFIG$long_run_path, width = 14, height = 6.2)
}

#' 2021 quarterly profile relative to 2022 Q2
plot_quarterly <- function(events) {
  quarterly <- events[measure == "event_quarter"]
  reference <- unique(quarterly[, .(market, start_year, end_year, nobs)])[
    , `:=`(period = CONFIG$reference_quarter, estimate = 0, std_error = 0)
  ]
  quarterly <- add_percent_effects(rbind(quarterly, reference, fill = TRUE))
  quarterly[, `:=`(
    reference = period == CONFIG$reference_quarter,
    panel = factor(
      fifelse(
        market == "sales",
        paste0("Sales, ", start_year, "–", end_year),
        paste0("Rentals, ", start_year, "–", end_year)
      ),
      levels = c("Sales, 2021–2024", "Rentals, 2021–2023")
    )
  )]
  stopifnot(!anyNA(quarterly$panel))

  quarter_breaks <- -6:9
  quarter_labels <- vapply(quarter_breaks, function(event_quarter) {
    period_index <- CONFIG$peak_quarter_index + event_quarter
    quarter <- period_index %% 4L + 1L
    if (quarter %in% c(1L, 3L)) paste0(period_index %/% 4L, " Q", quarter) else ""
  }, character(1))

  panel_colours <- c(
    "Sales, 2021–2024" = CONFIG$market_colours[["Sales"]],
    "Rentals, 2021–2023" = CONFIG$market_colours[["Rentals"]]
  )

  p <- ggplot(quarterly, aes(period, effect_pct)) +
    geom_hline(yintercept = 0, colour = "gray40", linewidth = .3) +
    geom_vline(
      xintercept = CONFIG$reference_quarter,
      colour = "gray65", linetype = "dotted", linewidth = .3
    ) +
    geom_line(aes(colour = panel), linewidth = .35) +
    geom_errorbar(
      data = quarterly[reference == FALSE],
      aes(ymin = ci_low_pct, ymax = ci_high_pct, colour = panel),
      width = .13, linewidth = .35
    ) +
    geom_point(aes(colour = panel, shape = reference), size = 1.6, stroke = .5) +
    facet_wrap(~panel, nrow = 1, scales = "free_x") +
    scale_x_continuous(
      breaks = quarter_breaks, labels = quarter_labels,
      minor_breaks = NULL, expand = expansion(mult = .025)
    ) +
    scale_colour_manual(values = panel_colours, guide = "none") +
    scale_shape_manual(values = c("FALSE" = 16, "TRUE" = 1), guide = "none") +
    labs(x = NULL, y = "Near–far price gap (%)\nvs. pre-peak quarter (2022 Q2)") +
    slide_theme() +
    theme(axis.text.x = element_text(angle = 45, hjust = 1, size = 7))

  save_figure(p, CONFIG$quarterly_path, width = 14, height = 5.6)
}


# ==============================================================================
# 5. Execution
# ==============================================================================

main <- function() {
  initialise_environment()
  add_libertinus_font()

  events <- load_event_study()
  plot_long_run(events)
  plot_quarterly(events)

  cat("\nScript completed successfully.\n")
  invisible(events)
}

if (sys.nframe() == 0) {
  main()
}
