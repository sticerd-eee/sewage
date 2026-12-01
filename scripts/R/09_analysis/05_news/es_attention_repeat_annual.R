# ==============================================================================
# Annual Repeat-Property Event Studies of the Near-Far Price Gap
# ==============================================================================
#
# Purpose: Estimate the Annual Near-Far Price Profile: the price gap, by
#          calendar year, between repeat-observed properties near to and far
#          from the nearest sewage overflow (0-500m vs 1000-2000m). The model
#          is
#            log p_it = sum_{y != 2019} b_y Near_i x 1[year_t = y]
#                       + property FE + year-month FE + MSOA x year FE,
#          and the type robustness fits add type x year fixed effects. 2019 is
#          the Price-Profile Reference Year. The profile is descriptive and
#          does not assign the gap to a single intervention. Samples are
#          full-history sales (1995-2024), common-property recent sales
#          (2014-2024) and rentals (2014-2023). Effects are shown as
#          100 * (exp(b) - 1) with 95% pointwise intervals from Conley
#          standard errors (1 km cutoff) and t critical values.
#
# Author: Jacopo Olivieri
# Date: 2026-12-01
#
# Inputs:
#   - scripts/R/09_analysis/05_news/attention_repeat_sample_utils.R
#     (and the data/processed inputs of did_attention_repeat_extensive.R)
#
# Outputs:
#   - output/tables/es_attention_repeat_annual.csv
#       Read by es_attention_repeat_variation.R
#   - output/figures/event_study_recent.pdf
#       Frame pa-event-recent (slides/meetings/261022_meeting.tex)
#   - output/figures/event_study_sales_full.pdf
#       Frame pa-event-full (slides/meetings/261022_meeting.tex)
#   - output/figures/event_study_sales_type_robustness.pdf
#       Frame pa-event-types (slides/meetings/261022_meeting.tex)
#   - output/figures/event_study_rentals_type_robustness.pdf
#       Frame app-pa-event-types-rentals (slides/meetings/261022_meeting.tex)
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.",
       call. = FALSE)
}
source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
REQUIRED_PACKAGES <- c("arrow", "data.table", "dplyr", "fixest", "ggplot2", "here",
                       "showtext", "sysfonts")
check_required_packages(REQUIRED_PACKAGES)
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news",
                  "attention_repeat_sample_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  table_path = here::here("output", "tables", "es_attention_repeat_annual.csv"),
  figure_dir = here::here("output", "figures"),
  # 2019 is the year before the Environment Agency first made the EDM
  # dataset available.
  reference_year = 2019L,
  confidence = 0.95,
  models = list(
    sales_full_baseline = list(sample = "sales_full", fixed_effects = "baseline"),
    sales_full_type_year = list(sample = "sales_full", fixed_effects = "type_year"),
    sales_recent_baseline = list(sample = "sales_recent", fixed_effects = "baseline"),
    rentals_baseline = list(sample = "rentals", fixed_effects = "baseline"),
    rentals_type_year = list(sample = "rentals", fixed_effects = "type_year")
  ),
  figure_width = 14,  # cm
  figure_height = 5.6,  # cm
  font_family = "libertinus",
  market_colours = c(Sales = "#B63679", Rentals = "#21908C"),
  spec_labels = c(baseline = "Baseline", type_year = "Type × year FE"),
  type_year_colour = "#E69F00",
  # Horizontal offsets that separate the two series in the robustness figures.
  spec_offsets = c(baseline = -0.10, type_year = 0.10)
)


# ==============================================================================
# 2. Estimation
# ==============================================================================

# The sample is already pruned, so the fit must keep every row.
fit_annual_event_study <- function(data, fixed_effects) {
  formula <- stats::as.formula(paste0(
    "log_price ~ i(year, near_bin, ref = ", CONFIG$reference_year, ") | ",
    ATTENTION_REPEAT_FIXED_EFFECTS[[fixed_effects]]
  ))
  model <- fixest::feols(formula, data = data, vcov = spatial_vcov(), mem.clean = TRUE)
  stopifnot(stats::nobs(model) == nrow(data), all(model$iterations < model$fixef.iter))
  model
}

# Annual coefficients with the reference year as a zero row. Intervals use the
# t distribution with the model's residual degrees of freedom.
summarise_event_study <- function(model, data, model_id) {
  spec <- CONFIG$models[[model_id]]
  years <- sort(unique(data$year))
  terms <- paste0("year::", years, ":near_bin")
  reference <- years == CONFIG$reference_year
  estimate <- ifelse(reference, 0, stats::coef(model)[terms])
  std_error <- ifelse(reference, 0, fixest::se(model)[terms])
  df_k <- attr(stats::vcov(model, vcov = "iid", attr = TRUE), "df.K")
  critical <- stats::qt(1 - (1 - CONFIG$confidence) / 2, stats::nobs(model) - df_k)
  result <- data.table::data.table(
    model = model_id, sample = spec$sample, fixed_effects = spec$fixed_effects,
    year = years, estimate = estimate, std_error = std_error,
    percent = 100 * expm1(estimate),
    ci_low = 100 * expm1(estimate - critical * std_error),
    ci_high = 100 * expm1(estimate + critical * std_error),
    nobs = stats::nobs(model), properties = data.table::uniqueN(data$repeat_id),
    reference = reference
  )
  stopifnot(all(is.finite(as.matrix(result[, .(estimate, std_error, ci_low, ci_high)]))))
  result
}

estimate_models <- function(samples) {
  results <- lapply(names(CONFIG$models), function(model_id) {
    spec <- CONFIG$models[[model_id]]
    cat(sprintf("Fitting %s\n", model_id))
    model <- fit_annual_event_study(samples[[spec$sample]], spec$fixed_effects)
    result <- summarise_event_study(model, samples[[spec$sample]], model_id)
    rm(model)
    gc()
    result
  })
  data.table::rbindlist(results)
}


# ==============================================================================
# 3. Figures
# ==============================================================================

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

legend_theme <- function() {
  ggplot2::theme(
    legend.position = "bottom", legend.title = ggplot2::element_blank(),
    legend.text = ggplot2::element_text(size = 8),
    legend.key.width = grid::unit(12, "pt"),
    legend.margin = ggplot2::margin(t = 0, b = 0),
    legend.box.spacing = grid::unit(1, "pt")
  )
}

base_plot <- function(data, recent = FALSE) {
  breaks <- if (recent) seq(2014, 2024, 2) else c(seq(1995, 2020, 5), 2024)
  ggplot2::ggplot(data, ggplot2::aes(year, percent)) +
    ggplot2::geom_hline(yintercept = 0, colour = "gray40", linewidth = 0.3) +
    ggplot2::geom_vline(xintercept = CONFIG$reference_year, colour = "gray65",
                        linetype = "dotted", linewidth = 0.3) +
    ggplot2::scale_x_continuous(breaks = breaks, minor_breaks = NULL,
                                expand = ggplot2::expansion(mult = 0.025)) +
    ggplot2::labs(x = NULL, y = "Near–far price gap (%)\nrelative to 2019")
}

save_figure <- function(plot, path, width, height) {
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  ggplot2::ggsave(path, plot, width = width, height = height, units = "cm",
                  device = grDevices::cairo_pdf, bg = "white")
  cat(sprintf("Event-study plot exported to: %s\n", path))
}

plot_recent <- function(results) {
  data <- results |>
    dplyr::filter(model %in% c("sales_recent_baseline", "rentals_baseline")) |>
    dplyr::mutate(market = factor(ifelse(sample == "rentals", "Rentals", "Sales"),
                                  levels = c("Sales", "Rentals")))
  base_plot(data, recent = TRUE) +
    ggplot2::geom_line(ggplot2::aes(colour = market), linewidth = 0.35) +
    ggplot2::geom_errorbar(data = dplyr::filter(data, !reference),
                           ggplot2::aes(ymin = ci_low, ymax = ci_high, colour = market),
                           width = 0.14, linewidth = 0.35) +
    ggplot2::geom_point(ggplot2::aes(colour = market, shape = reference),
                        size = 1.6, stroke = 0.5) +
    ggplot2::scale_colour_manual(values = CONFIG$market_colours, guide = "none") +
    ggplot2::scale_shape_manual(values = c("FALSE" = 16, "TRUE" = 1), guide = "none") +
    ggplot2::facet_wrap(~market, nrow = 1)
}

plot_sales_full <- function(results) {
  data <- dplyr::filter(results, model == "sales_full_baseline")
  colour <- unname(CONFIG$market_colours["Sales"])
  base_plot(data) +
    ggplot2::geom_line(colour = colour, linewidth = 0.4) +
    ggplot2::geom_errorbar(data = dplyr::filter(data, !reference),
                           ggplot2::aes(ymin = ci_low, ymax = ci_high),
                           colour = colour, width = 0.18, linewidth = 0.35) +
    ggplot2::geom_point(ggplot2::aes(shape = reference), colour = colour,
                        size = 1.6, stroke = 0.5) +
    ggplot2::scale_shape_manual(values = c("FALSE" = 16, "TRUE" = 1), guide = "none")
}

plot_type_robustness <- function(results, sample_id, market) {
  data <- results |>
    dplyr::filter(sample == sample_id) |>
    dplyr::mutate(
      spec = factor(fixed_effects, levels = names(CONFIG$spec_labels),
                    labels = CONFIG$spec_labels),
      plot_year = year + CONFIG$spec_offsets[fixed_effects]
    )
  colours <- c(unname(CONFIG$market_colours[market]), CONFIG$type_year_colour)
  base_plot(data, recent = market == "Rentals") +
    ggplot2::geom_line(ggplot2::aes(x = plot_year, colour = spec), linewidth = 0.3, alpha = 0.8) +
    ggplot2::geom_errorbar(data = dplyr::filter(data, !reference),
                           ggplot2::aes(x = plot_year, ymin = ci_low, ymax = ci_high,
                                        colour = spec),
                           width = 0.09, linewidth = 0.28) +
    ggplot2::geom_point(ggplot2::aes(x = plot_year, colour = spec, shape = spec),
                        size = 1.35, stroke = 0.35) +
    ggplot2::scale_colour_manual(values = colours) +
    ggplot2::scale_shape_manual(values = c(16, 17)) +
    ggplot2::guides(colour = ggplot2::guide_legend(nrow = 1, byrow = TRUE),
                    shape = ggplot2::guide_legend(nrow = 1, byrow = TRUE))
}

export_figures <- function(results) {
  add_libertinus_font()
  ggplot2::theme_set(slide_theme() + legend_theme())
  figures <- list(
    event_study_recent = plot_recent(results),
    event_study_sales_full = plot_sales_full(results),
    event_study_sales_type_robustness = plot_type_robustness(results, "sales_full", "Sales"),
    event_study_rentals_type_robustness = plot_type_robustness(results, "rentals", "Rentals")
  )
  for (name in names(figures)) {
    save_figure(figures[[name]], file.path(CONFIG$figure_dir, paste0(name, ".pdf")),
                CONFIG$figure_width, CONFIG$figure_height)
  }
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function() {
  cat("Building repeat-property samples...\n")
  samples <- build_attention_repeat_samples()
  results <- estimate_models(samples)
  rm(samples)
  gc()
  dir.create(dirname(CONFIG$table_path), recursive = TRUE, showWarnings = FALSE)
  data.table::fwrite(results, CONFIG$table_path)
  cat(sprintf("Estimates exported to: %s\n", CONFIG$table_path))
  export_figures(results)
  invisible(results)
}

if (sys.nframe() == 0) {
  main()
}
