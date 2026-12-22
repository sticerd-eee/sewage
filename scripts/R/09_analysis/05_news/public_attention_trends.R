# ==============================================================================
# Public Attention Trends: News Coverage and Differential Linear Trend
# ==============================================================================
#
# Purpose: Plot national cumulative news coverage and its deviations from a
#          linear trend (2014-2024 sales, 2014-2023 rentals), and compare
#          across-property and within-property 1 km attention estimates with
#          and without a near-specific linear trend.
#
# Author: Jacopo Olivieri
# Date: 2026-12-20
#
# Inputs:
#   - scripts/R/09_analysis/05_news/attention_repeat_sample_utils.R
#   - scripts/R/09_analysis/05_news/did_attention_cross_long_window.R
#
# Outputs:
#   - output/figures/public_attention_coverage.pdf
#   - output/figures/public_attention_trend_sensitivity.pdf
#   - output/figures/public_attention_trends.tex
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
  "ggplot2",
  "here",
  "modelsummary"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(data.table)
  library(fixest)
  library(ggplot2)
})

news_dir <- here::here("scripts", "R", "09_analysis", "05_news")
source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)
source(file.path(news_dir, "attention_repeat_sample_utils.R"), local = TRUE)
source(
  here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"),
  local = TRUE
)

across <- new.env(parent = globalenv())
sys.source(
  file.path(news_dir, "did_attention_cross_long_window.R"),
  envir = across,
  keep.source = FALSE
)


# ==============================================================================
# 1. Configuration
# ==============================================================================

# Far band is fixed at 1-2 km to match across$radius_sample().
NEAR_RADIUS_M <- 1000L

CONFIG <- list(
  windows = across$CONFIG$windows[start_year == ATTENTION_REPEAT_RECENT_START],
  peak_year = across$CONFIG$base_year + (across$CONFIG$peak_qtr_id - 0.5) / 4,
  peak_quarter = attention_repeat_panel_env$date_year_quarter(
    as.Date("2022-08-01")
  ),
  near_max = NEAR_RADIUS_M,
  bands = list(
    near_min = 0L,
    near_max = NEAR_RADIUS_M,
    far_min = 1000L,
    far_max = 2000L
  ),
  market_labels = c(sales = "Sales", rentals = "Rentals"),
  market_colours = c(sales = "#B63679", rentals = "#21908C"),
  spec_colours = c("#21908C", "#B63679")
)


# ==============================================================================
# 2. Coverage Series and Estimation
# ==============================================================================

# Give each transaction quarter equal weight in the descriptive figure.
# The regressions below use individual observations and the full controls.
coverage_series <- function(window, articles) {
  start <- window$start_year
  end <- window$end_year
  q <- articles[, .(
    quarter = across$CONFIG$base_year + (qtr_id - 0.5) / 4,
    coverage = log_articles
  )]
  q <- q[quarter >= start & quarter < end + 1]
  fit <- stats::lm(coverage ~ quarter, data = q)
  q[, `:=`(
    market = window$market,
    fitted = stats::fitted(fit),
    deviation = stats::residuals(fit)
  )]
  q[]
}

fit_trend <- function(d, rhs, fixed_effects, trend) {
  terms <- c(rhs, "exposure", if (trend) "near_trend")
  model <- stats::as.formula(paste(
    "log_price ~",
    paste(terms, collapse = " + "),
    "|",
    fixed_effects
  ))
  fit <- feols(
    model,
    d,
    vcov = spatial_vcov(),
    demeaned = TRUE,
    mem.clean = TRUE,
    notes = FALSE
  )
  stopifnot(is.null(fit$collin.var), all(fit$iterations < fit$fixef.iter))

  # After absorbing the FEs, the reciprocal diagonal of (X'X)^-1 is
  # the residual sum of squares after partialling out the other columns.
  x_demeaned <- as.matrix(fit$X_demeaned)[, names(stats::coef(fit)), drop = FALSE]
  ss <- 1 / solve(crossprod(x_demeaned))["exposure", "exposure"]
  beta <- unname(stats::coef(fit)["exposure"])
  half_width <- stats::qt(0.975, df = degrees_freedom(fit, "t")) *
    unname(se(fit)["exposure"])
  data.table(
    trend = trend,
    n = nobs(fit),
    beta = beta,
    ss = ss,
    lo = beta - half_width,
    hi = beta + half_width
  )
}

estimate_pair <- function(window, design, articles, builder, repeat_inputs) {
  market_id <- window$market
  cat(sprintf("Estimating %s properties, %s\n", design, market_id))
  if (design == "Across") {
    d <- across$build_window_sample(window, builder, articles)
    d <- across$radius_sample(d, CONFIG$near_max)
    d[, exposure := near_bin * log_articles]
    rhs <- c("near_bin", across$CONFIG$controls[[market_id]])
    fixed_effects <- "msoa + lad^qtr_id"
  } else {
    # Reuse the repeat-property pipeline's pruned 2014+ samples for
    # comparability with the repeat-property attention tables.
    panel <- load_attention_repeat_panel(
      market_id,
      comparison = CONFIG$bands,
      allow_adjacent = TRUE,
      attention = repeat_inputs$attention,
      lookup = repeat_inputs$lookup
    )
    d <- if (market_id == "sales") {
      build_recent_sales_sample(panel)
    } else {
      prune_attention_repeat_sample(panel)
    }
    rm(panel)
    d[, `:=`(
      lad = extract_district(lsoa),
      near_trend = near_bin * (year_quarter - CONFIG$peak_quarter) / 4,
      exposure = near_bin * log_cumulative_articles
    )]
    rhs <- NULL
    fixed_effects <- "repeat_id + lad^year_quarter"
  }

  fits <- rbindlist(lapply(c(FALSE, TRUE), function(trend) {
    fit_trend(d, rhs, fixed_effects, trend)
  }))
  stopifnot(uniqueN(fits$n) == 1L)
  fits[, `:=`(
    market = market_id,
    comparison = design,
    retained = 100 * ss[trend] / ss[!trend]
  )]
  fits[]
}

estimate_all <- function(articles) {
  builder <- across$load_sample_builder()
  repeat_inputs <- list(
    attention = attention_repeat_panel_env$load_attention(),
    lookup = attention_repeat_panel_env$load_long_run_lookup(
      attention_repeat_panel_env$CONFIG$lookup
    )
  )
  pairs <- list()
  for (i in seq_len(nrow(CONFIG$windows))) {
    for (design in c("Across", "Within")) {
      pairs[[length(pairs) + 1L]] <- estimate_pair(
        CONFIG$windows[i],
        design,
        articles,
        builder,
        repeat_inputs
      )
      gc(verbose = FALSE)
    }
  }
  rbindlist(pairs)
}


# ==============================================================================
# 3. Figures and LaTeX Notes
# ==============================================================================

# Match the hedonic time-series exhibit at the notes' full text width.
figure_theme <- function() {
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

plot_coverage <- function(series) {
  panels <- c("A. National news coverage", "B. Deviations from linear trend")
  # The observed series is national. Only the fitted trends and deviations
  # depend on the market-specific sample windows.
  observed <- unique(series[, .(quarter, coverage)])
  lines <- rbind(
    observed[, .(quarter, value = coverage, key = "observed", panel = panels[1])],
    series[, .(quarter, value = fitted, key = market, panel = panels[1])],
    series[, .(quarter, value = deviation, key = market, panel = panels[2])]
  )
  periods <- CONFIG$windows[match(names(CONFIG$market_labels), market)]
  labels <- c(
    "Log cumulative articles",
    sprintf("%s (%d\u2013%d)", CONFIG$market_labels, periods$start_year, periods$end_year)
  )
  lines[, key := factor(key, levels = c("observed", names(CONFIG$market_labels)))]
  years <- seq(min(CONFIG$windows$start_year), max(CONFIG$windows$end_year))

  ggplot(lines, aes(quarter, value, colour = key, linetype = key)) +
    facet_wrap(~panel, ncol = 1, scales = "free_y") +
    geom_hline(
      data = data.frame(panel = panels[2], zero = 0),
      aes(yintercept = zero),
      linewidth = 0.35,
      colour = "grey55"
    ) +
    geom_vline(
      xintercept = CONFIG$peak_year,
      colour = "grey40",
      linetype = "dashed",
      linewidth = 0.4
    ) +
    geom_line(linewidth = 0.62) +
    geom_point(data = lines[key == "observed"], size = 1.35, show.legend = FALSE) +
    geom_point(
      data = lines[panel == panels[2] & key == "sales"],
      size = 1.4,
      show.legend = FALSE
    ) +
    geom_point(
      data = lines[panel == panels[2] & key == "rentals"],
      size = 1.65,
      shape = 17,
      show.legend = FALSE
    ) +
    scale_colour_manual(
      values = c("grey25", unname(CONFIG$market_colours[names(CONFIG$market_labels)])),
      labels = labels
    ) +
    scale_linetype_manual(values = c("solid", "solid", "42"), labels = labels) +
    scale_x_continuous(
      breaks = years + 0.5,
      labels = years,
      minor_breaks = seq(min(years) + 1, max(years)),
      expand = expansion(add = 0.15)
    ) +
    labs(x = NULL, y = NULL, colour = NULL, linetype = NULL) +
    figure_theme() +
    theme(
      legend.key.width = grid::unit(23, "pt"),
      panel.spacing = grid::unit(15, "pt")
    )
}

plot_estimates <- function(estimates) {
  d <- copy(estimates)
  d[, market := factor(
    market,
    levels = names(CONFIG$market_labels),
    labels = CONFIG$market_labels
  )]
  d[, comparison := factor(comparison, levels = c("Across", "Within"))]
  d[, specification := factor(
    trend,
    levels = c(FALSE, TRUE),
    labels = c(
      "Without differential linear trend",
      "With differential linear trend"
    )
  )]
  d[, label := sprintf("%s\nproperties\n(%.1f%% retained)", comparison, retained)]
  setorder(d, market, comparison, trend)
  d[, label := factor(label, levels = unique(label))]

  dodge <- position_dodge(width = 0.36)
  ggplot(d, aes(label, beta, colour = specification, shape = specification)) +
    facet_grid(. ~ market, scales = "free_x") +
    geom_hline(yintercept = 0, colour = "grey55", linewidth = 0.35) +
    geom_errorbar(
      aes(ymin = lo, ymax = hi),
      width = 0.14,
      linewidth = 0.52,
      position = dodge
    ) +
    geom_point(size = 2.3, position = dodge) +
    scale_colour_manual(values = CONFIG$spec_colours) +
    scale_shape_manual(values = c(16, 17)) +
    scale_y_continuous(
      breaks = function(limits) {
        seq(floor(limits[1L] * 100), ceiling(limits[2L] * 100)) / 100
      }
    ) +
    labs(
      y = expression("Estimated coefficient on " * Near[i] %*% A[t]),
      x = NULL,
      colour = NULL,
      shape = NULL
    ) +
    figure_theme()
}

render_figure_tex <- function() {
  r"---(% Include with \input{figures/public_attention_trends} in the public attention appendix.
\begin{figure}[H]
    \centering
    \caption{National news coverage by transaction quarter}
    \label{fig:pa-coverage-trend}
    \includegraphics[width=\linewidth]{figures/public_attention_coverage.pdf}
    \par\smallskip
    \begin{minipage}{\linewidth}
        \footnotesize
        \textit{Notes.} Panel A shows the log of the cumulative number of UK news articles on sewage pollution in LexisNexis, counted from March 1989 to the end of the quarter preceding the transaction. We fit a linear trend separately for sales (2014--2024) and rental listings (2014--2023), giving each quarter equal weight. Panel B shows deviations from the respective trends in log points. The vertical dashed lines mark 2022 Q3, when Google search interest in ``sewage spill'' peaked.
    \end{minipage}
\end{figure}

\clearpage

\begin{figure}[H]
    \centering
    \caption{Sensitivity of the public attention estimates to a differential linear trend}
    \label{fig:pa-trend-sensitivity}
    \includegraphics[width=\linewidth]{figures/public_attention_trend_sensitivity.pdf}
    \par\smallskip
    \begin{minipage}{\linewidth}
        \footnotesize
        \textit{Notes.} Each point reports the estimated coefficient on $\mathrm{Near}_i \times A_t$, comparing properties within 1\,km of an overflow to those 1--2\,km away over 2014--2024 (sales) and 2014--2023 (rentals). All specifications include district $\times$ year-quarter FEs; across-property regressions also include MSOA FEs and property controls, while within-property regressions include property FEs. Vertical bars show 95\% confidence intervals based on Conley standard errors with a 1\,km cutoff. Percentages in parentheses give the share of the identifying variation in $\mathrm{Near}_i \times A_t$ that remains when we add the differential linear trend.
    \end{minipage}
\end{figure})---"
}

export_figures <- function(series, estimates, output_dir) {
  dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)
  save_plot <- function(plot, filename, height) {
    ggsave(
      file.path(output_dir, filename),
      plot,
      device = grDevices::cairo_pdf,
      width = 15.5,
      height = height,
      units = "cm",
      bg = "white"
    )
  }
  save_plot(plot_coverage(series), "public_attention_coverage.pdf", 15.8)
  save_plot(plot_estimates(estimates), "public_attention_trend_sensitivity.pdf", 10.8)
  writeLines(render_figure_tex(), file.path(output_dir, "public_attention_trends.tex"))
  cat("Public attention figures and LaTeX notes exported to:", output_dir, "\n")
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function(output_dir = here::here("output", "figures")) {
  articles <- across$build_article_measures()
  series <- rbindlist(lapply(seq_len(nrow(CONFIG$windows)), function(i) {
    coverage_series(CONFIG$windows[i], articles)
  }))
  estimates <- estimate_all(articles)
  export_figures(series, estimates, output_dir)
  invisible(list(series = series, estimates = estimates))
}

if (sys.nframe() == 0L) {
  main()
}
