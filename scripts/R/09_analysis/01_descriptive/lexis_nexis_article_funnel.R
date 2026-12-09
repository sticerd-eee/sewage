# ==============================================================================
# LexisNexis Article Funnel
# ==============================================================================
#
# Purpose: Count how many sewage-pollution articles survive each geolocation
#          stage — from naming a place to locating an event in England — and
#          plot the article funnel alongside England-located articles by year.
#
# Author: Jacopo Olivieri
# Date: 2026-10-22
# Date Modified: 2026-12-07
#
# Inputs:
#   - data/processed/lexis_nexis/article_coverage_labels.parquet - Override via --labels
#   - <export-dir>/mention_decisions.parquet
#
# Outputs:
#   - output/figures/ln_located_funnel.pdf - Override dir via --output-dir
#   - output/figures/ln_located_years.pdf - Override dir via --output-dir
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.", call. = FALSE)
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "lexis_nexis_runs.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "dplyr",
  "forcats",
  "ggplot2",
  "showtext",
  "sysfonts",
  "tidyr"
)


# ==============================================================================
# 1. Configuration
# ==============================================================================

PLOT_DPI <- 300
ACCENT_COLOUR <- "#B63679"

# Cumulative funnel stages (levels 1-5 matching `furthest` in read_article_stages()).
STAGES <- c(
  "Cover sewage pollution", "Name a place", "Place matched\nto a register",
  "Place accepted as\nevent location", "Event located\nin England"
)

CONFIG <- list(
  labels = here::here("data", "processed", "lexis_nexis", "article_coverage_labels.parquet"),
  export_dir = "",
  output_dir = here::here("output", "figures"),
  first_year = "1989",
  last_month = "2026-07",    # Cutoff month; triggers partial-year styling if not December
  period_starts = "2021,2025" # Split years for period-total annotations on the annual plot
)

# Parse CLI options; --period-starts must be strictly increasing inside (first_year, last_year].
parse_args <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  opts <- integer_options(lexis_options(args, config), "first_year")
  if (!nzchar(opts$export_dir)) stop("Supply --export-dir", call. = FALSE)
  if (!grepl("^[0-9]{4}-(0[1-9]|1[0-2])$", opts$last_month)) {
    stop("--last-month is a month such as 2026-07", call. = FALSE)
  }
  opts$last_date <- as.Date(paste0(opts$last_month, "-01"))
  opts$last_year <- as.integer(format(opts$last_date, "%Y"))
  opts$period_starts <- as.integer(strsplit(opts$period_starts, ",", fixed = TRUE)[[1]])
  stopifnot(
    opts$first_year <= opts$last_year,
    !anyNA(opts$period_starts),
    !is.unsorted(opts$period_starts, strictly = TRUE),
    all(opts$period_starts > opts$first_year & opts$period_starts <= opts$last_year)
  )
  opts
}


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

# One row per covered article with the furthest stage any of its mentions
# reaches. Stages 3-5 are nested within each mention (matched -> accepted event
# location -> England) before collapsing to the article level.
read_article_stages <- function(config, years) {
  articles <- arrow::read_parquet(
    config$labels,
    col_select = c("article_id", "year", "date", "sewage_pollution_coverage")
  )
  if (anyNA(articles$article_id) || anyDuplicated(articles$article_id)) {
    stop("Coverage labels require one row per article ID.", call. = FALSE)
  }
  articles <- filter(articles, sewage_pollution_coverage == 1L)
  mentions <- arrow::read_parquet(
    file.path(config$export_dir, "mention_decisions.parquet"),
    col_select = c(
      "article_id", "identity_acceptance", "event_location_acceptance", "event_locality_scope"
    )
  )
  # Guard against silently dropping corpus articles outside [first_year, last_month].
  stopifnot(
    all(articles$year %in% years),
    all(format(as.Date(articles$date), "%Y-%m") <= config$last_month),
    all(mentions$article_id %in% articles$article_id)
  )
  flags <- mentions |>
    mutate(
      matched = identity_acceptance %in% c("accepted", "baseline_resolved"),
      located = matched & event_location_acceptance %in% "accepted",
      england = located & event_locality_scope %in% "england"
    ) |>
    group_by(article_id) |>
    summarise(
      named = TRUE, matched = any(matched), located = any(located), england = any(england)
    )
  articles |>
    left_join(flags, by = "article_id") |>
    mutate(
      across(c(named, matched, located, england), \(x) coalesce(x, FALSE)),
      furthest = case_when(england ~ 5L, located ~ 4L, matched ~ 3L, named ~ 2L, TRUE ~ 1L)
    )
}


# ==============================================================================
# 3. Figures
# ==============================================================================

# Register local Libertinus Serif TTFs when installed; otherwise fall back to serif.
add_libertinus_font <- function() {
  font_files <- path.expand(paste0(
    "~/Library/Fonts/LibertinusSerif-", c("Regular", "Bold", "Italic", "BoldItalic"), ".ttf"
  ))
  if (!all(file.exists(font_files))) return("serif")
  sysfonts::font_add(
    "libertinus", regular = font_files[1], bold = font_files[2], italic = font_files[3],
    bolditalic = font_files[4]
  )
  "libertinus"
}

theme_funnel <- function(family) {
  theme_minimal(base_family = family, base_size = 9) +
    theme(
      axis.title = element_text(face = "bold", size = 9),
      axis.text = element_text(size = 8),
      panel.grid.minor = element_blank(),
      panel.grid.major.x = element_blank(),
      panel.grid.major.y = element_line(colour = "gray93", linewidth = 0.25),
      strip.text = element_text(face = "bold", size = 10),
      plot.background = element_rect(fill = "white", colour = NA),
      legend.position = "bottom",
      legend.title = element_blank(),
      legend.text = element_text(size = 8),
      legend.key.size = grid::unit(8, "pt"),
      legend.margin = margin(t = 0, b = 0),
      legend.box.spacing = grid::unit(1, "pt"),
      plot.margin = margin(3, 5, 2, 3)
    )
}

save_figure <- function(plot, name, output_dir, width) {
  ggsave(
    file.path(output_dir, paste0(name, ".pdf")), plot,
    width = width, height = 5.6, units = "cm", bg = "white", device = cairo_pdf
  )
}

# Horizontal funnel bar chart highlighting the final stage; x-limit pads by
# 44.5% so right-hand "n (share%)" labels fit without clipping.
plot_funnel <- function(funnel, family) {
  label_n <- \(n) formatC(n, big.mark = ",", format = "d")
  ggplot(funnel, aes(n, forcats::fct_rev(stage))) +
    geom_col(aes(fill = stage == last(stage)), width = 0.68) +
    geom_text(
      aes(label = paste0(label_n(n), "  (", round(100 * share), "%)")),
      hjust = -0.06, family = family, size = 2.9
    ) +
    scale_fill_manual(values = c(`FALSE` = "gray75", `TRUE` = ACCENT_COLOUR), guide = "none") +
    scale_x_continuous(limits = c(0, ceiling(funnel$n[1] * 1.445 / 10) * 10), expand = c(0, 0)) +
    labs(x = NULL, y = NULL) +
    theme_funnel(family) +
    theme(
      panel.grid.major.y = element_blank(),
      axis.text.x = element_blank(),
      axis.text.y = element_text(size = 8.5, lineheight = 0.85, colour = "gray20")
    )
}

# Articles with an event located in England by year, with the totals of each period.
# A last year that stops before December is drawn lighter and labelled with its months.
plot_located_years <- function(stages, config, years, family) {
  first_year <- config$first_year
  last_year <- config$last_year
  partial <- format(config$last_date, "%m") != "12"
  located <- stages |>
    filter(england) |>
    count(year) |>
    complete(year = years, fill = list(n = 0L))
  last_n <- located$n[located$year == last_year]
  period_start <- c(first_year, config$period_starts)
  period_end <- c(config$period_starts - 1L, last_year)
  period_n <- vapply(seq_along(period_start), function(i) {
    sum(located$n[located$year >= period_start[i] & located$year <= period_end[i]])
  }, integer(1))
  # Reserve headroom above a partial final year for the rotated month label, and
  # drop decade ticks within 7 years of last_year to prevent tick collisions.
  y_max <- max(5, ceiling(max(located$n, if (partial) last_n * 1.35 else 0) / 10) * 10)
  ticks <- sort(unique(c(years[years %% 10 == 0 & years <= last_year - 7], last_year)))
  plot <- ggplot(located, aes(year, n)) +
    geom_col(aes(alpha = partial & year == last_year), fill = ACCENT_COLOUR, width = 0.8) +
    annotate(
      "text", x = first_year, y = 0.9 * y_max, hjust = 0, vjust = 1, family = family,
      size = 2.7, lineheight = 0.95, colour = "gray25",
      label = paste(paste0(period_start, "–", period_end, ": ", period_n), collapse = "\n")
    ) +
    scale_alpha_manual(values = c(`FALSE` = 1, `TRUE` = 0.45), guide = "none") +
    scale_x_continuous(breaks = ticks, expand = expansion(add = 0.6)) +
    scale_y_continuous(limits = c(0, y_max), breaks = pretty(c(0, y_max), 3), expand = c(0, 0)) +
    coord_cartesian(clip = "off") +
    labs(x = NULL, y = "Articles per year") +
    theme_funnel(family) +
    theme(plot.margin = margin(3, 12, 2, 3))
  if (!partial) return(plot)
  plot +
    annotate(
      "text", x = last_year, y = last_n + 0.025 * y_max,
      label = paste0("Jan–", format(config$last_date, "%b")), family = family,
      size = 2.3, colour = "gray35", angle = 90, hjust = 0
    )
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  check_required_packages(REQUIRED_PACKAGES)
  suppressPackageStartupMessages(library(dplyr))
  suppressPackageStartupMessages(library(tidyr))
  suppressPackageStartupMessages(library(ggplot2))
  config <- parse_args(args, config)
  years <- seq.int(config$first_year, config$last_year)
  stages <- read_article_stages(config, years)

  # Cumulative monotonic funnel counts; shares are relative to all covered articles.
  funnel <- tibble(
    stage = factor(STAGES, levels = STAGES),
    n = vapply(1:5, \(k) sum(stages$furthest >= k), integer(1))
  ) |>
    mutate(share = n / first(n))

  dir.create(config$output_dir, recursive = TRUE, showWarnings = FALSE)
  family <- add_libertinus_font()
  showtext::showtext_auto()
  showtext::showtext_opts(dpi = PLOT_DPI)
  save_figure(plot_funnel(funnel, family), "ln_located_funnel", config$output_dir, width = 8.8)
  save_figure(
    plot_located_years(stages, config, years, family), "ln_located_years", config$output_dir,
    width = 5.4
  )
}

if (sys.nframe() == 0L) main()
