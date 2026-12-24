# ==============================================================================
# Extensive-Margin News Coefficient Plots
# ==============================================================================
#
# Purpose: Test whether the effect of public attention on the near-far price gap
#          depends on the distance bands that define near and far.
#
# Author: Jacopo Olivieri
# Date: 2026-04-07
# Date Modified: 2026-12-02
#
# Inputs:
#   - data/processed/house_price.parquet
#   - data/processed/zoopla/zoopla_rentals.parquet
#   - data/processed/spill_house_lookup.parquet
#   - data/processed/zoopla/spill_rental_lookup.parquet
#   - data/processed/lexis_nexis/monthly_search_hits.parquet
#   - data/raw/google_trends/google_trends_uk.xlsx
#   - scripts/R/09_analysis/05_news/extensive_margin_news_utils.R
#   - scripts/R/09_analysis/05_news/windowed_article_effect_size_utils.R
#
# Outputs:
#   - output/figures/extensive_margin_news_coefficients_lsoa.pdf
#   - output/figures/extensive_margin_news_coefficients_msoa.pdf
#   - output/figures/extensive_margin_news_coefficients_lsoa_slides.pdf
#   - output/figures/extensive_margin_news_coefficients_msoa_slides.pdf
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
  "forcats",
  "ggplot2",
  "glue",
  "here",
  "modelsummary",
  "readxl",
  "rio",
  "rlang",
  "showtext",
  "sysfonts",
  "stringr",
  "tibble"
)

check_required_packages(REQUIRED_PACKAGES)

source(here::here("scripts", "R", "utils", "district_utils.R"), local = TRUE)

# Shared table formatting and inference helpers
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(
  here::here("scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"),
  local = TRUE
)
source(
  here::here(
    "scripts", "R", "09_analysis", "05_news",
    "windowed_article_effect_size_utils.R"
  ),
  local = TRUE
)


# ==============================================================================
# 1. Configuration
# ==============================================================================
SALES_END_MONTH_ID <- 48L
RENTAL_END_MONTH_ID <- 36L
LOOKUP_MAX_DISTANCE <- 10000

PLOT_DPI <- 300
# Attention measures plotted, with the variable that carries each.
FAMILIES <- c(post = "post", articles = "log_cumulative_articles")

# Paper and slides differ in canvas size, palette, and text scaling. Slides are
# exported near their final Beamer display size (\linewidth is 14.6cm at
# aspectratio=169 with 7mm margins) so LaTeX does not shrink labels away.
PLOT_VARIANTS <- list(
  paper = list(
    file_suffix        = "",
    width_cm           = 18,
    height_cm          = 10,
    market_colours     = c(Sales = "#1F78B4", Rentals = "#D95F02"),
    base_text_size     = 10,
    axis_title_size    = 12,
    axis_text_size     = 10,
    legend_text_size   = 10,
    strip_text_size    = 11,
    point_size         = 2.3,
    errorbar_height    = 0.16,
    errorbar_linewidth = 0.5,
    legend_box_spacing = 5.5,
    short_labels       = FALSE,
    plot_margin = ggplot2::margin(t = 10, r = 10, b = 10, l = 10, unit = "pt")
  ),
  slides = list(
    file_suffix        = "_slides",
    width_cm           = 14.0,
    height_cm          = 4.6,
    market_colours     = c(Sales = "#B63679FF", Rentals = "#21908CFF"),
    base_text_size     = 8.5,
    axis_title_size    = 9,
    axis_text_size     = 8,
    legend_text_size   = 8.5,
    strip_text_size    = 9,
    point_size         = 1.7,
    errorbar_height    = 0.12,
    errorbar_linewidth = 0.4,
    legend_box_spacing = 2,
    short_labels       = TRUE,
    plot_margin = ggplot2::margin(t = 2, r = 5, b = 2, l = 3, unit = "pt")
  )
)

output_path_for <- function(fe_unit, settings) {
  here::here(
    "output", "figures",
    paste0(
      "extensive_margin_news_coefficients_", fe_unit,
      settings$file_suffix, ".pdf"
    )
  )
}

comparison_specs <- tibble::tribble(
  ~comparison_id,       ~comparison_label,        ~near_min, ~near_max, ~far_min, ~far_max,
  "250_vs_250_500",     "0-250m vs 250-500m",      0,  250,  250,   500,
  "250_vs_250_1000",    "0-250m vs 250-1000m",     0,  250,  250,  1000,
  "250_vs_500_1000",    "0-250m vs 500-1000m",     0,  250,  500,  1000,
  "500_vs_500_1000",    "0-500m vs 500-1000m",     0,  500,  500,  1000,
  "500_vs_1000_2000",   "0-500m vs 1000-2000m",    0,  500, 1000,  2000,
  "500_vs_500_2000",    "0-500m vs 500-2000m",     0,  500,  500,  2000,
  "1000_vs_1000_2000",  "0-1000m vs 1000-2000m",   0, 1000, 1000,  2000
)

spec_grid <- tibble::tribble(
  ~spec_id,             ~fe_unit,
  "msoa_year_controls", "msoa",
  "lsoa_year_controls", "lsoa"
)


# ==============================================================================
# 2. Package Management & Environment
# ==============================================================================
initialise_environment <- function() {
  invisible(
    lapply(
      REQUIRED_PACKAGES,
      function(pkg) suppressPackageStartupMessages(
        library(pkg, character.only = TRUE)
      )
    )
  )
}

initialise_environment()


# ==============================================================================
# 3. Setup
# ==============================================================================

# 3.1 Font Setup ---------------------------------------------------------------
FONT_FAMILY <- "libertinus"

add_libertinus_font <- function() {
  local_font_files <- c(
    regular = "~/Library/Fonts/LibertinusSerif-Regular.ttf",
    bold = "~/Library/Fonts/LibertinusSerif-Bold.ttf",
    italic = "~/Library/Fonts/LibertinusSerif-Italic.ttf",
    bolditalic = "~/Library/Fonts/LibertinusSerif-BoldItalic.ttf"
  )
  local_font_files <- path.expand(local_font_files)

  if (all(file.exists(local_font_files))) {
    do.call(
      sysfonts::font_add,
      c(list(family = FONT_FAMILY), as.list(local_font_files))
    )
    return(invisible(FONT_FAMILY))
  }

  sysfonts::font_add_google("Libertinus Serif", FONT_FAMILY, db_cache = TRUE)
  invisible(FONT_FAMILY)
}

showtext::showtext_auto()
showtext::showtext_opts(dpi = 300)
add_libertinus_font()

# 3.2 Output Directory ---------------------------------------------------------
output_dir <- here::here("output", "figures")
if (!dir.exists(output_dir)) {
  dir.create(output_dir, recursive = TRUE)
}

# 3.3 ggplot Theme -------------------------------------------------------------
theme_pref <- function(settings) {
  ggplot2::theme_minimal(
    base_family = FONT_FAMILY,
    base_size = settings$base_text_size
  ) +
    ggplot2::theme(
      text = element_text(size = settings$base_text_size, family = FONT_FAMILY),
      plot.title = element_text(
        face = "bold", size = settings$axis_title_size, family = FONT_FAMILY,
        margin = ggplot2::margin(b = 9, unit = "pt")
      ),
      plot.subtitle = element_text(
        size = settings$base_text_size, family = FONT_FAMILY
      ),
      axis.title = element_text(
        face = "bold", size = settings$axis_title_size, family = FONT_FAMILY
      ),
      axis.text = element_text(
        size = settings$axis_text_size, family = FONT_FAMILY
      ),
      panel.grid.minor = element_blank(),
      panel.grid.major.x = element_line(color = "gray95"),
      panel.grid.major.y = element_line(color = "gray95"),
      panel.background = element_rect(fill = "white", color = NA),
      plot.background = element_rect(fill = "white", color = NA),
      legend.position = "bottom",
      legend.title = element_blank(),
      legend.text = element_text(
        size = settings$legend_text_size, family = FONT_FAMILY
      ),
      legend.margin = ggplot2::margin(t = 0, b = 0, unit = "pt"),
      legend.box.spacing = unit(settings$legend_box_spacing, "pt"),
      strip.text = element_text(
        face = "bold", size = settings$strip_text_size, family = FONT_FAMILY
      ),
      plot.margin = settings$plot_margin
    )
}


# ==============================================================================
# 4. Helper Functions
# ==============================================================================

# 4.1 General Utilities --------------------------------------------------------

controls_for_market <- function(market) {
  market <- tolower(as.character(market))
  switch(
    market,
    sales   = c("property_type", "old_new", "duration"),
    rentals = c("property_type", "bedrooms", "bathrooms"),
    character()
  )
}

pretty_family_short <- function(family) {
  dplyr::case_match(
    family,
    "post"     ~ "Near \u00d7 Post",
    "articles" ~ "Near \u00d7 log(Articles)",
    .default   = as.character(family)
  )
}

pretty_market <- function(market) {
  dplyr::case_match(
    market,
    "sales"   ~ "Sales",
    "rentals" ~ "Rentals",
    .default  = market
  )
}

# 4.2 Data Loading Functions ---------------------------------------------------

#' Load quarterly LexisNexis article counts with cumulative totals
load_articles <- function() {
  load_quarterly_articles_data(
    here::here("data", "processed", "lexis_nexis", "monthly_search_hits.parquet"),
    origin = as.Date("1989-03-01")
  )
}

#' Load nearest-site lookup and keep only the closest site per property
load_nearest_lookup <- function(path, id_col) {
  id_sym <- rlang::sym(id_col)

  lookup <- arrow::open_dataset(path) |>
    dplyr::select(!!id_sym, .data$site_id, .data$distance_m) |>
    dplyr::filter(
      !is.na(.data$site_id),
      !is.na(.data$distance_m),
      .data$distance_m <= LOOKUP_MAX_DISTANCE
    )

  min_distance <- lookup |>
    dplyr::group_by(!!id_sym) |>
    dplyr::summarise(min_distance = min(.data$distance_m, na.rm = TRUE), .groups = "drop")

  lookup |>
    dplyr::inner_join(min_distance, by = id_col) |>
    dplyr::filter(.data$distance_m == .data$min_distance) |>
    dplyr::group_by(!!id_sym) |>
    dplyr::summarise(
      min_distance     = min(.data$min_distance, na.rm = TRUE),
      nearest_site_id  = min(.data$site_id, na.rm = TRUE),
      .groups = "drop"
    ) |>
    dplyr::collect()
}

#' Attach the article series, post-peak indicator, and trend to transactions,
#' and pair them with the nearest-site lookup
prepare_market_data <- function(market, peak_qtr_id, articles) {
  if (market == "sales") {
    transactions <- load_sales_transactions(
      here::here("data", "processed", "house_price.parquet")
    ) |>
      dplyr::mutate(log_price = log(.data$price))
    end_month_id <- SALES_END_MONTH_ID
    lookup_path  <- here::here("data", "processed", "spill_house_lookup.parquet")
    id_col       <- "house_id"
  } else {
    transactions <- load_rental_transactions(
      here::here("data", "processed", "zoopla", "zoopla_rentals.parquet")
    ) |>
      dplyr::mutate(log_price = log(.data$listing_price))
    end_month_id <- RENTAL_END_MONTH_ID
    lookup_path  <- here::here("data", "processed", "zoopla", "spill_rental_lookup.parquet")
    id_col       <- "rental_id"
  }

  transactions <- transactions |>
    dplyr::filter(
      .data$month_id >= 1L,
      .data$month_id <= end_month_id,
      is.finite(.data$log_price)
    ) |>
    dplyr::left_join(
      articles |>
        dplyr::select("qtr_id", "cumulative_articles", "log_cumulative_articles"),
      by = "qtr_id"
    ) |>
    add_calendar_quarter() |>
    dplyr::mutate(
      post  = as.integer(.data$qtr_id >= peak_qtr_id),
      trend = (.data$qtr_id - 1) / 4
    )

  list(
    transactions = transactions,
    lookup       = load_nearest_lookup(lookup_path, id_col),
    id_col       = id_col
  )
}

# 4.3 Estimation Functions -----------------------------------------------------

#' Estimate one attention measure x fixed-effect unit and return the
#' interaction coefficient
estimate_one_model <- function(sample, market, comparison_row, family, spec_row) {
  controls  <- controls_for_market(market)
  attention <- FAMILIES[[family]]
  term      <- paste0("near_bin:", attention)
  rhs       <- c("near_bin", attention, term, "near_bin:trend", "trend", controls)
  rhs_text  <- paste(rhs, collapse = " + ")

  needed <- c(
    "log_price", "near_bin", "trend", attention, controls, spec_row$fe_unit, "year"
  )
  data_est <- sample |>
    dplyr::filter(stats::complete.cases(dplyr::pick(dplyr::all_of(needed))))

  model <- fixest::feols(
    stats::as.formula(
      glue::glue("log_price ~ {rhs_text} | {spec_row$fe_unit} + year")
    ),
    data = data_est,
    vcov = spatial_vcov()
  )
  coef_stats <- extract_fixest_term(model, term)

  tibble::tibble(
    market           = market,
    comparison_label = comparison_row$comparison_label,
    family           = family,
    spec_id          = spec_row$spec_id,
    estimate         = coef_stats[["estimate"]],
    std_error        = coef_stats[["std_error"]]
  )
}

# 4.4 Plot Function ------------------------------------------------------------

#' Compact band labels for slides: "0-250m vs 250-500m" -> "0-250 vs 250-500 m"
#' with en-dashes. Applied as a scale label function so the factor levels and
#' ordering set in `prepare_plot_data()` are left untouched.
slide_comparison_label <- function(x) {
  x |>
    stringr::str_remove("m(?= vs )") |>
    stringr::str_replace("m$", " m") |>
    stringr::str_replace_all("(?<=[0-9])-(?=[0-9])", "–")
}

make_coefficient_plot <- function(data, settings) {
  dodge <- ggplot2::position_dodge(width = 0.45)
  y_labels <- if (isTRUE(settings$short_labels)) {
    slide_comparison_label
  } else {
    ggplot2::waiver()
  }

  ggplot2::ggplot(
    data,
    ggplot2::aes(
      x    = .data$estimate,
      y    = .data$comparison_label,
      xmin = .data$estimate - 1.96 * .data$std_error,
      xmax = .data$estimate + 1.96 * .data$std_error,
      colour = .data$market,
      group  = .data$market
    )
  ) +
    ggplot2::geom_vline(xintercept = 0, linetype = 2, colour = "grey60") +
    ggplot2::geom_errorbarh(
      height = settings$errorbar_height,
      linewidth = settings$errorbar_linewidth,
      alpha = 0.8,
      position = dodge
    ) +
    ggplot2::geom_point(size = settings$point_size, position = dodge) +
    ggplot2::facet_wrap(~ family, scales = "free_x") +
    ggplot2::scale_y_discrete(labels = y_labels) +
    ggplot2::scale_colour_manual(
      values = settings$market_colours, drop = FALSE
    ) +
    ggplot2::labs(x = "Coefficient", y = NULL, colour = NULL) +
    theme_pref(settings)
}


# ==============================================================================
# 5. Data Loading
# ==============================================================================
cat("Loading reference data...\n")
peak_qtr_id <- load_google_trends_peak(
  here::here("data", "raw", "google_trends", "google_trends_uk.xlsx")
)$peak_qtr_id
articles <- load_articles()

cat("Preparing sales data...\n")
sales_data <- prepare_market_data("sales", peak_qtr_id, articles)
cat("  ", nrow(sales_data$transactions), " sales transactions\n", sep = "")

cat("Preparing rentals data...\n")
rentals_data <- prepare_market_data("rentals", peak_qtr_id, articles)
cat("  ", nrow(rentals_data$transactions), " rental listings\n", sep = "")

market_data <- list(sales = sales_data, rentals = rentals_data)


# ==============================================================================
# 6. Estimation
# ==============================================================================
cat("Estimating models...\n")

result_rows <- list()
idx <- 1L

for (market in names(market_data)) {
  data_market <- market_data[[market]]

  for (i in seq_len(nrow(comparison_specs))) {
    comp   <- comparison_specs[i, ]
    sample <- build_extensive_margin_sample(
      data_market$transactions, data_market$lookup, data_market$id_col, comp
    )

    for (family in names(FAMILIES)) {
      for (j in seq_len(nrow(spec_grid))) {
        spec_row <- spec_grid[j, ]
        result_rows[[idx]] <- estimate_one_model(
          sample, market, comp, family, spec_row
        )
        idx <- idx + 1L
      }
    }
  }
}

main_results <- dplyr::bind_rows(result_rows) |>
  dplyr::mutate(
    market = pretty_market(.data$market),
    family = factor(.data$family, levels = names(FAMILIES))
  )

cat("  ", nrow(main_results), " models estimated\n", sep = "")

# 6.1 Prepare Plot Data -------------------------------------------------------
prepare_plot_data <- function(results, target_spec_id) {
  results |>
    dplyr::filter(.data$spec_id == target_spec_id) |>
    dplyr::mutate(
      comparison_label = factor(
        .data$comparison_label,
        levels = rev(comparison_specs$comparison_label)
      ),
      family = pretty_family_short(as.character(.data$family)),
      market = factor(.data$market, levels = c("Sales", "Rentals"))
    )
}

lsoa_plot_data <- prepare_plot_data(main_results, "lsoa_year_controls")
msoa_plot_data <- prepare_plot_data(main_results, "msoa_year_controls")


# ==============================================================================
# 7. Create and Save Figures
# ==============================================================================
cat("Creating figures...\n")

plot_data_by_fe <- list(
  lsoa = lsoa_plot_data,
  msoa = msoa_plot_data
)

for (fe_unit in names(plot_data_by_fe)) {
  for (variant_name in names(PLOT_VARIANTS)) {
    settings <- PLOT_VARIANTS[[variant_name]]
    path <- output_path_for(fe_unit, settings)

    ggplot2::ggsave(
      filename = path,
      plot     = make_coefficient_plot(plot_data_by_fe[[fe_unit]], settings),
      width    = settings$width_cm,
      height   = settings$height_cm,
      dpi      = PLOT_DPI,
      units    = "cm"
    )
    cat("  Saved: ", path, "\n", sep = "")
  }
}

cat("Done.\n")
