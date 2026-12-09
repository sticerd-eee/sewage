# ==============================================================================
# LexisNexis District Maps
# ==============================================================================
#
# Purpose: Map sewage-pollution articles and average annual storm-overflow
#          spills across English local authority districts, and report district
#          rank correlations between coverage and spills.
#
# Author: Jacopo Olivieri
# Date: 2026-10-22
# Date Modified: 2026-12-07
#
# Inputs:
#   - data/processed/lexis_nexis/article_districts.parquet
#   - data/processed/lexis_nexis/article_coverage_labels.parquet
#   - data/processed/agg_spill_stats/agg_spill_yr.parquet
#   - data/processed/matched_events_annual_data/site_group_crosswalk.parquet
#   - data/raw/shapefiles/local_authorities_uk_bgc/LAD_MAY_2025_UK_BGC_V2.shp
#
# Outputs:
#   - output/figures/lad_articles_2021_2024.pdf
#   - output/figures/lad_articles_2014_2024.pdf
#   - output/figures/lad_spills_2021_2024.pdf
#   - District rank correlations between articles and spills (printed)
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.", call. = FALSE)
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "lexis_nexis_runs.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "site_group_utils.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "spill_missing_utils.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "DescTools",
  "dplyr",
  "ggmapinset",
  "ggplot2",
  "scales",
  "sf",
  "showtext",
  "sysfonts",
  "tibble",
  "viridisLite"
)


# ==============================================================================
# 1. Configuration
# ==============================================================================

# Analysis windows and overflow snap distance (EPSG:27700 metres).
ARTICLE_WINDOWS <- list(`2021_2024` = 2021:2024, `2014_2024` = 2014:2024)
SPILL_YEARS <- 2021:2024
SNAP_METRES <- 2000

# Map styling, inset scaling, and legend scales.
# BIN_BREAKS uses cut()'s default right-closed intervals.
PLOT_DPI <- 300
ZERO_COLOUR <- "grey90"
NO_DATA_COLOUR <- "grey60"
INSET_SCALE <- 2.9
BIN_BREAKS <- c(-Inf, 0, 1, 2, 4, 9, Inf)
BIN_LABELS <- c("0", "1", "2", "3–4", "5–9", "10+")
SPILL_BREAKS <- c(100, 1000, 10000)
LABEL_MIN_ARTICLES <- 10

# Offshore callout anchors (EPSG:27700 metres) for high-coverage districts;
# any other labelled district falls back to an interior point.
LABEL_ANCHORS <- tibble::tribble(
  ~LAD25CD,    ~lx,    ~ly, ~hjust,
  "E06000065", 560000, 535000, 0, # North Yorkshire
  "E06000064", 285000, 500000, 1, # Westmorland and Furness
  "E06000009", 250000, 455000, 1, # Blackpool
  "E06000052", 185000, 135000, 1, # Cornwall
  "E06000046", 440000,  14000, 1, # Isle of Wight
  "E07000090", 490000, -32000, 1, # Havant
  "E07000223", 500000, -32000, 0, # Adur
  "E07000062", 672000, 148000, 0  # Hastings
)

CONFIG <- list(
  assignments = here::here("data", "processed", "lexis_nexis", "article_districts.parquet"),
  labels = here::here("data", "processed", "lexis_nexis", "article_coverage_labels.parquet"),
  data_dir = here::here("data"),
  districts = here::here(
    "data", "raw", "shapefiles", "local_authorities_uk_bgc", "LAD_MAY_2025_UK_BGC_V2.shp"
  ),
  output_dir = here::here("output", "figures")
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

# Attach publication years from covered articles to district assignments,
# verifying that every assigned article appears in the covered set.
read_district_articles <- function(config) {
  labels <- arrow::read_parquet(
    config$labels,
    col_select = c("article_id", "year", "sewage_pollution_coverage")
  )
  if (anyNA(labels$article_id) || anyDuplicated(labels$article_id)) {
    stop("Coverage labels require one row per article ID.", call. = FALSE)
  }
  labels <- filter(labels, sewage_pollution_coverage == 1L)
  articles <- arrow::read_parquet(config$assignments, col_select = c("article_id", "LAD25CD"))
  stopifnot(all(articles$article_id %in% labels$article_id))
  inner_join(articles, labels, by = "article_id")
}

# Count located articles per district, filling districts without mentions as zero.
count_articles <- function(districts, located) {
  districts |>
    left_join(count(located, LAD25CD, name = "articles"), by = "LAD25CD") |>
    mutate(articles = coalesce(articles, 0L))
}

# Assign each overflow to its nearest UK district within SNAP_METRES. Matching
# across the full UK prevents Welsh or Scottish sites from snapping into England.
nearest_district <- function(sites, uk) {
  nearest <- st_nearest_feature(sites, uk)
  distance <- as.numeric(st_distance(sites, uk[nearest, ], by_element = TRUE))
  if_else(distance <= SNAP_METRES, uk$LAD25CD[nearest], NA_character_)
}

# Sum each overflow's average annual spill count by UK district over SPILL_YEARS.
# Missing Site Group-years (flagged via spill_missing_utils.R) are excluded and
# yearly counts are winsorised at the pooled 99th percentile before averaging.
read_district_spills <- function(uk, data_dir) {
  dat_yr <- arrow::read_parquet(
    file.path(data_dir, "processed", "agg_spill_stats", "agg_spill_yr.parquet"),
    col_select = c("site_id", "year", "annual_status", "spill_count_yr")
  ) |>
    filter(year %in% SPILL_YEARS)
  spill_sites <- read_site_group_projection(
    file.path(data_dir, "processed", "matched_events_annual_data", "site_group_crosswalk.parquet"),
    years = SPILL_YEARS
  )

  site_years <- left_join_site_group_projection(
    dat_yr, select(spill_sites, site_id, easting, northing),
    context = "District map Site Group coordinate join"
  ) |>
    attach_missing_group_year_flag(flag_missing_group_years(dat_yr)) |>
    filter(is.finite(easting), is.finite(northing)) |>
    mutate(
      spill_count_yr = if_else(is_missing_group_year, NA_real_, as.numeric(spill_count_yr)),
      spill_count_yr = DescTools::Winsorize(
        spill_count_yr,
        val = stats::quantile(spill_count_yr, c(0, 0.99), na.rm = TRUE)
      )
    )

  sites <- summarise_overflow_annual_averages(site_years, "spill_count_yr") |>
    left_join(distinct(site_years, site_id, easting, northing), by = "site_id") |>
    st_as_sf(coords = c("easting", "northing"), crs = 27700)

  st_drop_geometry(sites) |>
    mutate(LAD25CD = nearest_district(sites, uk)) |>
    summarise(
      overflows = n(),
      with_data = sum(!is.na(avg_annual_spill_count_yr)),
      spills = sum(avg_annual_spill_count_yr, na.rm = TRUE),
      .by = LAD25CD
    )
}

# Distinguish zero-overflow districts (spills = 0, NA rate) from districts whose
# overflows all lack valid data (NA for both); for this descriptive map, districts
# with at least one valid overflow sum over their valid overflows (with_data > 0).
district_spill_measures <- function(districts) {
  districts |>
    mutate(
      overflows = coalesce(overflows, 0L),
      spills = case_when(overflows == 0L ~ 0, with_data > 0L ~ spills),
      spills_per_overflow = spills / na_if(with_data, 0L)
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

# Enlarge Greater London (E09 districts) in the bottom-right corner to match
# spill_maps_inset.R: trim 5% per side, allow 30% half-width overhang, and
# convert the EPSG:27700 shift from metres to kilometres.
london_inset <- function(lad) {
  box <- st_bbox(filter(lad, startsWith(LAD25CD, "E09")))
  size <- unname(box[c("xmax", "ymax")] - box[c("xmin", "ymin")])
  box[] <- box + 0.05 * c(size, -size)
  centre <- unname(box[c("xmin", "ymin")] + box[c("xmax", "ymax")]) / 2
  half <- 0.7 * INSET_SCALE * 0.9 * size / 2
  map <- st_bbox(lad)
  target <- c(map[["xmax"]] - half[1], map[["ymin"]] + half[2])
  configure_inset(
    shape = shape_sf(st_as_sfc(box)), scale = INSET_SCALE,
    translation = (target - centre) / 1000, units = "km"
  )
}

theme_district_map <- function(family) {
  theme_void(base_family = family) +
    theme(
      plot.background = element_rect(fill = "white", colour = NA),
      legend.position = "bottom",
      legend.direction = "horizontal",
      legend.title = element_text(size = 7.8, face = "bold", margin = margin(b = 3)),
      legend.text = element_text(size = 8.3, margin = margin(t = 1)),
      legend.key.width = grid::unit(0.55, "cm"),
      legend.key.height = grid::unit(0.2, "cm"),
      legend.key.spacing.x = grid::unit(0, "cm"),
      legend.margin = margin(t = 0, b = 0),
      legend.box.spacing = grid::unit(0.2, "cm"),
      plot.margin = margin(t = 1, r = 2, b = 1, l = 2)
    )
}

inset_frame <- function(inset) {
  geom_inset_frame(
    inset = inset,
    source.aes = list(fill = NA, colour = "grey40", linewidth = 0.25),
    target.aes = list(fill = NA, colour = "grey30", linewidth = 0.35),
    lines.aes = list(colour = "grey35", linewidth = 0.25)
  )
}

# Sized for half-width Beamer slide panels (matching spill_maps_inset.R).
save_map <- function(plot, name, output_dir) {
  ggsave(
    file.path(output_dir, paste0(name, ".pdf")), plot,
    width = 7, height = 5.6, units = "cm", device = cairo_pdf
  )
}

# Shade districts by article count and call out those with at least LABEL_MIN_ARTICLES.
# Use st_point_on_surface() so leader lines start inside concave or coastal polygons,
# and keep all legend bins fixed across time windows.
plot_article_map <- function(districts, inset, family) {
  top <- filter(districts, articles >= LABEL_MIN_ARTICLES)
  xy <- st_coordinates(st_point_on_surface(st_geometry(top)))
  top <- st_drop_geometry(top) |>
    mutate(X = xy[, 1], Y = xy[, 2]) |>
    left_join(LABEL_ANCHORS, by = "LAD25CD") |>
    mutate(lx = coalesce(lx, X), ly = coalesce(ly, Y), hjust = coalesce(hjust, 0.5))
  bin_colours <- c(ZERO_COLOUR, viridisLite::magma(5, begin = 0.25, end = 0.92, direction = -1))

  ggplot() +
    geom_sf_inset(
      data = districts, aes(fill = cut(articles, BIN_BREAKS, labels = BIN_LABELS)),
      colour = "white", linewidth = 0.05
    ) +
    inset_frame(inset) +
    geom_segment(
      data = top, aes(x = X, y = Y, xend = lx, yend = ly), colour = "grey35", linewidth = 0.2
    ) +
    geom_label(
      data = top,
      aes(x = lx, y = ly, label = paste0(LAD25NM, " (", articles, ")"), hjust = hjust),
      family = family, size = 2.1, linewidth = 0, label.padding = grid::unit(0.06, "lines"),
      fill = scales::alpha("white", 0.85)
    ) +
    scale_fill_manual(
      values = stats::setNames(bin_colours, BIN_LABELS), drop = FALSE,
      name = "Articles per district",
      guide = guide_legend(
        title.position = "top", title.hjust = 0.5, nrow = 1, label.position = "bottom"
      )
    ) +
    coord_sf_inset(inset = inset, expand = FALSE, clip = "off", datum = NA) +
    theme_district_map(family)
}

# Shade districts by log average annual spills, with separate grey classes for
# zero-spill and no-data districts. Because ggplot2 allows one fill scale, the
# grey base layer uses identity fills and a dummy alpha scale for its legend,
# overlaid by the squished log-scale viridis fill for positive counts.
plot_spill_map <- function(districts, inset, family) {
  grey_keys <- theme(
    legend.text = element_text(size = 7.8, margin = margin(l = 2)),
    legend.key.width = grid::unit(0.3, "cm"),
    legend.key.height = grid::unit(0.3, "cm"),
    legend.key.spacing.y = grid::unit(0.05, "cm")
  )
  ggplot() +
    geom_sf_inset(
      data = districts,
      aes(
        alpha = case_when(is.na(spills) ~ "No data", spills == 0 ~ "No spills"),
        fill = I(if_else(is.na(spills), NO_DATA_COLOUR, ZERO_COLOUR))
      ),
      colour = NA
    ) +
    geom_sf_inset(
      data = districts, aes(fill = log(na_if(spills, 0))), colour = "white", linewidth = 0.05
    ) +
    scale_alpha_manual(
      name = NULL, values = c("No spills" = 1, "No data" = 1), na.value = 0,
      limits = c("No spills", "No data"),
      guide = guide_legend(
        order = 2, ncol = 1, theme = grey_keys,
        override.aes = list(fill = c(ZERO_COLOUR, NO_DATA_COLOUR), colour = NA)
      )
    ) +
    inset_frame(inset) +
    scale_fill_viridis_c(
      option = "magma", direction = -1, limits = log(range(SPILL_BREAKS) * c(0.5, 2.5)),
      breaks = log(SPILL_BREAKS), labels = scales::label_comma()(SPILL_BREAKS),
      oob = scales::squish, na.value = NA,
      name = "Average annual spill count (log-scale)",
      guide = guide_colorbar(
        order = 1, title.position = "top", title.hjust = 0.5,
        barwidth = grid::unit(4.3, "cm"), barheight = grid::unit(0.2, "cm"),
        frame.colour = NA, ticks.colour = "grey40"
      )
    ) +
    coord_sf_inset(inset = inset, expand = FALSE, clip = "off", datum = NA) +
    theme_district_map(family)
}


# ==============================================================================
# 4. Correlations
# ==============================================================================

# Spearman rank correlation between articles and spills, optionally partialled
# for district land area. Returns NA when any series is constant or effectively
# collinear with area.
district_correlation <- function(articles, spills, area = NULL) {
  variables <- list(articles, spills)
  if (!is.null(area)) variables <- c(variables, list(area))
  if (any(vapply(variables, n_distinct, integer(1)) < 2L)) return(NA_real_)
  r <- stats::cor(do.call(cbind, variables), method = "spearman")
  if (is.null(area)) return(r[1, 2])
  area_r <- r[1:2, 3]
  if (any(1 - abs(area_r) < .Machine$double.eps * 4)) return(NA_real_)
  (r[1, 2] - prod(area_r)) / sqrt(prod(1 - area_r^2))
}


# ==============================================================================
# 5. Execution
# ==============================================================================

main <- function(args = commandArgs(trailingOnly = TRUE), config = CONFIG) {
  check_required_packages(REQUIRED_PACKAGES)
  suppressPackageStartupMessages(library(dplyr))
  suppressPackageStartupMessages(library(sf))
  suppressPackageStartupMessages(library(ggplot2))
  suppressPackageStartupMessages(library(ggmapinset))
  config <- lexis_options(args, config)

  uk <- st_read(config$districts, quiet = TRUE) |>
    st_transform(27700) |>
    select(LAD25CD, LAD25NM)
  lad <- filter(uk, startsWith(LAD25CD, "E"))
  articles <- read_district_articles(config)
  spills <- lad |>
    left_join(read_district_spills(uk, config$data_dir), by = "LAD25CD") |>
    district_spill_measures() |>
    mutate(area = as.numeric(st_area(geometry)))

  family <- add_libertinus_font()
  showtext::showtext_auto()
  showtext::showtext_opts(dpi = PLOT_DPI)
  inset <- london_inset(lad)
  dir.create(config$output_dir, recursive = TRUE, showWarnings = FALSE)

  for (window in names(ARTICLE_WINDOWS)) {
    located <- filter(articles, year %in% ARTICLE_WINDOWS[[window]])
    save_map(
      plot_article_map(count_articles(lad, located), inset, family),
      paste0("lad_articles_", window), config$output_dir
    )
    message(
      window, ": ", n_distinct(located$article_id), " articles in ",
      n_distinct(located$LAD25CD), " of ", nrow(lad), " districts"
    )
  }
  save_map(plot_spill_map(spills, inset, family), "lad_spills_2021_2024", config$output_dir)

  # Spearman correlations over the spill years. Because larger districts tend to
  # have more of both, we also report the correlation net of land-area rank and
  # for spills per monitored overflow.
  comparison <- st_drop_geometry(spills) |>
    filter(!is.na(spills)) |>
    count_articles(filter(articles, year %in% SPILL_YEARS))
  rho <- with(comparison, district_correlation(articles, spills))
  rho_area <- with(comparison, district_correlation(articles, spills, area))
  monitored <- filter(comparison, with_data > 0)
  rho_intensity <- with(monitored, district_correlation(articles, spills_per_overflow))

  cat(sprintf(
    "Districts: %d (no spill data: %d)\nSpearman articles~spills: %.2f\n",
    nrow(comparison), sum(is.na(spills$spills)), rho
  ))
  cat(sprintf(
    "Net of district area: %.2f\nArticles~spills per observed overflow: %.2f (%d districts)\n",
    rho_area, rho_intensity, nrow(monitored)
  ))
  invisible(list(
    spills = st_drop_geometry(spills),
    comparison = comparison,
    rho = rho,
    rho_area = rho_area,
    rho_intensity = rho_intensity
  ))
}

if (sys.nframe() == 0L) main()
