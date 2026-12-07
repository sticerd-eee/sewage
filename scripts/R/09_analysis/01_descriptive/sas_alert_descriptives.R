# ==============================================================================
# Surfers Against Sewage (SAS) Alerts: Descriptive Statistics
# ==============================================================================
#
# Purpose: Describe the SAS notifications behind the public-attention measure:
#          sent by company and month (from 24 Sep 2024), reconstructed vs sent,
#          the reconstructed series, and SSRS locations with their subscribers.
#
# Author: Thoriq Akbar
# Date: 2026-11-02
# Date Modified: 2026-12-07
#
# Inputs:
#   - data/processed/sas/sas_locations.parquet
#   - data/processed/sas/sas_notifications.parquet
#   - data/processed/sas/sas_notifications_sent.parquet
#   - data/processed/sas/sas_national_monthly.parquet
#   - output/tables/sas_validation.csv
#
# Outputs:
#   - output/tables/sas_sent_by_company.tex
#   - output/tables/sas_validation.tex
#   - output/tables/sas_validation_by_company.tex
#   - output/tables/sas_notifications_by_year.tex
#   - output/tables/sas_subscribers_by_country.tex
#   - output/figures/sas_subscribers_map.pdf
#   - output/figures/sas_sent_monthly.pdf
#   - output/figures/sas_validation_monthly.pdf
#   - output/figures/sas_notifications_series.pdf
#   - output/figures/*_slide.pdf (smaller copies of each figure)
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
  "ggplot2",
  "here",
  "readr",
  "scales",
  "sf",
  "showtext",
  "sysfonts",
  "tidyr"
)


# ==============================================================================
# 1. Configuration
# ==============================================================================
# Geographic scope of the main national series (see clean_sas_alerts.R)
SCOPE <- "england"
SCOPE_COUNTRIES <- "England"
# Sent log starts 24 Sep 2024 and ends 2 Sep 2026: whole months are Oct 2024
# (month_id 46) to Aug 2026 (month_id 68)
SENT_MONTHS <- 46:68
SERIES_MONTHS <- 1:48  # Jan 2021 - Dec 2024, the regression period

PATH_SAS_DIR <- here::here("data", "processed", "sas")
PATH_NATIONS <- here::here(
  "data", "raw", "shapefiles", "UK_Nations", "CTRY_DEC_2024_UK_BGC.shp"
)
TABLES_DIR <- here::here("output", "tables")
FIGURES_DIR <- here::here("output", "figures")

PLOT_WIDTH <- 18 * 1.618  # cm
PLOT_HEIGHT <- 12         # cm
SAS_COLORS <- c(
  "Sent" = "#000004FF",
  "Reconstructed" = "#B63679FF",
  "Southern Water" = "#B63679FF",
  "Other companies" = "#51127CFF"
)


# ==============================================================================
# 2. Package Management
# ==============================================================================
check_required_packages(REQUIRED_PACKAGES)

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

showtext::showtext_auto()
showtext::showtext_opts(dpi = 300)
# Registered under the name the theme uses, so it works without a local install
sysfonts::font_add_google("Libertinus Serif", "Libertinus Serif", db_cache = FALSE)


# ==============================================================================
# 3. Helper Functions
# ==============================================================================
fmt_int <- function(x) {
  ifelse(is.na(x), "--", formatC(round(as.numeric(x)), format = "d", big.mark = ","))
}

fmt_dec <- function(x, digits = 2) {
  ifelse(is.na(x), "--", formatC(as.numeric(x), format = "f", digits = digits))
}

month_date <- function(month_id) {
  as.Date(sprintf(
    "%d-%02d-01", 2021L + (month_id - 1L) %/% 12L, (month_id - 1L) %% 12L + 1L
  ))
}

#' Wrap body rows in the project's talltblr layout, with an optional rule
#' above the last (total) row
write_talltblr <- function(path, caption, label, note, colspec, header, rows,
                           total_row = FALSE) {
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  n_cols <- length(strsplit(header, "&", fixed = TRUE)[[1]])
  n_rows <- length(rows) + 1L
  total_rule <- if (total_row) {
    paste0("hline{", n_rows, "}={1-", n_cols, "}{solid, black, 0.05em},")
  }
  tex_lines <- c(
    "\\begin{table}[H]",
    "\\centering",
    "\\begin{talltblr}[",
    paste0("caption={", caption, "},"),
    paste0("label={", label, "},"),
    paste0("note{}={\\footnotesize{\\textbf{Notes:} ", note, "}},"),
    "]{",
    "colsep=3pt,",
    "rowsep=0.5pt,",
    "cells={font=\\fontsize{10pt}{11pt}\\selectfont},",
    paste0("colspec={", colspec, "},"),
    paste0("hline{1}={1-", n_cols, "}{solid, black, 0.1em},"),
    paste0("hline{2}={1-", n_cols, "}{solid, black, 0.05em},"),
    total_rule,
    paste0("hline{", n_rows + 1L, "}={1-", n_cols, "}{solid, black, 0.1em},"),
    "}",
    header,
    rows,
    "\\end{talltblr}",
    "\\end{table}"
  )
  writeLines(tex_lines, path)
  cat("Wrote: ", path, "\n", sep = "")
}

#' Save the paper figure plus a smaller `_slide` copy so text stays legible
#' when the figure is shown on a beamer slide
save_figure <- function(plot, name, height = PLOT_HEIGHT, slide_size = c(16, 9),
                        width = PLOT_WIDTH) {
  dir.create(FIGURES_DIR, recursive = TRUE, showWarnings = FALSE)
  path <- file.path(FIGURES_DIR, name)
  ggsave(path, plot = plot, width = width, height = height, units = "cm")
  slide_path <- sub("\\.pdf$", "_slide.pdf", path)
  ggsave(slide_path, plot = plot, width = slide_size[1], height = slide_size[2], units = "cm")
  cat("Wrote: ", path, " (+ slide copy)\n", sep = "")
}

theme_pref <- theme_minimal() +
  theme(
    text = element_text(size = 9, family = "Libertinus Serif"),
    axis.title = element_text(face = "bold", size = 11, family = "Libertinus Serif"),
    axis.text = element_text(size = 9, family = "Libertinus Serif"),
    legend.text = element_text(size = 9, family = "Libertinus Serif"),
    strip.text = element_text(face = "bold", size = 10, family = "Libertinus Serif"),
    legend.position = "bottom",
    legend.title = element_blank(),
    panel.grid.minor = element_blank(),
    panel.grid.major = element_line(color = "gray95"),
    panel.background = element_rect(fill = "white", color = NA),
    plot.background = element_rect(fill = "white", color = NA)
  )


# ==============================================================================
# 4. Data Loading
# ==============================================================================
cat("Loading processed SAS data...\n")

sent <- arrow::read_parquet(file.path(PATH_SAS_DIR, "sas_notifications_sent.parquet")) |>
  filter(country %in% SCOPE_COUNTRIES)
reconstructed <- arrow::read_parquet(file.path(PATH_SAS_DIR, "sas_notifications.parquet")) |>
  filter(country %in% SCOPE_COUNTRIES)
national <- arrow::read_parquet(file.path(PATH_SAS_DIR, "sas_national_monthly.parquet")) |>
  filter(scope == SCOPE)
validation <- readr::read_csv(
  file.path(TABLES_DIR, "sas_validation.csv"), show_col_types = FALSE
)

cat(sprintf("  %d sent and %d reconstructed notifications in scope\n",
            nrow(sent), nrow(reconstructed)))


# ==============================================================================
# 5. Table: Notifications Sent by Water Company
# ==============================================================================
cat("\nBuilding sent-notification table...\n")

sent_window <- sent |> filter(month_id %in% SENT_MONTHS)

# First month with a sent notification. Some companies start late despite
# having spills (cause unknown).
first_month <- sent |>
  group_by(water_company) |>
  summarise(first_month = min(month_id), .groups = "drop")

by_company <- sent_window |>
  group_by(water_company) |>
  summarise(
    notifications = n(),
    locations = n_distinct(location_key),
    .groups = "drop"
  ) |>
  left_join(first_month, by = "water_company") |>
  mutate(
    per_location = notifications / locations,
    share = 100 * notifications / sum(notifications)
  ) |>
  arrange(desc(notifications))

cat(sprintf("  %d companies, %d notifications sent
",
            nrow(by_company), sum(by_company$notifications)))

total_row <- tibble(
  water_company = "Total",
  notifications = nrow(sent_window),
  locations = n_distinct(sent_window$location_key),
  first_month = NA_integer_,
  share = 100
) |>
  mutate(per_location = notifications / locations)

company_rows <- with(bind_rows(by_company, total_row), paste0(
  water_company, " & ", fmt_int(notifications), " & ", fmt_int(locations), " & ",
  fmt_dec(per_location, 1), " & ", fmt_dec(share, 1), " & ",
  ifelse(is.na(first_month), "", format(month_date(first_month), "%b %Y")), " \\\\"
))

write_talltblr(
  path = file.path(TABLES_DIR, "sas_sent_by_company.tex"),
  caption = "SAS Notifications Sent by Water Company (England, Oct 2024 -- Aug 2026)",
  label = "tab:sas-sent-by-company",
  note = paste(
    "Push notifications sent to SSRS app subscribers at locations in England,",
    "from SAS's dispatch log (whole months October 2024 to August 2026). The log",
    "starts on 24 September 2024. Locations are SSRS locations with at least",
    "one notification. First month is the first month with a sent notification",
    "for the company in the whole log, so it may precede October 2024. Sent",
    "notifications at river sites missing from the SSRS register are excluded."
  ),
  colspec = "l *{5}{X[c]}",
  header = paste(
    "{Water \\\\ company} & Notifications & Locations & {Per \\\\ location} &",
    "{Share \\\\ (\\%)} & {First \\\\ month} \\\\"
  ),
  rows = company_rows,
  total_row = TRUE
)


# ==============================================================================
# 6. Figure: Notifications Sent per Month
# ==============================================================================
cat("\nCreating sent-notification figure...\n")

sent_monthly <- sent_window |>
  mutate(group = if_else(water_company == "Southern Water", "Southern Water", "Other companies")) |>
  count(month_id, group) |>
  tidyr::complete(month_id = SENT_MONTHS, group, fill = list(n = 0L)) |>
  mutate(
    date = month_date(month_id),
    group = factor(group, levels = c("Other companies", "Southern Water"))
  )

p_sent <- ggplot(sent_monthly, aes(x = date, y = n, fill = group)) +
  geom_col(width = 25, just = 0) +
  scale_fill_manual(values = SAS_COLORS[c("Other companies", "Southern Water")]) +
  scale_x_date(date_breaks = "3 months", date_labels = "%b %Y") +
  labs(x = "Month", y = "Notifications sent") +
  theme_pref

save_figure(p_sent, "sas_sent_monthly.pdf")


# ==============================================================================
# 7. Validation: Reconstructed vs Sent
# ==============================================================================
cat("\nBuilding validation outputs...\n")

# 7.1 Overall table (all SSRS locations in the sent log) ----------------------
overall <- filter(validation, water_company == "All")
stopifnot(nrow(overall) == 1L)

validation_rows <- with(overall, paste0(
  fmt_int(n_reconstructed), " & ", fmt_int(n_sent), " & ", fmt_dec(ratio), " & ",
  fmt_dec(100 * recall, 1), " & ", fmt_dec(100 * precision, 1), " \\\\"
))

write_talltblr(
  path = file.path(TABLES_DIR, "sas_validation.tex"),
  caption = "Reconstructed vs Sent SAS Notifications (24 Sep 2024 -- 2 Sep 2026)",
  label = "tab:sas-validation",
  note = paste(
    "All notifications in SAS's dispatch log (England, Wales, Scotland). An",
    "alert stays live until 48 hours after a spill ends and a notification is",
    "sent only when no alert is live. Southern Water locations notify at most",
    "once per 24 hours. Recall: share of sent notifications with a",
    "reconstructed notification at the same location within 12 hours.",
    "Precision: share of reconstructed notifications with a sent notification",
    "at the same location within 12 hours. Ratio: reconstructed / sent.",
    "Some company-months have many spill events but almost no notification in",
    "the log. Their reconstructed notifications cannot match and lower",
    "precision. Sent notifications at river sites missing from the SSRS",
    "register never match."
  ),
  colspec = "*{5}{X[c]}",
  header = "Reconstructed & Sent & Ratio & {Recall \\\\ (\\%)} & {Precision \\\\ (\\%)} \\\\",
  rows = validation_rows
)

# 7.2 By company (appendix) ----------------------------------------------------
by_company_val <- validation |>
  filter(water_company != "All") |>
  arrange(desc(n_sent))

company_val_rows <- with(by_company_val, paste0(
  water_company, " & ", fmt_int(n_sent), " & ", fmt_int(n_reconstructed), " & ",
  fmt_dec(ratio), " & ", fmt_dec(100 * recall, 0), " & ",
  fmt_dec(100 * precision, 0), " \\\\"
))

write_talltblr(
  path = file.path(TABLES_DIR, "sas_validation_by_company.tex"),
  caption = "Reconstructed vs Sent SAS Notifications by Water Company",
  label = "tab:sas-validation-by-company",
  note = paste(
    "All notifications in SAS's dispatch log, 24 September 2024 to 2 September",
    "2026, including months before a company's first sent notification. Ratio:",
    "reconstructed / sent notifications. Recall and precision (\\%) use a",
    "12-hour matching window at the same location. Sent notifications at river",
    "sites missing from the SSRS register never match."
  ),
  colspec = "l *{5}{X[c]}",
  header = paste(
    "{Water \\\\ company} & Sent & Reconstructed & Ratio &",
    "{Recall \\\\ (\\%)} & {Precision \\\\ (\\%)} \\\\"
  ),
  rows = company_val_rows
)

# 7.3 Monthly figure (England) -------------------------------------------------
val_monthly <- bind_rows(
  sent_window |> count(month_id) |> mutate(series = "Sent"),
  reconstructed |> filter(month_id %in% SENT_MONTHS) |>
    count(month_id) |> mutate(series = "Reconstructed")
) |>
  tidyr::complete(month_id = SENT_MONTHS, series, fill = list(n = 0L)) |>
  mutate(
    date = month_date(month_id),
    series = factor(series, levels = c("Sent", "Reconstructed"))
  )

p_val <- ggplot(val_monthly, aes(x = date, y = n, color = series)) +
  geom_line(linewidth = 0.7) +
  scale_color_manual(values = SAS_COLORS[levels(val_monthly$series)]) +
  scale_x_date(date_breaks = "6 months", date_labels = "%b %Y") +
  labs(x = "Month", y = "Notifications (England)") +
  theme_pref

save_figure(p_val, "sas_validation_monthly.pdf", slide_size = c(12, 9))


# ==============================================================================
# 8. Reconstructed Series Used in the Regressions (2021-2024)
# ==============================================================================
cat("\nBuilding reconstructed-series outputs...\n")

series <- national |>
  filter(month_id %in% SERIES_MONTHS) |>
  arrange(month_id)

by_year <- series |>
  group_by(year) |>
  summarise(notifications = sum(notif_count), .groups = "drop") |>
  left_join(
    reconstructed |>
      filter(month_id %in% SERIES_MONTHS) |>
      group_by(year) |>
      summarise(
        locations = n_distinct(location_key),
        southern_share = 100 * mean(water_company == "Southern Water"),
        .groups = "drop"
      ),
    by = "year"
  ) |>
  mutate(cumulative = cumsum(notifications))

cat(sprintf("  %d-%d: %d reconstructed notifications
",
            min(by_year$year), max(by_year$year), sum(by_year$notifications)))

year_rows <- with(by_year, paste0(
  year, " & ", fmt_int(notifications), " & ", fmt_int(locations), " & ",
  fmt_dec(notifications / locations, 1), " & ", fmt_dec(southern_share, 1), " & ",
  fmt_int(cumulative), " \\\\"
))

write_talltblr(
  path = file.path(TABLES_DIR, "sas_notifications_by_year.tex"),
  caption = "Reconstructed SAS Notifications by Year (England)",
  label = "tab:sas-notifications-by-year",
  note = paste(
    "Notifications reconstructed from SAS spill records at SSRS locations in",
    "England. Locations: SSRS locations with at",
    "least one notification in the year. Cumulative: running total from",
    "January 2021, the basis of the attention measure."
  ),
  colspec = "l *{5}{X[c]}",
  header = paste(
    "Year & Notifications & Locations & {Per \\\\ location} &",
    "{Southern \\\\ share (\\%)} & Cumulative \\\\"
  ),
  rows = year_rows
)

series_long <- bind_rows(
  series |> transmute(month_id, value = notif_count,
                      panel = "Monthly notifications"),
  series |> transmute(month_id, value = log_cumulative_notif,
                      panel = "log (cumulative notifications since Jan 2021)")
) |>
  mutate(
    date = month_date(month_id),
    panel = factor(panel, levels = c(
      "Monthly notifications", "log (cumulative notifications since Jan 2021)"
    ))
  )

p_series <- ggplot(series_long, aes(x = date, y = value)) +
  geom_col(
    data = filter(series_long, panel == "Monthly notifications"),
    fill = SAS_COLORS[["Southern Water"]], width = 25, just = 0
  ) +
  geom_line(
    data = filter(series_long, panel != "Monthly notifications"),
    color = SAS_COLORS[["Sent"]], linewidth = 0.7
  ) +
  facet_wrap(~panel, ncol = 1, scales = "free_y") +
  scale_x_date(date_breaks = "6 months", date_labels = "%b %Y") +
  labs(x = "Month", y = NULL) +
  theme_pref

save_figure(p_series, "sas_notifications_series.pdf", height = 14, slide_size = c(16, 10))


# ==============================================================================
# 9. SSRS Locations and Subscribers (2026 Snapshot)
# ==============================================================================
cat("\nBuilding subscriber outputs...\n")

locations <- arrow::read_parquet(file.path(PATH_SAS_DIR, "sas_locations.parquet"))

# 9.1 Table by nation ----------------------------------------------------------
by_country <- locations |>
  group_by(country) |>
  summarise(
    locations = n(),
    bathing = sum(bathing_water),
    with_subs = sum(subs_2026 > 0),
    subscriptions = sum(subs_2026),
    median_subs = median(subs_2026[subs_2026 > 0]),
    .groups = "drop"
  ) |>
  arrange(desc(subscriptions))

cat(sprintf("  %d nations, %d locations, %d subscriptions
",
            nrow(by_country), sum(by_country$locations), sum(by_country$subscriptions)))

country_total <- locations |>
  summarise(
    country = "Total",
    locations = n(),
    bathing = sum(bathing_water),
    with_subs = sum(subs_2026 > 0),
    subscriptions = sum(subs_2026),
    median_subs = median(subs_2026[subs_2026 > 0])
  )

country_rows <- with(bind_rows(by_country, country_total), paste0(
  country, " & ", fmt_int(locations), " & ", fmt_int(bathing), " & ",
  fmt_int(with_subs), " & ", fmt_int(subscriptions), " & ", fmt_int(median_subs),
  " \\\\"
))

write_talltblr(
  path = file.path(TABLES_DIR, "sas_subscribers_by_country.tex"),
  caption = "SSRS Locations and Subscriptions by Nation (2026 Snapshot)",
  label = "tab:sas-subscribers-by-country",
  note = paste(
    "SSRS location register supplied by SAS (August 2026). Subscriptions:",
    "app subscriptions to a location. One user can subscribe to several",
    "locations, so they do not count people. Median: among locations with at",
    "least one subscription. No subscription history is available."
  ),
  colspec = "l *{5}{X[c]}",
  header = paste(
    "Nation & Locations & {Bathing \\\\ waters} & {With \\\\ subscribers} &",
    "Subscriptions & {Median per \\\\ location} \\\\"
  ),
  rows = country_rows,
  total_row = TRUE
)

# 9.2 Map ----------------------------------------------------------------------
nations <- sf::st_read(PATH_NATIONS, quiet = TRUE) |>
  sf::st_simplify(dTolerance = 500)

# Smallest counts drawn first so large locations stay visible on the coast
location_points <- locations |>
  sf::st_as_sf(coords = c("lon", "lat"), crs = 4326) |>
  sf::st_transform(sf::st_crs(nations)) |>
  arrange(subs_2026)

p_map <- ggplot() +
  geom_sf(data = nations, fill = "gray96", color = "gray70", linewidth = 0.2) +
  geom_sf(
    data = filter(location_points, subs_2026 == 0),
    shape = 21, size = 0.9, fill = NA, color = "gray55", stroke = 0.3
  ) +
  geom_sf(
    data = filter(location_points, subs_2026 > 0),
    aes(color = subs_2026), size = 1.3
  ) +
  scale_color_gradient(
    name = "Subscriptions (log scale)",
    low = "#F2C6DB", high = "#6B1442", trans = "log10",
    breaks = c(1, 10, 100, 1000, 10000), labels = scales::label_comma()
  ) +
  guides(color = guide_colorbar(barwidth = grid::unit(5, "cm"), title.position = "top")) +
  # Zoom to the locations (drops Shetland, which has none)
  coord_sf(
    datum = NA,
    xlim = sf::st_bbox(location_points)[c("xmin", "xmax")] + c(-30000, 30000),
    ylim = sf::st_bbox(location_points)[c("ymin", "ymax")] + c(-30000, 30000)
  ) +
  labs(x = NULL, y = NULL) +
  theme_pref +
  theme(legend.title = element_text(size = 9, family = "Libertinus Serif"))

save_figure(p_map, "sas_subscribers_map.pdf", width = 16, height = 22, slide_size = c(11, 14))

cat("\nScript completed successfully.\n")
