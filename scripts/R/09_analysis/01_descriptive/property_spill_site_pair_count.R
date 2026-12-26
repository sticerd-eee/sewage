# ==============================================================================
# Property - Spill Site Pairs Descriptive Statistics
# ==============================================================================
#
# Purpose: Generate a descriptive statistics table on property-storm overflow
#          pairings across distance radii (250m, 500m, 1,000m): linked
#          properties (and share of all transactions), distinct storm overflows,
#          mean pair distance, distribution of linked overflows per property,
#          and average weekly spills (mean and SD on the complete-exposure
#          subsample).
#
# Author: Alina Zeltikova; updated by Jacopo Olivieri
# Date: 2026-12-11
#
# Inputs:
#   - data/processed/analysis_datasets/cross_section/sales/prior_to_sale
#   - data/processed/analysis_datasets/cross_section/sales/prior_to_sale_site_group_pairs
#   - data/processed/analysis_datasets/cross_section/rentals/prior_to_rental
#   - data/processed/analysis_datasets/cross_section/rentals/prior_to_rental_site_group_pairs
#
# Outputs:
#   - output/tables/property_spill_site_pair_count.tex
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
  "here",
  "rlang"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(arrow)
  library(dplyr)
})

# ==============================================================================
# 1. Configuration & Paths
# ==============================================================================

PATH_SALES_RADIUS <- here::here(
  "data", "processed", "analysis_datasets", "cross_section", "sales", "prior_to_sale"
)
PATH_SALES_PAIRS <- here::here(
  "data", "processed", "analysis_datasets", "cross_section", "sales", "prior_to_sale_site_group_pairs"
)
PATH_RENTALS_RADIUS <- here::here(
  "data", "processed", "analysis_datasets", "cross_section", "rentals", "prior_to_rental"
)
PATH_RENTALS_PAIRS <- here::here(
  "data", "processed", "analysis_datasets", "cross_section", "rentals", "prior_to_rental_site_group_pairs"
)

OUTPUT_DIR <- here::here("output", "tables")
if (!dir.exists(OUTPUT_DIR)) {
  dir.create(OUTPUT_DIR, recursive = TRUE)
}
OUTPUT_PATH <- file.path(OUTPUT_DIR, "property_spill_site_pair_count.tex")

# ==============================================================================
# 2. Helper Functions
# ==============================================================================

load_radius_summary <- function(radius_path, label) {
  rad_dat <- arrow::open_dataset(radius_path) |>
    select(radius, n_spill_sites, spill_count_weekly_avg) |>
    collect()

  totals <- rad_dat |>
    summarise(
      total_n = n(),
      linked_n = sum(n_spill_sites > 0L),
      complete_n = sum(n_spill_sites > 0L & !is.na(spill_count_weekly_avg)),
      mean_weekly_spills = mean(
        spill_count_weekly_avg[n_spill_sites > 0L],
        na.rm = TRUE
      ),
      sd_weekly_spills = sd(
        spill_count_weekly_avg[n_spill_sites > 0L],
        na.rm = TRUE
      ),
      .by = radius
    ) |>
    arrange(radius)

  if (n_distinct(totals$total_n) != 1L) {
    stop(label, " total transaction counts differ across radii.", call. = FALSE)
  }

  totals
}

compute_pair_summary <- function(pairs_path, radius_path, id_col, label) {
  cat("Loading ", label, " datasets...\n", sep = "")
  id_sym <- rlang::sym(id_col)

  rad_summary <- load_radius_summary(radius_path, label)
  total_n <- rad_summary$total_n[[1L]]

  pairs <- arrow::open_dataset(pairs_path) |>
    select(radius, all_of(id_col), site_id, distance_m) |>
    collect()

  counts <- pairs |>
    summarise(
      n_properties = n_distinct(!!id_sym),
      n_sites = n_distinct(site_id),
      mean_distance = mean(distance_m),
      .by = radius
    )

  sites_per_prop <- pairs |>
    summarise(n_sites = n_distinct(site_id), .by = c(radius, !!id_sym)) |>
    summarise(
      mean_sites = mean(n_sites),
      median_sites = median(n_sites),
      share_one = mean(n_sites == 1L),
      share_two = mean(n_sites == 2L),
      share_three = mean(n_sites == 3L),
      share_gt_three = mean(n_sites > 3L),
      .by = radius
    )

  summary_tbl <- counts |>
    left_join(rad_summary, by = "radius") |>
    left_join(sites_per_prop, by = "radius") |>
    arrange(radius) |>
    mutate(share_of_all = n_properties / total_n)

  # Consistency checks
  if (!identical(as.integer(summary_tbl$n_properties), as.integer(summary_tbl$linked_n))) {
    stop(
      label, " linked property counts do not match between radius and pair datasets.",
      call. = FALSE
    )
  }
  share_sums <- summary_tbl$share_one +
    summary_tbl$share_two +
    summary_tbl$share_three +
    summary_tbl$share_gt_three
  if (any(abs(share_sums - 1) > 1e-9)) {
    stop(label, " site-count shares do not sum to 1.", call. = FALSE)
  }

  list(total_n = total_n, summary = summary_tbl)
}

fmt_int <- function(x) {
  formatC(round(as.numeric(x)), format = "d", big.mark = ",")
}

fmt_dec <- function(x, digits = 2L) {
  formatC(as.numeric(x), format = "f", digits = digits)
}

fmt_pct <- function(x, digits = 1L) {
  paste0(formatC(100 * as.numeric(x), format = "f", digits = digits), "\\%")
}

make_rows <- function(df) {
  vapply(seq_len(nrow(df)), function(i) {
    r <- df[i, ]
    paste0(
      "\\quad ", fmt_int(r$radius), " & ",
      fmt_int(r$mean_distance), " & ",
      fmt_int(r$n_properties), " (", fmt_pct(r$share_of_all), ") & ",
      fmt_int(r$n_sites), " & ",
      fmt_dec(r$mean_sites, digits = 1L), " & ",
      fmt_dec(r$median_sites, digits = 1L), " & ",
      fmt_pct(r$share_one), " & ",
      fmt_pct(r$share_two), " & ",
      fmt_pct(r$share_three), " & ",
      fmt_pct(r$share_gt_three), " & ",
      fmt_dec(r$mean_weekly_spills, digits = 1L), " (",
      fmt_dec(r$sd_weekly_spills, digits = 1L), ")",
      " \\\\"
    )
  }, character(1L))
}

# ==============================================================================
# 3. Compute Summaries
# ==============================================================================

sales_res <- compute_pair_summary(
  pairs_path = PATH_SALES_PAIRS,
  radius_path = PATH_SALES_RADIUS,
  id_col = "house_id",
  label = "sales"
)

rentals_res <- compute_pair_summary(
  pairs_path = PATH_RENTALS_PAIRS,
  radius_path = PATH_RENTALS_RADIUS,
  id_col = "rental_id",
  label = "rentals"
)

cat("\nSales summary (N =", fmt_int(sales_res$total_n), "):\n")
print(sales_res$summary)

cat("\nRentals summary (N =", fmt_int(rentals_res$total_n), "):\n")
print(rentals_res$summary)

# ==============================================================================
# 4. Export LaTeX Table
# ==============================================================================

rows_sales <- make_rows(sales_res$summary)
rows_rentals <- make_rows(rentals_res$summary)

panel_a_header <- paste0(
  "\\SetCell[c=11]{l} \\textbf{Panel A: Sales (2021--2024; $N =$ ",
  fmt_int(sales_res$total_n),
  ")} & & & & & & & & & & \\\\"
)

panel_b_header <- paste0(
  "\\SetCell[c=11]{l} \\textbf{Panel B: Rentals (2021--2023; $N =$ ",
  fmt_int(rentals_res$total_n),
  ")} & & & & & & & & & & \\\\"
)

property_spill_site_pair_count <- c(
  "\\begin{table}[H]",
  "\\centering",
  "\\begin{talltblr}[",
  "caption={Property--Spill Site Pairs},",
  "label={tab:property_site_counts},",
  "]{",
  "width=\\linewidth,",
  "hspan=even,",
  "colsep=2pt,",
  "rowsep=1pt,",
  "cells={font=\\fontsize{8pt}{9pt}\\selectfont},",
  "colspec={l c c c *{6}{X[c]} c},",
  "hline{1}={1-11}{solid, black, 0.1em},",
  "hline{3}={3-4}{solid, black, 0.05em},",
  "hline{3}={5-6}{solid, black, 0.05em},",
  "hline{3}={7-10}{solid, black, 0.05em},",
  "hline{3}={11-11}{solid, black, 0.05em, l=-0.5},",
  "hline{3}={4}{solid, black, 0.05em, r=-0.5},",
  "hline{3}={5}{solid, black, 0.05em, l=-0.5},",
  "hline{3}={6}{solid, black, 0.05em, r=-0.5},",
  "hline{3}={7}{solid, black, 0.05em, l=-0.5},",
  "hline{3}={10}{solid, black, 0.05em, r=-0.5},",
  "hline{4}={1-11}{solid, black, 0.05em},",
  "hline{5}={1-11}{solid, black, 0.05em},",
  "hline{8}={1-11}{solid, black, 0.05em},",
  "hline{9}={1-11}{solid, black, 0.05em},",
  "hline{12}={1-11}{solid, black, 0.1em}",
  "}",
  "& & \\SetCell[c=2, r=2]{c} Observations & & \\SetCell[c=2]{c} Spill Site Count & & \\SetCell[c=4]{c} Share of Linked Properties & & & & Weekly Spills \\\\",
  "& Mean & & & \\SetCell[c=2]{c} per Property & & \\SetCell[c=4]{c} (\\# of Spill Sites) & & & & per Property \\\\",
  "Radius (m) & Dist.\\ (m) & \\# Properties (\\%) & \\# Spill Sites & Mean & Median & One & Two & Three & {$>$Three} & Mean (SD) \\\\",
  panel_a_header,
  rows_sales,
  panel_b_header,
  rows_rentals,
  "\\end{talltblr}",
  "\\end{table}"
)

writeLines(property_spill_site_pair_count, OUTPUT_PATH)
cat("\nWrote LaTeX table to ", OUTPUT_PATH, "\n", sep = "")
