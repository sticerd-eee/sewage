# ==============================================================================
# Remaining Variation in the Annual Repeat-Property Event Study
# ==============================================================================
#
# Purpose: Measure how much variation in each Near x year indicator of the
#          full-history repeat-property sales event study (1995-2024, 0-500m
#          vs 1000-2000m, 2019 reference) remains after conditioning on all
#          other annual interactions and the fixed effects. The baseline
#          fixed effects (property, year-month and MSOA x year) are compared
#          with the type robustness set, which adds type x year. For
#          interaction j the conditional residual sum of squares is
#          1 / [(X'X)^-1]_jj on the fixed-effect-demeaned regressors. Both
#          specifications divide by the same total centred sum of squares of
#          the indicator, n_near * (1 - n_near / N). This measures statistical
#          variation retained, not identification.
#
# Author: Jacopo Olivieri
# Date: 2026-12-01
#
# Inputs:
#   - scripts/R/09_analysis/05_news/attention_repeat_sample_utils.R
#     (and the data/processed inputs of did_attention_repeat_extensive.R)
#   - output/tables/es_attention_repeat_annual.csv
#       Written by es_attention_repeat_annual.R, which must run first. The
#       refitted coefficients are checked against it.
#
# Outputs:
#   - output/tables/event_study_variation.tex
#       Frame app-pa-event-variation (slides/meetings/261022_meeting.tex)
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Install project dependencies with `rv sync`.",
       call. = FALSE)
}
source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
REQUIRED_PACKAGES <- c("arrow", "data.table", "fixest", "here")
check_required_packages(REQUIRED_PACKAGES)
source(here::here("scripts", "R", "09_analysis", "05_news",
                  "attention_repeat_sample_utils.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  annual_path = here::here("output", "tables", "es_attention_repeat_annual.csv"),
  output_path = here::here("output", "tables", "event_study_variation.tex"),
  sample = "sales_full",
  # 2019 is the year before the Environment Agency first made the EDM
  # dataset available.
  reference_year = 2019L,
  fixed_effects = c("baseline", "type_year"),
  # Years up to this one fill the left half of the table.
  left_last_year = 2009L,
  # Largest allowed gap between the refitted and the exported coefficients.
  coefficient_tolerance = 1e-8
)


# ==============================================================================
# 2. Conditional Variation
# ==============================================================================

# Conditional sum of squares of each Near x year indicator under one
# fixed-effect set. The refit must reproduce the exported coefficients.
conditional_variation <- function(data, fixed_effects, annual) {
  formula <- stats::as.formula(paste0(
    "log_price ~ i(year, near_bin, ref = ", CONFIG$reference_year, ") | ",
    ATTENTION_REPEAT_FIXED_EFFECTS[[fixed_effects]]
  ))
  fit <- fixest::feols(formula, data = data, vcov = "iid", demeaned = TRUE,
                       mem.clean = TRUE)
  stopifnot(stats::nobs(fit) == nrow(data), all(fit$iterations < fit$fixef.iter))
  years <- as.integer(sub("year::([0-9]+):near_bin", "\\1", names(stats::coef(fit))))
  model_id <- paste(CONFIG$sample, fixed_effects, sep = "_")
  reported <- annual[model == model_id]
  stopifnot(nrow(reported) == length(years) + 1L)
  gap <- abs(stats::coef(fit) - reported$estimate[match(years, reported$year)])
  stopifnot(max(gap) < CONFIG$coefficient_tolerance)
  conditional_ss <- 1 / diag(solve(crossprod(fit$X_demeaned)))
  stopifnot(all(is.finite(conditional_ss)), all(conditional_ss > 0))
  data.table::data.table(year = years, fixed_effects = fixed_effects,
                         conditional_ss = unname(conditional_ss))
}

remaining_variation <- function(data) {
  annual <- data.table::fread(CONFIG$annual_path)
  variation <- data.table::rbindlist(lapply(CONFIG$fixed_effects, function(fixed_effects) {
    cat(sprintf("Fitting %s fixed effects\n", fixed_effects))
    result <- conditional_variation(data, fixed_effects, annual)
    gc()
    result
  }))
  near_counts <- data[near_bin == 1, .(n_near = .N), by = year]
  variation <- merge(variation, near_counts, by = "year")
  variation[, total_ss := n_near * (1 - n_near / nrow(data))]
  variation[, percent := 100 * conditional_ss / total_ss]
  variation <- data.table::dcast(variation, year + n_near + total_ss ~ fixed_effects,
                                 value.var = c("conditional_ss", "percent"))
  stopifnot(nrow(variation) == data.table::uniqueN(data$year) - 1L,
            all(variation$percent_baseline <= 100), all(variation$percent_type_year > 0),
            all(variation$percent_type_year <= variation$percent_baseline))
  variation
}


# ==============================================================================
# 3. Table Export
# ==============================================================================

format_variation_cells <- function(row) {
  sprintf("%d & %.2f & %.2f", row$year, row$percent_baseline, row$percent_type_year)
}

write_variation_table <- function(variation, path) {
  left <- variation[year <= CONFIG$left_last_year]
  right <- variation[year > CONFIG$left_last_year]
  stopifnot(nrow(left) >= nrow(right))
  rows <- vapply(seq_len(nrow(left)), function(i) {
    right_cells <- if (i <= nrow(right)) format_variation_cells(right[i]) else " & & "
    paste0(format_variation_cells(left[i]), " & ", right_cells, " \\\\")
  }, character(1))
  header <- paste("Year & Baseline (\\%) & + Type $\\times$ year (\\%)",
                  "& Year & Baseline (\\%) & + Type $\\times$ year (\\%) \\\\")
  lines <- c("\\begin{tabular}{rrr@{\\hspace{0.8cm}}rrr}", "\\toprule", header,
             "\\midrule", rows, "\\bottomrule", "\\end{tabular}")
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  writeLines(lines, path)
  cat(sprintf("LaTeX table exported to: %s\n", path))
  invisible(path)
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function() {
  cat("Building repeat-property sample...\n")
  data <- build_attention_repeat_samples(CONFIG$sample)[[CONFIG$sample]]
  variation <- remaining_variation(data)
  rm(data)
  gc()
  cat(sprintf("Remaining variation: baseline %.2f-%.2f%%, type x year %.2f-%.2f%%\n",
              min(variation$percent_baseline), max(variation$percent_baseline),
              min(variation$percent_type_year), max(variation$percent_type_year)))
  write_variation_table(variation, CONFIG$output_path)
  invisible(variation)
}

if (sys.nframe() == 0) {
  main()
}
