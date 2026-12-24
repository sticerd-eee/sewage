# ==============================================================================
# Cross-Radius Robustness Table Utilities
# ==============================================================================
#
# Purpose: Build the table comparing headline estimates across house-to-overflow
#          radii, shared by the hedonic and public-attention analyses.
#
# Author: Jacopo Olivieri
# Date: 2026-06-16
#
# ==============================================================================

if (!exists("fit_tblr_latex", mode = "function")) {
  source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
}

# One column per radius, sales then rentals, and one panel each for the headline
# column under MSOA and LSOA effects. modelsummary cannot emit column spanners
# and row panels in a single call, so it builds the panels and
# tinytable::group_tt() adds the spanners.
#
# `models_by_radius`: list named "250m", "500m", and so on. Each element holds
#   the fitted models `sale_msoa`, `sale_lsoa`, `rent_msoa`, and `rent_lsoa`.
# `coef_map`: named vector with the single term to report.
# `custom_notes`: full `note{}={...},` string for sub(), with each literal
#   backslash written as four.
# `escape`: FALSE when the `coef_map` labels contain LaTeX math.
write_radius_robustness_table <- function(models_by_radius,
                                          radii,
                                          coef_map,
                                          custom_notes,
                                          label,
                                          title,
                                          output_path,
                                          escape = TRUE) {
  rad_names <- paste0(radii, "m")
  n_rad <- length(radii)

  # Sales models then rental models, by radius, for one location effect.
  grab <- function(fe) {
    sales <- lapply(rad_names, function(r) models_by_radius[[r]][[paste0("sale_", fe)]])
    rents <- lapply(rad_names, function(r) models_by_radius[[r]][[paste0("rent_", fe)]])
    stats::setNames(c(sales, rents), c(rad_names, rad_names))
  }

  panels <- list(
    "Property controls + MSOA FE + year FE" = grab("msoa"),
    "Property controls + LSOA FE + year FE" = grab("lsoa")
  )

  tab <- modelsummary::modelsummary(
    panels,
    shape = "rbind",
    output = "tinytable",
    estimate = "{estimate}{stars}",
    statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table,
    coef_map = coef_map,
    gof_map = tibble::tribble(
      ~raw  , ~clean         , ~fmt,
      "nobs", "Observations" ,    0
    ),
    escape = escape,
    notes = " ",
    title = title
  )

  # Market spanners over the radius columns.
  tab <- tinytable::group_tt(tab, j = list(
    "House Sales"   = 2:(1 + n_rad),
    "House Rentals" = (2 + n_rad):(1 + 2 * n_rad)
  ))

  tmp <- tempfile(fileext = ".tex")
  tinytable::save_tt(tab, tmp, overwrite = TRUE)
  latex <- paste(readLines(tmp), collapse = "\n")

  latex <- fit_tblr_latex(
    latex,
    label = label,
    notes = custom_notes
  )

  writeLines(latex, output_path)
  invisible(output_path)
}
