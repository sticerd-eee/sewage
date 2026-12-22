# ==============================================================================
# Upstream vs. Downstream Fixed-Effects Specification Grid
# ==============================================================================
#
# Purpose: Estimate upstream and downstream spill-exposure regressions (nearest,
#          inverse-distance weighted, and 250 m distance bins) across the
#          location FE x time controls grid with four SE types and joint FWL
#          variation diagnostics.
#
# Author: Jacopo Olivieri
# Date: 2026-12-15
#
# Inputs:
#   - docs/reports/2026-12-15-001-upstream-downstream-fe-specifications/samples.R
#   - docs/reports/_fe_grid_utils.R
#   - Underlying property, river-distance, and spill-exposure datasets loaded by samples.R
#
# Outputs:
#   - docs/reports/2026-12-15-001-upstream-downstream-fe-specifications/results/
#     {nearest,weighted}_{250,500,1000}{,_12m}.json and bins_250{,_12m}.json
#
# Usage: Rscript docs/reports/2026-12-15-001-upstream-downstream-fe-specifications/estimate.R [prior|12m]
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Run `rv sync` first.", call. = FALSE)
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "data.table",
  "dplyr",
  "fixest",
  "forcats",
  "here",
  "jsonlite",
  "rio"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(dplyr)
  library(fixest)
  library(here)
})


# ==============================================================================
# 1. Configuration
# ==============================================================================

REPORT <- here("docs", "reports", "2026-12-15-001-upstream-downstream-fe-specifications")
source(here("scripts", "R", "utils", "district_utils.R"), local = TRUE)
source(here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here("docs", "reports", "_fe_grid_utils.R"), local = TRUE)
source(file.path(REPORT, "samples.R"), local = TRUE)


# ==============================================================================
# 2. Contrast & FWL Variation Helpers
# ==============================================================================

# Each column selects one coefficient or the within-bin difference (`terms` alternates up, down).
contrasts_for <- function(terms) {
  up <- seq(1L, length(terms), by = 2L)
  I <- diag(length(terms))
  cbind(
    I[, up, drop = FALSE],
    I[, up + 1L, drop = FALSE],
    I[, up, drop = FALSE] - I[, up + 1L, drop = FALSE]
  )
}

# After absorbing the fixed effects, X includes every remaining regressor.
# Multi-contrast FWL projection r = X (X'X)^-1 C diag(s) residualises [up, down, up - down]
# jointly; for c = (1, -1) this partials total exposure out of (U - D)/2.
variation_contrasts <- function(m, d, terms, C) {
  X <- as.matrix(m$X_demeaned)[, names(coef(m)), drop = FALSE]
  B <- solve(crossprod(X))[, terms, drop = FALSE] %*% C
  ss <- 1 / colSums(C * B[terms, , drop = FALSE])
  r <- X %*% sweep(B, 2, ss, "*")
  check <- drop(crossprod(m$y_demeaned, r)) / ss
  stopifnot(all(ss > 0), max(abs(check - drop(coef(m)[terms] %*% C))) < 1e-6)

  ids <- obs(m)
  raw <- as.matrix(d[ids, terms, drop = FALSE]) %*% C
  spatial <- m$fixef_id[grepl("lad|msoa|lsoa", names(m$fixef_id))]
  weights <- rowsum(r^2, d$property[ids], reorder = FALSE)
  mixed <- vapply(seq_len(ncol(C)), function(j) {
    if (!length(spatial)) return(1)
    # A tie in the difference view counts towards neither sign.
    x <- raw[, j]
    other <- if (any(C[, j] < 0)) x < 0 else x == 0
    keep <- rep(TRUE, length(x))
    for (group in spatial) {
      n <- max(group)
      both <- tabulate(group[x > 0], n) > 0L & tabulate(group[other], n) > 0L
      keep <- keep & both[group]
    }
    sum(r[keep, j]^2) / ss[j]
  }, numeric(1))

  data.frame(
    ss_resid = ss,
    properties = nrow(weights),
    properties_eff = ss^2 / colSums(weights^2),
    properties_80 = apply(weights, 2, function(w) {
      which(cumsum(sort(w, decreasing = TRUE)) >= 0.8 * sum(w))[1]
    }),
    share_mixed = mixed
  )
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

estimate_spec <- function(d, panel, key, ctl, ln, tn) {
  bins <- key == "bins_250"
  terms <- if (bins) paste0(c("up", "down"), rep(1:4, each = 2)) else c("up", "down")
  rhs <- c(
    terms,
    if (startsWith(key, "nearest")) c("dist_up", "dist_down"),
    if (ctl) UPDOWN_CONTROLS[[panel]],
    if (startsWith(tn, "Linear trend")) "trend"
  )
  fs <- fe_grid_fe_str(ln, tn, FE_GRID_LOC_TERMS_LAD, FE_GRID_TIME_TERMS_HEDONIC)
  fml <- as.formula(paste(
    "log_price ~", paste(rhs, collapse = " + "),
    if (nzchar(fs)) paste("|", fs)
  ))
  # Capture fixest's finite-sample Conley PSD eigenvalue repair into `conley_adjusted`
  # and muffle only that warning so batch logs stay readable while surfacing the flag in JSON.
  conley_adjusted <- FALSE
  m <- withCallingHandlers(
    feols(fml, d, vcov = spatial_vcov(), demeaned = TRUE, mem.clean = TRUE, notes = FALSE),
    warning = function(w) {
      if (grepl("not positive definite and was 'fixed'", conditionMessage(w), fixed = TRUE)) {
        conley_adjusted <<- TRUE
        invokeRestart("muffleWarning")
      }
    }
  )
  fe_grid_check_converged(m)
  stopifnot(all(terms %in% names(coef(m))), is.null(m$collin.var))

  C <- contrasts_for(terms)
  b <- drop(coef(m)[terms] %*% C)
  out <- data.frame(
    panel = panel, controls = ctl, location = ln, time = tn,
    bin = if (bins) 1:4 else 0L,
    term = rep(c("up", "down", "diff"), each = length(terms) / 2),
    n = nobs(m), coef = b, conley_adjusted = conley_adjusted,
    variation_contrasts(m, d, terms, C)
  )
  covs <- list(
    conley = vcov(m), robust = vcov(m, "hetero"),
    msoa = vcov(m, ~msoa), lsoa = vcov(m, ~lsoa)
  )
  for (method in names(covs)) {
    V <- covs[[method]]
    # Includes the covariance between the two directions.
    s <- sqrt(colSums(C * (V[terms, terms] %*% C)))
    out[[paste0("se_", method)]] <- s
    out[[paste0("p_", method)]] <- 2 * pt(-abs(b / s), df = attr(V, "df.t"))
  }
  out
}

run_grid <- function(d, panel, key, specs) {
  message(panel, " ", key, " (", nrow(d), " transactions)")
  rows <- vector("list", nrow(specs))
  for (i in seq_len(nrow(specs))) {
    s <- specs[i]
    rows[[i]] <- estimate_spec(d, panel, key, s$controls, s$location, s$time)
  }
  bind_rows(rows)
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function() {
  # "12m" measures exposure over the 365 days before transactions from 2022 onward.
  window <- match.arg(c(commandArgs(trailingOnly = TRUE), "prior")[1], c("prior", "12m"))
  specs <- fe_grid_specs(FE_GRID_LOC_TERMS_LAD, FE_GRID_TIME_TERMS_HEDONIC)
  sales <- samples("Sales", window)
  rentals <- samples("Rentals", window)
  for (key in names(sales)) {
    grid <- bind_rows(
      run_grid(sales[[key]], "Sales", key, specs),
      run_grid(rentals[[key]], "Rentals", key, specs)
    )
    file <- paste0(key, if (window == "12m") "_12m", ".json")
    jsonlite::write_json(grid, file.path(REPORT, "results", file), digits = NA, na = "null")
  }
}

if (sys.nframe() == 0L) main()
