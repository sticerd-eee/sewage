# How do the upstream and downstream spill exposure coefficients, and their
# difference, move with the fixed effects?
report <- here::here("docs", "reports", "2026-12-15-001-upstream-downstream-fe-specifications")
source(file.path(report, "samples.R"))

time_fe <- c(
  "None" = "", "Linear trend" = "", "Linear trend + calendar quarter" = "cq",
  "Year" = "year", "Year-quarter" = "yq", "Year-month" = "ym",
  "Year + calendar quarter" = "year + cq", "Year + calendar month" = "year + cm",
  "LAD x year" = "lad^year", "LAD x year-quarter" = "lad^yq", "LAD x year-month" = "lad^ym",
  "LAD x year + calendar quarter" = "lad^year + cq",
  "LAD x year + LAD x calendar quarter" = "lad^year + lad^cq",
  "LAD x year + LAD x calendar month" = "lad^year + lad^cm",
  "MSOA x year-quarter" = "msoa^yq"
)
loc_fe <- c("None" = "", "LAD" = "lad", "MSOA" = "msoa", "LSOA" = "lsoa")

# Place an area-by-time specification in the first column it absorbs,
# omitting the redundant location effect from the model.
skip <- function(ln, tn) {
  grepl(" x ", tn) && match(ln, names(loc_fe)) < match(sub(" x .*", "", tn), names(loc_fe))
}
loc_for <- function(ln, tn) if (startsWith(tn, paste0(ln, " x "))) "" else loc_fe[[ln]]
fe_str <- function(l, t) {
  x <- c(l, t)
  x <- x[x != ""]
  if (length(x)) paste("|", paste(x, collapse = " + ")) else ""
}

# Each column selects one coefficient or the within-bin difference.
contrasts_for <- function(terms) {
  up <- seq(1L, length(terms), by = 2L)
  I <- diag(length(terms))
  cbind(I[, up, drop = FALSE], I[, up + 1L, drop = FALSE],
        I[, up, drop = FALSE] - I[, up + 1L, drop = FALSE])
}

# After absorbing the fixed effects, X includes every remaining regressor.
# For contrast c, X (X'X)^-1 c divided by c'(X'X)^-1 c is the residualised
# regressor. For c = (1,-1) this partials total exposure out of (U-D)/2.
variation <- function(m, d, terms, C) {
  X <- m$X_demeaned[, names(coef(m)), drop = FALSE]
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
      both <- tabulate(group[x > 0], n) > 0 & tabulate(group[other], n) > 0
      keep <- keep & both[group]
    }
    sum(r[keep, j]^2) / ss[j]
  }, numeric(1))
  data.frame(ss_resid = ss, properties = nrow(weights),
             properties_eff = ss^2 / colSums(weights^2),
             properties_80 = apply(weights, 2, function(w) {
               which(cumsum(sort(w, decreasing = TRUE)) >= 0.8 * sum(w))[1]
             }),
             share_mixed = mixed)
}

estimate <- function(d, panel, key, ctl, ln, tn) {
  bins <- key == "bins_250"
  terms <- if (bins) paste0(c("up", "down"), rep(1:4, each = 2)) else c("up", "down")
  rhs <- c(terms, if (startsWith(key, "nearest")) c("dist_up", "dist_down"),
           if (ctl) controls[[panel]], if (startsWith(tn, "Linear trend")) "trend")
  fs <- fe_str(loc_for(ln, tn), time_fe[[tn]])
  fml <- as.formula(paste("log_price ~", paste(rhs, collapse = " + "), fs))
  conley_adjusted <- FALSE
  m <- withCallingHandlers(
    feols(fml, d, vcov = spatial_vcov(), demeaned = TRUE, notes = FALSE),
    warning = function(w) {
      if (grepl("not positive definite and was 'fixed'", conditionMessage(w), fixed = TRUE)) {
        conley_adjusted <<- TRUE
        invokeRestart("muffleWarning")
      }
    }
  )
  C <- contrasts_for(terms)
  b <- drop(coef(m)[terms] %*% C)
  out <- data.frame(panel = panel, controls = ctl, location = ln, time = tn,
                    bin = if (bins) 1:4 else 0L,
                    term = rep(c("up", "down", "diff"), each = length(terms)/2),
                    n = nobs(m), coef = b, conley_adjusted = conley_adjusted,
                    variation(m, d, terms, C))
  covs <- list(conley = vcov(m), robust = vcov(m, "hetero"),
               msoa = vcov(m, ~msoa), lsoa = vcov(m, ~lsoa))
  for (method in names(covs)) {
    V <- covs[[method]]
    # Includes the covariance between the two directions.
    s <- sqrt(colSums(C * (V[terms, terms] %*% C)))
    out[[paste0("se_", method)]] <- s
    out[[paste0("p_", method)]] <- 2 * pt(-abs(b / s), df = attr(V, "df.t"))
  }
  out
}

run_grid <- function(d, panel, key) {
  message(panel, " ", key, " (", nrow(d), " transactions)")
  rows <- list()
  for (ctl in c(TRUE, FALSE)) for (ln in names(loc_fe)) for (tn in names(time_fe)) {
    if (skip(ln, tn)) next
    rows[[length(rows) + 1L]] <- estimate(d, panel, key, ctl, ln, tn)
  }
  bind_rows(rows)
}

# "12m" measures exposure over the 365 days before transactions from 2022 onward.
window <- match.arg(c(commandArgs(trailingOnly = TRUE), "prior")[1], c("prior", "12m"))
sales <- samples("Sales", window)
rentals <- samples("Rentals", window)
for (key in names(sales)) {
  grid <- bind_rows(run_grid(sales[[key]], "Sales", key),
                    run_grid(rentals[[key]], "Rentals", key))
  file <- paste0(key, if (window == "12m") "_12m", ".json")
  jsonlite::write_json(grid, file.path(report, "results", file), digits = NA)
}
