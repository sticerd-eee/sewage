# Independent check of columns 6 and 12 for all distances and bins.
# Refit with the total and half-difference in place of each directional pair.
report <- here::here("docs", "reports", "2026-12-15-001-upstream-downstream-fe-specifications")
source(file.path(report, "samples.R"))

check_difference <- function(d, panel, key, band, saved) {
  suffix <- if (band) band else ""
  u <- d[[paste0("up", suffix)]]
  v <- d[[paste0("down", suffix)]]
  d$delta <- (u - v) / 2
  d$total <- u + v
  other <- if (band) paste0(c("up", "down"), rep(setdiff(1:4, band), each = 2))
  terms <- c("total", other, if (startsWith(key, "nearest")) c("dist_up", "dist_down"),
             controls[[panel]])
  rhs <- paste(paste(terms, collapse = " + "), "| lsoa + lad^year + cq")
  m <- feols(as.formula(paste("log_price ~ delta +", rhs)), d, vcov = "hetero", notes = FALSE)
  r <- saved[saved$term == "diff" & saved$panel == panel & saved$bin == band &
             saved$controls & saved$time == "LAD x year + calendar quarter" &
             saved$location == "LSOA", ]
  dd <- d[obs(m), ]
  e <- resid(feols(as.formula(paste("delta ~", rhs)), dd, fixef.rm = "none"))
  w <- sort(rowsum(e^2, dd$property)[, 1], decreasing = TRUE)
  both <- function(f) {
    ave(sign(dd$delta), f, FUN = function(z) any(z > 0) & any(z < 0)) > 0
  }
  keep <- both(dd$lsoa) & both(interaction(dd$lad, dd$year, drop = TRUE))
  stopifnot(nrow(r) == 1, r$n == nrow(dd), abs(r$coef - coef(m)["delta"]) < 1e-7,
            abs(r$se_robust - se(m)["delta"]) < 1e-7,
            abs(r$ss_resid / sum(w) - 1) < 1e-6,
            abs(r$properties_eff / (sum(w)^2 / sum(w^2)) - 1) < 1e-6,
            r$properties_80 == which(cumsum(w) >= 0.8 * sum(w))[1],
            abs(r$share_mixed - sum(e[keep]^2) / sum(w)) < 1e-6)
  message(panel, " ", key, " bin ", band, " passed. Largest property share ",
          round(100 * max(w) / sum(w), 2), "%")
}

for (panel in names(controls)) {
  datasets <- samples(panel)
  for (key in names(datasets)) {
    saved <- jsonlite::read_json(file.path(report, "results", paste0(key, ".json")),
                                 simplifyVector = TRUE)
    for (band in if (key == "bins_250") 1:4 else 0L) {
      check_difference(datasets[[key]], panel, key, band, saved)
    }
  }
}
