# SAS main specification on the across-property grid of the public attention page.
# Usage, from the repository root: Rscript sas_fe_grid.R <sales|rentals> <250|500|1000>

suppressPackageStartupMessages({
  library(data.table); library(fixest); library(here)
})
source(here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
setDTthreads(1)

args <- commandArgs(trailingOnly = TRUE)
market <- match.arg(args[1], c("sales", "rentals"))
radius <- as.integer(match.arg(args[2], c("250", "500", "1000")))
OUT <- here("docs", "reports", "2026-12-02-001-public-attention-fe-specifications",
            "results", paste0("sas_", market, if (radius != 500L) paste0("_", radius, "m"), ".json"))
env <- new.env(parent = globalenv())

load_sas <- function() {
  sys.source(here("scripts", "R", "09_analysis", "05_news", "did_sas_alerts_local_extensive.R"),
             envir = env, keep.source = FALSE)
  env$initialise_environment()
  inputs <- env$load_market_inputs()
  # validate_comparison_config() rejects near_max == far_min at 1000 m
  comparison <- list(
    comparison_id = paste0("0_", radius, "_vs_1000_2000"),
    comparison_label = paste0("0-", radius, "m vs 1000-2000m"),
    near_min = 0L, near_max = radius, far_min = 1000L, far_max = 2000L,
    near_band_label = paste0("0-", radius, "m"), far_band_label = "1000-2000m"
  )
  d <- env$attach_area_attention(env$build_base_sample(market, inputs, comparison), market, inputs)
  rm(inputs); gc()
  setDT(d)
  d[, `:=`(cq = quarter, cm = (month_id - 1L) %% 12L + 1L, ym = month_id, yq = qtr_id,
           trend = t_c, lad = as.character(lad))]
  d[, near_trend := near_bin * trend]
  # A transaction outside the repeat mapping is a property of its own.
  id <- if (market == "sales") "house_id" else "rental_id"
  mp <- as.data.table(arrow::read_parquet(
    here("data", "processed", "repeated_transactions", paste0("repeated_", market, ".parquet")),
    col_select = dplyr::all_of(c(id, "repeat_id"))))
  setnames(mp, id, "id")
  mp <- mp[id %chin% d$id]
  stopifnot(!anyDuplicated(d$id), !anyDuplicated(mp$id), !anyNA(mp$repeat_id))
  rid <- mp$repeat_id[chmatch(d$id, mp$id)]
  key <- ifelse(is.na(rid), paste0("t", d$id), paste0("r", rid))
  d[, property := match(key, unique(key))]
  cat(sprintf("%s %dm: %s rows, %d not in repeat mapping, %s properties\n",
              market, radius, format(nrow(d), big.mark = ","), sum(is.na(rid)),
              format(max(d$property), big.mark = ",")))
  d
}

loc_terms <- c("None" = "", "District" = "lad", "MSOA" = "msoa", "LSOA" = "lsoa")
time_terms <- c(
  "None" = "", "Linear trend" = "", "Linear trend + calendar quarter" = "cq",
  "Year" = "year", "Year-quarter" = "yq", "Year-month" = "ym",
  "Year + calendar quarter" = "year + cq", "Year + calendar month" = "year + cm",
  "District x year" = "lad^year", "District x year-quarter" = "lad^yq",
  "District x year-month" = "lad^ym", "District x year + calendar quarter" = "lad^year + cq",
  "District x year + District x calendar quarter" = "lad^year + lad^cq",
  "District x year + District x calendar month" = "lad^year + lad^cm",
  "District x year + year-quarter" = "lad^year + yq",
  "MSOA x year-quarter" = "msoa^yq", "MSOA x year + calendar quarter" = "msoa^year + cq",
  "MSOA x year + year-quarter" = "msoa^year + yq",
  "LSOA x year + calendar quarter" = "lsoa^year + cq",
  "LSOA x year + year-quarter" = "lsoa^year + yq"
)

# Place an area-by-time specification in the first column it absorbs,
# omitting the redundant location effect from the model.
specs <- CJ(trend = c(TRUE, FALSE), controls = c(TRUE, FALSE),
            time = names(time_terms), location = names(loc_terms), sorted = FALSE)
specs[, area := sub(" x .*", "", time)]
specs <- specs[!grepl(" x ", time) | match(location, names(loc_terms)) >= match(area, names(loc_terms))]
specs[, area := NULL]

# Partial out the other columns after demeaning by the same FEs on the fitted sample.
variation <- function(m, d) {
  X <- m$X_demeaned[, names(coef(m)), drop = FALSE]
  b <- solve(crossprod(X))[, "x", drop = FALSE]
  r <- drop(X %*% (b / b["x", 1L]))
  ss <- sum(r^2)
  fwl <- drop(crossprod(r, m$y_demeaned)) / ss
  stopifnot(ss > 0, abs(fwl - coef(m)["x"]) < 1e-4 * se(m)["x"])
  ids <- obs(m)
  near <- d$near_bin[ids] == 1L
  mixed <- rep(TRUE, length(ids))
  for (group in m$fixef_id[grepl("lad|msoa|lsoa", names(m$fixef_id))]) {
    n <- max(group)
    both <- tabulate(group[near], n) > 0 & tabulate(group[!near], n) > 0
    mixed <- mixed & both[group]
  }
  w <- rowsum(r^2, d$property[ids], reorder = FALSE)[, 1]
  data.frame(ss_resid = ss, properties = length(w), properties_eff = ss^2 / sum(w^2),
             properties_80 = sum(cumsum(sort(w, decreasing = TRUE)) < 0.8 * ss) + 1L,
             share_mixed = sum(r[mixed]^2) / ss)
}

estimate <- function(d, s) {
  loc <- loc_terms[[s$location]]
  if (startsWith(s$time, paste0(s$location, " x "))) loc <- ""
  fe <- c(loc, time_terms[[s$time]])
  fs <- paste(fe[nzchar(fe)], collapse = " + ")
  # Local A varies across properties, so time FE never absorb it
  rhs <- c("near_bin", "attention", "x", if (s$controls) env$CONTROLS[[market]],
           if (startsWith(s$time, "Linear trend")) "trend", if (s$trend) "near_trend")
  fml <- as.formula(paste("log_price ~", paste(rhs, collapse = " + "),
                         if (nzchar(fs)) paste("|", fs)))
  head <- data.frame(design = "sas", panel = if (market == "sales") "Sales" else "Rentals",
                     radius = radius, s, fe = fs)
  m <- tryCatch(feols(fml, d, vcov = spatial_vcov(), demeaned = TRUE, notes = FALSE),
                error = function(e) e)
  if (inherits(m, "error") || !"x" %in% names(coef(m))) {
    return(cbind(head, failed = if (inherits(m, "error")) conditionMessage(m) else "x collinear"))
  }
  stopifnot(is.null(m$iterations) || all(m$iterations < m$fixef.iter))
  out <- cbind(head, n = nobs(m), coef = unname(coef(m)["x"]), variation(m, d),
               dropped = paste(m$collin.var, collapse = ", "))
  for (term in c("near_bin", "attention", "near_trend", "trend")) {
    out[[paste0("coef_", term)]] <- unname(coef(m)[term])
  }
  covs <- list(conley = vcov(m), robust = vcov(m, "hetero"),
               msoa = vcov(m, ~msoa), lsoa = vcov(m, ~lsoa))
  for (method in names(covs)) {
    V <- covs[[method]]
    se_x <- sqrt(V["x", "x"])
    out[[paste0("se_", method)]] <- se_x
    out[[paste0("p_", method)]] <- 2 * pt(-abs(out$coef / se_x), df = attr(V, "df.t"))
  }
  out
}

d <- load_sas()
d[, x := near_bin * attention]
stopifnot(!anyNA(d$property), !anyNA(d$near_bin), !anyNA(d$x), !anyNA(d$ym),
          !anyNA(d$msoa), !anyNA(d$lsoa), !anyNA(d$lad), all(is.finite(d$attention)))
rows <- vector("list", nrow(specs))
for (i in seq_len(nrow(specs))) {
  s <- specs[i]
  rows[[i]] <- estimate(d, s)
  r <- rows[[i]]
  cat(sprintf("[%d/%d] sas %s %dm | Near trend %s controls %s | %s | %s: %s\n",
              i, nrow(specs), market, radius, s$trend, s$controls, s$location, s$time,
              if (is.null(r$coef)) paste("FAILED", r$failed)
              else sprintf("%.5f (%.5f) N=%d", r$coef, r$se_conley, r$n)))
}
res <- rbindlist(rows, fill = TRUE)
dir.create(dirname(OUT), showWarnings = FALSE)
jsonlite::write_json(res, OUT, digits = NA, na = "null")
message("Wrote ", nrow(res), " specifications (", sum(is.na(res$coef)), " empty) to ", OUT)
