# How does the Near x log(Articles) estimate of the slide deck's across- and
# within-property attention tables move with the fixed effects, with and
# without the Near trend?
#
# Usage: Rscript attention_fe_grid.R <cross|repeat> <sales|rentals>
# Writes results/<design>_<market>.json in this folder.

suppressPackageStartupMessages({
  library(data.table); library(fixest); library(here)
})
source(here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
setDTthreads(1)

args <- commandArgs(trailingOnly = TRUE)
design <- match.arg(args[1], c("cross", "repeat"))
market <- match.arg(args[2], c("sales", "rentals"))
NEWS <- here("scripts", "R", "09_analysis", "05_news")
OUT <- here("docs", "reports", "2026-12-02-001-public-attention-fe-specifications",
            "results", paste0(design, "_", market, ".json"))

env <- new.env(parent = globalenv())

load_cross <- function() {
  sys.source(file.path(NEWS, "did_attention_cross_long_window.R"), envir = env, keep.source = FALSE)
  env$initialise_environment()
  w <- env$CONFIG$windows
  sel <- w$market == market & w$start_year == 2014L
  d <- env$build_window_sample(w[sel], env$load_sample_builder(), env$build_article_measures())
  d <- env$radius_sample(d, env$CONFIG$near_radius)
  d[, `:=`(cq = (qtr_id - 1L) %% 4L + 1L, trend = (qtr_id - env$CONFIG$peak_qtr_id) / 4,
           x = near_bin * log_articles)]
  # A transaction outside the repeat mapping is a property of its own.
  id <- if (market == "sales") "house_id" else "rental_id"
  ids <- d[[id]]
  mp <- as.data.frame(dplyr::collect(dplyr::filter(dplyr::select(arrow::open_dataset(
    here("data", "processed", "repeated_transactions", paste0("repeated_", market, ".parquet"))),
    dplyr::all_of(c(id, "repeat_id"))), .data[[id]] %in% ids)))
  stopifnot(!anyDuplicated(ids), !anyDuplicated(mp[[id]]), !anyNA(mp$repeat_id))
  n0 <- nrow(d)
  rid <- mp$repeat_id[chmatch(ids, mp[[id]])]
  key <- ifelse(is.na(rid), paste0("t", ids), paste0("r", rid))
  d[, property := match(key, unique(key))]
  d[, (id) := NULL]
  stopifnot(nrow(d) == n0, !anyNA(d$property))
  cat(sprintf("%s: %s rows, %d not in repeat mapping, %s properties, NA lad/msoa/lsoa %d/%d/%d\n",
              market, format(n0, big.mark = ","), sum(is.na(rid)), format(max(d$property), big.mark = ","),
              sum(is.na(d$lad)), sum(is.na(d$msoa)), sum(is.na(d$lsoa))))
  rm(mp, rid, key, ids); gc()
  d
}

load_repeat <- function() {
  sys.source(file.path(NEWS, "did_attention_repeat_trend.R"), envir = env, keep.source = FALSE)
  d <- env$prepare_market_data(market)
  stopifnot(grepl(" [0-9]{3}[A-Z]$", d$lsoa))
  peak <- env$attention_repeat_panel_env$date_year_quarter(env$CONFIG$peak_month)
  d[, `:=`(lad = sub(" [0-9]{3}[A-Z]$", "", lsoa), cq = (month(date) - 1L) %/% 3L + 1L,
           trend = (year_quarter - peak) / 4, x = near_bin * log_cumulative_articles)]
  d
}

d <- if (design == "cross") load_cross() else load_repeat()

if (design == "cross") {
  v <- "near_bin:log_articles"
  rhs <- function(tr, ab) paste(
    "near_bin + log_articles + near_bin:log_articles +", env$CONFIG$controls[[market]],
    if (tr && !ab) "+ trend", if (tr) "+ near_trend"
  )
  loc_terms <- c("None" = "", "District" = "lad", "MSOA" = "msoa", "LSOA" = "lsoa")
  time_terms <- c(
    "None" = "", "Year" = "year", "Year + calendar quarter" = "year + cq", "Year-quarter" = "qtr_id",
    "District x year" = "lad^year", "District x year + calendar quarter" = "lad^year + cq",
    "District x year + year-quarter" = "lad^year + qtr_id",
    "MSOA x year + calendar quarter" = "msoa^year + cq", "MSOA x year + year-quarter" = "msoa^year + qtr_id",
    "LSOA x year + calendar quarter" = "lsoa^year + cq", "LSOA x year + year-quarter" = "lsoa^year + qtr_id"
  )
  # An area x year effect absorbs location effects at its level or coarser.
  skip <- function(ln, tn) {
    (startsWith(tn, "District x") && ln == "District") ||
      (startsWith(tn, "MSOA x") && ln %in% c("District", "MSOA")) ||
      (startsWith(tn, "LSOA x") && ln != "None")
  }
  fe_str <- function(l, t) paste(c(l, t)[c(l, t) != ""], collapse = " + ")
  fixef_rm <- "perfect_fit"
} else {
  v <- "near_bin:log_cumulative_articles"
  rhs <- function(tr, ab) paste(
    "near_bin:log_cumulative_articles + log_cumulative_articles", if (tr && !ab) "+ trend",
    if (tr) "+ near_trend"
  )
  loc_terms <- c("Year" = "year", "District x year" = "lad^year",
                 "MSOA x year" = "msoa^year", "LSOA x year" = "lsoa^year")
  time_terms <- c("None" = "", "Calendar quarter" = "cq", "Year-quarter" = "year_quarter")
  skip <- function(ln, tn) FALSE
  fe_str <- function(l, t) paste(c("repeat_id", l, t)[c("repeat_id", l, t) != ""], collapse = " + ")
  fixef_rm <- "perfect_fit"
}

location_vars <- c("lad", "msoa", "lsoa")
mixed_rows <- function(dd, fs) {
  comps <- strsplit(trimws(strsplit(fs, "+", fixed = TRUE)[[1]]), "^", fixed = TRUE)
  comps <- Filter(function(k) any(k %in% location_vars), comps)
  ok <- rep(TRUE, nrow(dd))
  for (k in comps) ok <- ok & dd[, .mx := min(near_bin) != max(near_bin), by = k]$.mx
  ok
}

# The trend is linear in year and calendar quarter, so year-quarter effects, or
# calendar-quarter effects with any year effect, absorb it.
absorbs_trend <- function(fs) grepl("qtr_id|year_quarter", fs) || (grepl("cq", fs) && grepl("year", fs))
unit <- if (design == "repeat") "repeat_id" else "property"
top_n <- function(q) {
  cs <- cumsum(sort(q, decreasing = TRUE))
  vapply(c(0.8, 0.9), function(p) sum(cs < p * cs[length(cs)]) + 1L, integer(1))
}

pv <- function(m) unname(pvalue(m)[v])
specs <- CJ(trend = c(TRUE, FALSE), location = names(loc_terms), time = names(time_terms), sorted = FALSE)
specs <- specs[!mapply(skip, location, time)]
out <- vector("list", nrow(specs))
for (i in seq_len(nrow(specs))) {
  t0 <- Sys.time()
  s <- specs[i]
  fs <- fe_str(loc_terms[[s$location]], time_terms[[s$time]])
  ab <- absorbs_trend(fs)
  fml <- as.formula(paste("log_price ~", rhs(s$trend, ab), if (fs != "") paste("|", fs)))
  m <- feols(fml, d, vcov = spatial_vcov(), fixef.rm = fixef_rm, mem.clean = TRUE)
  stopifnot(is.null(m$iterations) || all(m$iterations < m$fixef.iter),
            max(abs(colMeans(m$scores))) < 1e-6, v %in% names(coef(m)))
  dd <- d[obs(m), unique(c(all.vars(fml), "x", "near_bin", unit, "msoa")), with = FALSE]
  others <- setdiff(attr(terms(as.formula(paste("~", rhs(s$trend, ab)))), "term.labels"), c(v, m$collin.var))
  e <- resid(feols(as.formula(paste("c(x, log_price) ~", if (length(others)) paste(others, collapse = " + ") else 1,
                                    if (fs != "") paste("|", fs))), dd, fixef.rm = "none", vcov = "iid"))
  stopifnot(nrow(e) == nrow(dd))
  r <- e[, 1]; b <- unname(coef(m)[v]); fwl <- abs(sum(r * e[, 2]) / sum(r^2) - b) / unname(se(m)[v])
  stopifnot(fwl < 1e-4)
  rm(e)
  r2 <- r^2
  mixed <- if (fs == "") rep(TRUE, nrow(dd)) else mixed_rows(dd, fs)
  w <- rowsum(r2, dd[[unit]], reorder = FALSE)[, 1]
  g <- rowsum(r2, dd$msoa, reorder = FALSE)[, 1]
  ss_tot <- sum((dd$x - mean(dd$x))^2); nq <- top_n(r2); wq <- top_n(w)
  sr <- summary(m, vcov = "hetero"); sm <- summary(m, cluster = ~msoa); sl <- summary(m, cluster = ~lsoa)
  out[[i]] <- data.frame(
    design = design, panel = if (market == "sales") "Sales" else "Rentals", trend = s$trend,
    location = s$location, time = s$time, fe = fs, n = nobs(m), coef = b,
    se_conley = unname(se(m)[v]), p_conley = pv(m),
    se_robust = unname(se(sr)[v]), p_robust = pv(sr),
    se_msoa = unname(se(sm)[v]), p_msoa = pv(sm),
    se_lsoa = unname(se(sl)[v]), p_lsoa = pv(sl),
    share_var_left = sum(r2) / ss_tot, ss_resid = sum(r2), ss_total = ss_tot,
    n_eff = sum(r2)^2 / sum(r2^2), n_80 = nq[1], n_90 = nq[2],
    properties = length(w), properties_eff = sum(w)^2 / sum(w^2),
    properties_80 = wq[1], properties_90 = wq[2],
    msoas = length(g), msoa_eff = sum(g)^2 / sum(g^2),
    share_mixed = sum(r2[mixed]) / sum(r2),
    dropped = paste(c(m$collin.var, if (s$trend && ab) "trend"), collapse = ", ")
  )
  cat(sprintf("[%d/%d] %s %s | trend %s | %s | %s: %.4f (N %s, FWL %.1e) %.0fs\n", i, nrow(specs), design,
              market, s$trend, s$location, s$time, b, format(nobs(m), big.mark = ","), fwl,
              as.numeric(Sys.time() - t0, units = "secs")))
  rm(m, sr, sm, sl, dd, r, r2, w, g, mixed); gc()
}

res <- do.call(rbind, out)
dir.create(dirname(OUT), showWarnings = FALSE)
jsonlite::write_json(res, OUT, digits = NA, na = "null")
message("Wrote ", nrow(res), " specifications to ", OUT)
