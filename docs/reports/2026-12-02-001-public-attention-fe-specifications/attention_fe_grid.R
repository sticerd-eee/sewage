# How does the Near x log(Articles) estimate of the slide deck's across- and
# within-property attention tables move with the fixed effects, with and
# without the Near trend?
#
# Usage: Rscript attention_fe_grid.R <cross|repeat> <sales|rentals>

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
  rhs <- function(tr) paste(
    "near_bin + log_articles + near_bin:log_articles +", env$CONFIG$controls[[market]],
    if (tr) "+ trend + near_trend"
  )
  loc_fe <- c("None" = "", "District" = "lad", "MSOA" = "msoa", "LSOA" = "lsoa")
  time_fe <- c(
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
  rhs <- function(tr) paste(
    "near_bin:log_cumulative_articles + log_cumulative_articles", if (tr) "+ trend + near_trend"
  )
  loc_fe <- c("Year" = "year", "District x year" = "lad^year",
              "MSOA x year" = "msoa^year", "LSOA x year" = "lsoa^year")
  time_fe <- c("None" = "", "Calendar quarter" = "cq", "Year-quarter" = "year_quarter")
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

pv <- function(m) unname(pvalue(m)[v])
specs <- CJ(trend = c(TRUE, FALSE), location = names(loc_fe), time = names(time_fe), sorted = FALSE)
specs <- specs[!mapply(skip, location, time)]
out <- vector("list", nrow(specs))
for (i in seq_len(nrow(specs))) {
  t0 <- Sys.time()
  s <- specs[i]
  fs <- fe_str(loc_fe[[s$location]], time_fe[[s$time]])
  m <- feols(as.formula(paste("log_price ~", rhs(s$trend), if (fs != "") paste("|", fs))),
             d, vcov = spatial_vcov(), fixef.rm = fixef_rm, mem.clean = TRUE)
  stopifnot(is.null(m$iterations) || all(m$iterations < m$fixef.iter),
            max(abs(colMeans(m$scores))) < 1e-6, v %in% names(coef(m)))
  dd <- d[obs(m)]
  r <- if (fs == "") dd$x - mean(dd$x) else
    resid(feols(as.formula(paste("x ~ 1 |", fs)), dd, fixef.rm = "none"))
  mixed <- if (fs == "") rep(TRUE, nrow(dd)) else mixed_rows(dd, fs)
  sr <- summary(m, vcov = "hetero"); sm <- summary(m, cluster = ~msoa); sl <- summary(m, cluster = ~lsoa)
  out[[i]] <- data.frame(
    design = design, panel = if (market == "sales") "Sales" else "Rentals", trend = s$trend,
    location = s$location, time = s$time, fe = fs, n = nobs(m), coef = unname(coef(m)[v]),
    se_conley = unname(se(m)[v]), p_conley = pv(m),
    se_robust = unname(se(sr)[v]), p_robust = pv(sr),
    se_msoa = unname(se(sm)[v]), p_msoa = pv(sm),
    se_lsoa = unname(se(sl)[v]), p_lsoa = pv(sl),
    share_var_left = var(r) / var(dd$x), n_mixed = sum(mixed),
    properties = if (design == "repeat") uniqueN(dd$repeat_id) else NA,
    properties_mixed = if (design == "repeat") uniqueN(dd$repeat_id[mixed]) else NA,
    dropped = paste(m$collin.var, collapse = ", ")
  )
  cat(sprintf("[%d/%d] %s %s | trend %s | %s | %s: %.4f (N %s) %.0fs\n", i, nrow(specs), design,
              market, s$trend, s$location, s$time, out[[i]]$coef, format(nobs(m), big.mark = ","),
              as.numeric(Sys.time() - t0, units = "secs")))
  rm(m, sr, sm, sl, dd, r, mixed); gc()
}

res <- do.call(rbind, out)
dir.create(dirname(OUT), showWarnings = FALSE)
jsonlite::write_json(res, OUT, digits = NA, na = "null")
message("Wrote ", nrow(res), " specifications to ", OUT)
