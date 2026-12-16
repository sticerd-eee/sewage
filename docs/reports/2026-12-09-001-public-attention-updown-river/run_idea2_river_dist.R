# ==============================================================================
# Idea 2: Public Attention — Near River vs Far from River (Full 2D FE Grid)
# ==============================================================================
#
# Usage:
#   Rscript run_idea2_river_dist.R <sales|rentals> [split_filter] [band_filter] [--force]
#     split_filter: all_splits | all | cso_le_2km | cso_gt_2km | cso_gt_5km
#     band_filter:  all_bands  | <comma-separated band_ids>
#
# Per-slice JSON caching: results/idea2_<market>_<split_id>_<band_id>.json
#   All 6 bands x 4 CSO splits run the FULL 2D FE grid (62 across + 24 within
#   = 86 specs) + annual event studies (across & within).
#   Already-cached slices with 86 DiD rows and non-empty event studies are skipped.
# ==============================================================================

suppressPackageStartupMessages({
  library(arrow)
  library(data.table)
  library(dplyr)
  library(fixest)
  library(here)
  library(jsonlite)
})

REPORT_DIR <- here::here("docs", "reports", "2026-12-09-001-public-attention-updown-river")
source(file.path(REPORT_DIR, "common_utils.R"), local = TRUE)
configure_threads()

args <- commandArgs(trailingOnly = TRUE)
FORCE <- "--force" %in% args
pos_args <- args[!startsWith(args, "--")]
if (length(pos_args) < 1L) {
  stop("Usage: Rscript run_idea2_river_dist.R <sales|rentals> [split_filter] [band_filter] [--force]", call. = FALSE)
}
MARKET <- match.arg(pos_args[1L], c("sales", "rentals"))
SPLIT_FILTER <- if (length(pos_args) >= 2L) {
  match.arg(pos_args[2L], c("all_splits", "all", "cso_le_2km", "cso_gt_2km", "cso_gt_5km"))
} else {
  "all_splits"
}
BAND_FILTER <- if (length(pos_args) >= 3L) pos_args[3L] else "all_bands"

RIVER_CACHE <- file.path(CACHE_DIR, "coord_river_cso_dist.parquet")
if (!file.exists(RIVER_CACHE)) stop("Missing ", RIVER_CACHE, "; run build_spatial_caches.R first.", call. = FALSE)

BANDS <- data.table::data.table(
  band_id = c(
    "0_100_vs_100_500",
    "0_250_vs_250_1000",
    "0_500_vs_500_1000",
    "0_250_vs_500_1000",
    "0_250_vs_1000_2000",
    "0_500_vs_1000_2000"
  ),
  band_label = c(
    "0-100m vs 100-500m",
    "0-250m vs 250-1000m",
    "0-500m vs 500-1000m",
    "0-250m vs 500-1000m",
    "0-250m vs 1000-2000m",
    "0-500m vs 1000-2000m"
  ),
  band_type = c("contiguous", "contiguous", "contiguous", "donut", "donut", "donut"),
  near_min = c(0, 0, 0, 0, 0, 0),
  near_max = c(100, 250, 500, 250, 250, 500),
  far_min = c(100, 250, 500, 500, 1000, 1000),
  far_max = c(500, 1000, 1000, 1000, 2000, 2000),
  fe_mode = rep("full", 6L),
  run_es = rep(TRUE, 6L)
)

CSO_SPLITS <- data.table::data.table(
  split_id = c("all", "cso_le_2km", "cso_gt_2km", "cso_gt_5km"),
  split_label = c("All England", "CSO <= 2 km", "CSO > 2 km", "CSO > 5 km")
)

is_slice_complete <- function(path) {
  if (!file.exists(path)) return(FALSE)
  obj <- tryCatch(jsonlite::fromJSON(path, simplifyVector = FALSE), error = function(e) NULL)
  if (is.null(obj)) return(FALSE)
  length(obj$did) == 86L && length(obj$event_study) > 0L
}

main <- function() {
  t_start <- Sys.time()
  dir.create(RESULTS_DIR, recursive = TRUE, showWarnings = FALSE)
  splits <- if (SPLIT_FILTER == "all_splits") CSO_SPLITS else CSO_SPLITS[split_id == SPLIT_FILTER]

  selected_bands <- if (BAND_FILTER == "all_bands") {
    BANDS$band_id
  } else {
    parts <- trimws(strsplit(BAND_FILTER, ",", fixed = TRUE)[[1L]])
    bad <- setdiff(parts, BANDS$band_id)
    if (length(bad) > 0L) stop("Unknown band_id(s): ", paste(bad, collapse = ", "), call. = FALSE)
    parts
  }

  tasks <- data.table::CJ(split_id = splits$split_id, band_id = selected_bands, sorted = FALSE)
  tasks[, out_path := file.path(RESULTS_DIR, sprintf("idea2_%s_%s_%s.json", MARKET, split_id, band_id))]
  if (!FORCE) {
    done <- vapply(tasks$out_path, is_slice_complete, logical(1L))
    tasks <- tasks[!done]
  }
  if (nrow(tasks) == 0L) {
    cat(sprintf("All requested Idea 2 slices for %s (%s / %s) already complete.\n",
                MARKET, SPLIT_FILTER, BAND_FILTER))
    return(invisible(NULL))
  }

  cat(sprintf("\n================ IDEA 2: %s (%s | %s | %d pending slices) ================\n",
              toupper(MARKET), SPLIT_FILTER, BAND_FILTER, nrow(tasks)))

  coord_lu <- as.data.table(as.data.frame(arrow::read_parquet(RIVER_CACHE)))
  max_far <- max(BANDS[band_id %in% tasks$band_id]$far_max)
  coord_lu <- coord_lu[river_dist_m <= max_far]
  if (SPLIT_FILTER == "cso_le_2km") coord_lu <- coord_lu[cso_dist_m <= 2000]
  if (SPLIT_FILTER == "cso_gt_2km") coord_lu <- coord_lu[cso_dist_m > 2000]
  if (SPLIT_FILTER == "cso_gt_5km") coord_lu <- coord_lu[cso_dist_m > 5000]

  articles <- build_article_calendar()
  base_dt <- load_market_transactions(MARKET, coord_table = coord_lu, articles = articles)
  across_base <- filter_across_sample(base_dt, MARKET)
  repeat_base <- build_repeat_panel_2014(base_dt, MARKET)
  rm(base_dt, coord_lu); gc()

  cat(sprintf("Loaded %s across rows | %s repeat rows (%s properties).\n",
              format(nrow(across_base), big.mark = ","),
              format(nrow(repeat_base), big.mark = ","),
              format(data.table::uniqueN(repeat_base$repeat_id), big.mark = ",")))

  for (i in seq_len(nrow(tasks))) {
    t_slice <- Sys.time()
    tk <- tasks[i]
    sp <- CSO_SPLITS[split_id == tk$split_id]
    b <- BANDS[band_id == tk$band_id]
    cat(sprintf("\n--- [%d/%d] %s | %s | %s (%s FE) ---\n",
                i, nrow(tasks), MARKET, sp$split_label, b$band_label, b$fe_mode))

    a_sp <- switch(
      sp$split_id,
      all = across_base,
      cso_le_2km = across_base[cso_dist_m <= 2000],
      cso_gt_2km = across_base[cso_dist_m > 2000],
      cso_gt_5km = across_base[cso_dist_m > 5000]
    )
    w_sp <- switch(
      sp$split_id,
      all = repeat_base,
      cso_le_2km = repeat_base[cso_dist_m <= 2000],
      cso_gt_2km = repeat_base[cso_dist_m > 2000],
      cso_gt_5km = repeat_base[cso_dist_m > 5000]
    )

    meta <- list(
      idea = "idea2_river",
      split_id = sp$split_id,
      split_label = sp$split_label,
      band_id = b$band_id,
      band_label = b$band_label,
      band_type = b$band_type
    )

    dt_a <- a_sp[(river_dist_m >= b$near_min & river_dist_m <= b$near_max) |
                 (river_dist_m > b$far_min & river_dist_m <= b$far_max)]
    dt_a[, `:=`(
      treated = as.integer(river_dist_m <= b$near_max),
      treated_trend = as.integer(river_dist_m <= b$near_max) * trend
    )]
    did_a <- fit_binary_fe_grid(dt_a, "across", MARKET, meta, fe_mode = b$fe_mode)
    es_a <- fit_event_study(dt_a, "across", MARKET, meta)
    rm(dt_a); gc(FALSE)

    dt_w <- w_sp[(river_dist_m >= b$near_min & river_dist_m <= b$near_max) |
                 (river_dist_m > b$far_min & river_dist_m <= b$far_max)]
    dt_w[, `:=`(
      treated = as.integer(river_dist_m <= b$near_max),
      treated_trend = as.integer(river_dist_m <= b$near_max) * trend
    )]
    did_w <- fit_binary_fe_grid(dt_w, "within", MARKET, meta, fe_mode = b$fe_mode)
    es_w <- fit_event_study(dt_w, "within", MARKET, meta)
    rm(dt_w); gc(FALSE)

    payload <- list(
      did = data.table::rbindlist(list(did_a, did_w), fill = TRUE),
      event_study = data.table::rbindlist(list(es_a, es_w), fill = TRUE)
    )
    tmp_path <- paste0(tk$out_path, ".tmp")
    jsonlite::write_json(payload, tmp_path, digits = NA, na = "null", auto_unbox = TRUE)
    file.rename(tmp_path, tk$out_path)
    cat(sprintf("  Cached %s (%.1f min)\n", basename(tk$out_path),
                as.numeric(Sys.time() - t_slice, units = "mins")))
  }

  cat(sprintf("\nCompleted Idea 2 %s (%s | %s) in %.1f min.\n",
              MARKET, SPLIT_FILTER, BAND_FILTER, as.numeric(Sys.time() - t_start, units = "mins")))
}

if (sys.nframe() == 0) {
  main()
}
