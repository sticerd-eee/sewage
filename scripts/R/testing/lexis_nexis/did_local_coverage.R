# ==============================================================================
# Near-Far Price Gap and Local Newspaper Coverage
# ==============================================================================
#
# Purpose: Explore whether the near-far price gap (0-500m vs 1000-2000m) changes
#          with local newspaper coverage of sewage incidents in a property's
#          district, around the August 2022 attention peak and net of spills.
#
# Author: Jacopo Olivieri
# Date: 2026-12-08
#
# Inputs:
#   - data/processed/lexis_nexis/district_month.parquet
#   - data/processed/agg_spill_stats/agg_spill_yr.parquet
#   - data/processed/matched_events_annual_data/site_group_crosswalk.parquet
#   - data/processed/spill_house_lookup.parquet
#   - data/processed/zoopla/spill_rental_lookup.parquet
#   - data/raw/shapefiles/local_authorities_uk_bgc/LAD_MAY_2025_UK_BGC_V2.shp
#   - scripts/R/09_analysis/05_news/did_attention_cross_trend.R
#   - scripts/R/testing/lexis_nexis/local_coverage_utils.R
#
# Outputs:
#   - temp/lexis_nexis_explorations/did_local_coverage.csv
#
# ==============================================================================

source(here::here("scripts", "R", "testing", "lexis_nexis", "local_coverage_utils.R"))


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  markets = c("sales", "rentals"),
  ids = c(sales = "house_id", rentals = "rental_id"),
  # August 2022, the month of the Google Trends peak.
  shock_month_index = (2022L - 1989L) * 12L + 8L,
  # Districts first covered by July 2022 are "prior", by December 2024 "later".
  prior_cutoff = as.Date("2022-07-01"),
  later_cutoff = as.Date("2024-12-01"),
  site_coordinates = here::here("data", "processed", "matched_events_annual_data",
                                "site_group_crosswalk.parquet"),
  annual_spills = here::here("data", "processed", "agg_spill_stats", "agg_spill_yr.parquet"),
  site_lookups = c(
    sales = here::here("data", "processed", "spill_house_lookup.parquet"),
    rentals = here::here("data", "processed", "zoopla", "spill_rental_lookup.parquet")
  ),
  districts = here::here("data", "raw", "shapefiles", "local_authorities_uk_bgc",
                         "LAD_MAY_2025_UK_BGC_V2.shp"),
  snap_metres = 2000,
  site_radius_metres = 2000,
  output_path = file.path(LOCAL_COVERAGE_OUTPUT_DIR, "did_local_coverage.csv")
)

# Sourced into its own environment so its CONFIG does not mask this one.
cross_trend_env <- local({
  env <- new.env(parent = globalenv())
  sys.source(
    here::here("scripts", "R", "09_analysis", "05_news", "did_attention_cross_trend.R"),
    envir = env, keep.source = FALSE
  )
  env$initialise_environment()
  env
})


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

# Across-property sample (0-500m vs 1000-2000m): sales 2021-2024 or rentals
# 2021-2023.
load_cross_sample <- function(market) {
  env <- cross_trend_env
  builder <- env$load_sample_builder()
  comparison <- builder$validate_comparison_config(env$CONFIG$comparison)
  peak_info <- builder$load_google_trends_peak(
    env$CONFIG$google_trends_path, env$CONFIG$google_trends_sheet, env$CONFIG$base_year
  )
  dat <- if (market == "sales") {
    builder$prepare_sales_analysis_data(comparison, peak_info)
  } else {
    builder$prepare_rental_analysis_data(comparison, peak_info)
  }
  stopifnot(nrow(dat) == env$CONFIG$expected_rows[[market]])

  controls <- all.vars(stats::reformulate(env$CONFIG$controls[[market]]))
  keep <- c(CONFIG$ids[[market]], "log_price", "near_bin", "lsoa", "latitude", "longitude",
            "month_id", controls)
  dat <- data.table::as.data.table(as.data.frame(dat)[keep])
  data.table::setnames(dat, CONFIG$ids[[market]], "id")
  dat[, month_index := as.integer(month_id) + (env$CONFIG$base_year - 1989L) * 12L]
  dat
}

prepare_market_data <- function(dat, districts, coverage) {
  dat <- attach_district(dat, districts)
  dat[
    coverage, on = .(LAD25CD, month_index),
    `:=`(ever_covered = i.ever_covered, first_month = i.first_month)
  ]
  stopifnot(!anyNA(dat$ever_covered))
  dat
}

# Annual spill hours, in the transaction year, of the transaction's district and
# of its nearest overflow within 2 km. Districts without an overflow and
# overflow-years without recorded hours count as zero hours.
add_spill_severity <- function(dat, market) {
  sites <- data.table::as.data.table(arrow::read_parquet(
    CONFIG$site_coordinates, col_select = c("site_id", "easting", "northing")
  ))
  sites <- sites[!is.na(easting) & !is.na(northing),
                 .(easting = easting[1L], northing = northing[1L]), by = site_id]
  districts <- sf::st_transform(sf::st_read(CONFIG$districts, quiet = TRUE), 27700)
  points <- sf::st_as_sf(sites, coords = c("easting", "northing"), crs = 27700)
  nearest <- sf::st_nearest_feature(points, districts)
  distance <- as.numeric(sf::st_distance(points, districts[nearest, ], by_element = TRUE))
  sites[, LAD25CD := data.table::fifelse(distance <= CONFIG$snap_metres,
                                         districts$LAD25CD[nearest], NA_character_)]

  annual <- data.table::as.data.table(arrow::read_parquet(
    CONFIG$annual_spills, col_select = c("site_id", "year", "spill_hrs_yr")
  ))
  annual[, LAD25CD := sites$LAD25CD[match(site_id, sites$site_id)]]
  district_hours <- annual[, .(hours = sum(spill_hrs_yr, na.rm = TRUE)), by = .(LAD25CD, year)]

  # Among overflows at the same distance, the lowest site_id is taken.
  con <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE))
  nearest_site <- DBI::dbGetQuery(con, sprintf(
    "SELECT id, site_id FROM (
       SELECT %1$s AS id, site_id,
              row_number() OVER (PARTITION BY %1$s ORDER BY distance_m, site_id) AS rank
       FROM read_parquet(%2$s) WHERE distance_m <= %3$s
     ) WHERE rank = 1",
    CONFIG$ids[[market]], DBI::dbQuoteString(con, CONFIG$site_lookups[[market]]),
    CONFIG$site_radius_metres
  ))

  dat[, year := 1989L + (month_index - 1L) %/% 12L]
  dat[, site_id := nearest_site$site_id[match(id, nearest_site$id)]]
  dat[district_hours, on = .(LAD25CD, year), district_hours := i.hours]
  dat[annual, on = .(site_id, year), site_hours := i.spill_hrs_yr]
  dat[, `:=`(
    district_severity = asinh(data.table::fcoalesce(district_hours, 0)),
    site_severity = asinh(data.table::fcoalesce(site_hours, 0)),
    site_missing = as.integer(is.na(site_hours))
  )]
  dat
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

# District-clustered and 1 km Conley inference for the named terms.
estimate_design <- function(dat, rhs, terms) {
  model <- fixest::feols(
    stats::as.formula(paste("log_price ~", rhs)),
    data = dat, cluster = ~LAD25CD, mem.clean = TRUE
  )
  district <- fixest::coeftable(model)[terms, , drop = FALSE]
  conley <- fixest::coeftable(
    summary(model, vcov = local_coverage_env$spatial_vcov())
  )[terms, , drop = FALSE]
  data.table::data.table(
    term = terms,
    estimate = district[, "Estimate"],
    se_district = district[, "Std. Error"],
    p_district = district[, "Pr(>|t|)"],
    se_conley = conley[, "Std. Error"],
    p_conley = conley[, "Pr(>|t|)"],
    nobs = stats::nobs(model)
  )
}

# T1 and T2 interact Near with district coverage across and within properties.
# T4 compares the response to the August 2022 peak across coverage groups. T7
# adds spill severity to T1.
estimate_market <- function(market, districts, coverage) {
  controls <- cross_trend_env$CONFIG$controls[[market]]
  coverage_terms <- c("near_bin:ever_covered", "ever_covered")
  coverage_rhs <- paste("near_bin:ever_covered + ever_covered +", controls)
  severity_rhs <- paste(
    "district_severity + site_severity + site_missing + near_bin:district_severity +",
    "near_bin:site_severity + near_bin:site_missing"
  )
  cross_fe <- "| lsoa + near_bin^month_index + near_bin^LAD25CD"
  shock_rhs <- paste("near_bin * post * group +", controls)
  shock_terms <- c("near_bin:post:groupprior", "near_bin:post:grouplater")

  cat(sprintf("\nBuilding %s across-property sample...\n", market))
  cross <- prepare_market_data(load_cross_sample(market), districts, coverage)
  cross <- add_spill_severity(cross, market)
  cross[, post := as.integer(month_index >= CONFIG$shock_month_index)]
  cross[, group := factor(
    data.table::fcase(
      first_month <= CONFIG$prior_cutoff, "prior",
      first_month <= CONFIG$later_cutoff, "later",
      default = "uncovered"
    ),
    levels = c("uncovered", "later", "prior")
  )]
  cat(sprintf("Estimating %s across-property models on %s rows...\n",
              market, format(nrow(cross), big.mark = ",")))
  results <- list(
    "T1" = estimate_design(cross, paste(coverage_rhs, cross_fe), coverage_terms),
    "T4 month effects" = estimate_design(
      cross, paste(shock_rhs, "| lsoa + month_index"), shock_terms
    ),
    "T4 district-by-month effects" = estimate_design(
      cross, paste(shock_rhs, "| lsoa + LAD25CD^month_index"), shock_terms
    ),
    "T7" = estimate_design(
      cross, paste(coverage_rhs, "+", severity_rhs, cross_fe), coverage_terms
    )
  )
  rm(cross)
  gc()

  cat(sprintf("\nBuilding %s repeat-property sample...\n", market))
  repeats <- prepare_market_data(load_repeat_sample(market), districts, coverage)
  cat(sprintf("Estimating %s repeat-property model on %s rows...\n",
              market, format(nrow(repeats), big.mark = ",")))
  results[["T2"]] <- estimate_design(
    repeats,
    "near_bin:ever_covered + ever_covered | repeat_id + msoa^year + near_bin^month_index",
    coverage_terms
  )

  results <- data.table::rbindlist(results, idcol = "design")
  results[, market := market]
  data.table::setcolorder(results, "market")
  results
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function() {
  districts <- local_coverage_env$lsoa_districts()
  coverage <- load_district_coverage()
  results <- data.table::rbindlist(lapply(
    CONFIG$markets, estimate_market, districts = districts, coverage = coverage
  ))

  dir.create(dirname(CONFIG$output_path), recursive = TRUE, showWarnings = FALSE)
  data.table::fwrite(results, CONFIG$output_path)
  print(results)
  cat(sprintf("\nResults written to: %s\n", CONFIG$output_path))

  invisible(results)
}

if (sys.nframe() == 0) {
  main()
}
