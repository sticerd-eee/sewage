# ==============================================================================
# Price Heterogeneity Exploration
# ==============================================================================
#
# Purpose: Explore whether the effect of sewage spills on property values
#          differs between richer and poorer areas, under alternative proxies
#          for household income.
#
# Author: Jacopo Olivieri
# Date: 2026-12-24
#
# Inputs:
#   - data/processed/transactions/sales.parquet
#   - data/processed/transactions/sales_long_run.parquet
#   - data/processed/transactions/rentals.parquet
#   - data/processed/analysis_datasets/cross_section/sales/prior_to_sale/
#   - data/processed/analysis_datasets/cross_section/rentals/prior_to_rental/
#   - data/processed/analysis_datasets/cross_section/sales/prior_to_sale_site_group_pairs/
#   - data/processed/analysis_datasets/cross_section/rentals/prior_to_rental_site_group_pairs/
#   - data/processed/upstream_downstream/spill_house_signed.csv
#   - data/processed/upstream_downstream/spill_rental_signed.csv
#   - data/processed/model_estimation/OD_matrix_NSSEC_2011_MSOA_tidy.csv
#   - data/raw/geography/uk_postcodes/Documents/MSOA (2011) names and codes UK as at 12_12.csv
#
# Outputs:
#   - temp/price-heterogeneity/estimates.csv
#   - temp/price-heterogeneity/tier_stats.csv
#   - temp/price-heterogeneity/proxy_agreement.csv
#
# Table outputs (one per proxy in TABLE_PROXIES: nssec, price, price_2010):
#   - temp/price-heterogeneity/tables/hedonic_count_income_groups_<suffix>.tex
#   - temp/price-heterogeneity/tables/ud_both_dir_count_income_groups_<suffix>.tex
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop(
    "Package `here` is required to run this script. ",
    "Install project dependencies first with `rv sync`.",
    call. = FALSE
  )
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow", "dplyr", "fixest", "forcats", "here", "modelsummary", "rio",
  "tibble", "tidyr"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages(library(dplyr))

source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(
  here::here("scripts", "R", "09_analysis", "06_upstream_downstream", "updown_utils.R"),
  local = TRUE
)


# ==============================================================================
# 1. Configuration
# ==============================================================================
RAD <- 1000L

# Sales windows of the predetermined price levels (month_id = 1 is January 2021):
# 2016--2019 and 2010--2012.
PRE_PERIODS <- list(recent = c(-59L, -12L), early = c(-131L, -96L))

TIERS <- c("low", "mid", "high")
AREA_PROXIES <- c("msoa_price", "msoa_price_2010", "msoa_nssec", "lsoa_price")

EXPOSURE <- list(
  hedonic = "spill_count_weekly_avg",
  updown = c("upstream_count", "downstream_count"),
  nearest = c("count_up", "count_down")
)

# Controls added in the paired nearest-overflow design.
RIVER_DISTANCES <- c("dist_river_up_m", "dist_river_down_m")

# `own_price` stratifies OLS on the outcome (endogenous truncation bias); kept
# as a naive benchmark without a continuous slope.
VARIANTS <- tibble::tribble(
  ~proxy           , ~cut      ,
  "msoa_price"     , "region"  ,
  "msoa_price"     , "national",
  "msoa_nssec"     , "region"  ,
  "msoa_nssec"     , "national",
  "msoa_price_2010", "region"  ,
  "msoa_price_2010", "national",
  "lsoa_price"     , "region"  ,
  "own_price"      , "region"
)

TABLE_PROXIES <- c(
  msoa_nssec = "high-skill share",
  msoa_price = "price level",
  msoa_price_2010 = "2010--2012 price level"
)
TABLE_CUT <- "national"

output_dir <- here::here("temp", "price-heterogeneity")
table_dir <- file.path(output_dir, "tables")
dir.create(table_dir, recursive = TRUE, showWarnings = FALSE)


# ==============================================================================
# 2. Income Proxies
# ==============================================================================
# Four predetermined area proxies: 2016--2019 MSOA and LSOA quality-adjusted
# price levels, 2010--2012 MSOA price level, and 2011 MSOA NS-SEC high-skill
# share.

pre_period_sales <- function(months) {
  arrow::open_dataset(here::here("data", "processed", "transactions", "sales_long_run.parquet")) |>
    filter(
      month_id >= months[1], month_id <= months[2],
      !is.na(price), price > 0,
      !is.na(property_type), !is.na(old_new), !is.na(duration),
      !is.na(month_id), !is.na(lsoa), !is.na(msoa)
    ) |>
    select(price, property_type, old_new, duration, month_id, lsoa, msoa) |>
    collect() |>
    mutate(year = 2021L + (as.integer(month_id) - 1L) %/% 12L)
}

# Quality-adjusted log price level by area (pre-period area FEs); vcov = "iid"
# skips fixest's default clustering on the first fixed effect.
price_level <- function(pre_sales, area) {
  cat(sprintf(
    "  %s price level: %s sales (%s)\n",
    area, format(nrow(pre_sales), big.mark = ","),
    paste(range(pre_sales$year), collapse = "--")
  ))
  model <- fixest::feols(
    stats::as.formula(
      paste("log(price) ~ property_type + old_new + duration |", area, "+ year")
    ),
    data = pre_sales,
    vcov = "iid"
  )
  effects <- fixest::fixef(model)[[area]]
  tibble::tibble(area = names(effects), value = unname(effects))
}

cat("Estimating pre-period price levels...\n")
pre_sales <- pre_period_sales(PRE_PERIODS$recent)
msoa_price <- price_level(pre_sales, "msoa") |> rename(msoa = area, msoa_price = value)
lsoa_price <- price_level(pre_sales, "lsoa") |> rename(lsoa = area, lsoa_price = value)
rm(pre_sales)

pre_sales_early <- pre_period_sales(PRE_PERIODS$early)
msoa_price_2010 <- price_level(pre_sales_early, "msoa") |>
  rename(msoa = area, msoa_price_2010 = value)
rm(pre_sales_early)

# Map 2011 MSOA codes (msoa11cd) to MSOA names (msoa) for the NS-SEC join.
msoa_names <- rio::import(
  here::here(
    "data", "raw", "geography", "uk_postcodes", "Documents",
    "MSOA (2011) names and codes UK as at 12_12.csv"
  )
) |>
  rename(msoa11cd = 1, msoa = 2)

msoa_nssec <- rio::import(
  here::here("data", "processed", "model_estimation", "OD_matrix_NSSEC_2011_MSOA_tidy.csv"),
  select = c("origin", "high", "mid", "low")
) |>
  group_by(msoa11cd = origin) |>
  summarise(across(c(high, mid, low), sum), .groups = "drop") |>
  mutate(msoa_nssec = high / (high + mid + low)) |>
  inner_join(msoa_names, by = "msoa11cd") |>
  select(msoa, msoa_nssec)

msoa_proxies <- msoa_price |>
  full_join(msoa_price_2010, by = "msoa") |>
  full_join(msoa_nssec, by = "msoa")
rm(msoa_price, msoa_price_2010, msoa_nssec, msoa_names)


# ==============================================================================
# 3. Sales and Rental Transactions
# ==============================================================================
prepare_transactions <- function(data, price_col, controls) {
  data |>
    filter(if_all(all_of(c("lsoa", "region", controls)), ~ !is.na(.x))) |>
    mutate(
      year = 2021L + (as.integer(month_id) - 1L) %/% 12L,
      price_level = .data[[price_col]],
      log_price = log(price_level),
      own_price = log_price,
      msoa = as.character(msoa),
      lsoa = as.character(lsoa)
    ) |>
    filter(year >= 2021L) |>
    select(-month_id, -all_of(price_col)) |>
    left_join(msoa_proxies, by = "msoa") |>
    left_join(lsoa_price, by = "lsoa")
}

sales <- rio::import(
  here::here("data", "processed", "transactions", "sales.parquet"),
  trust = TRUE,
  col_select = c(
    "house_id", "price", "property_type", "old_new", "duration", "month_id",
    "longitude", "latitude", "lsoa", "msoa", "region"
  )
) |>
  mutate(across(c(property_type, old_new, duration), forcats::as_factor)) |>
  prepare_transactions("price", c("property_type", "old_new", "duration"))

rentals <- rio::import(
  here::here("data", "processed", "transactions", "rentals.parquet"),
  trust = TRUE,
  col_select = c(
    "rental_id", "property_type", "bedrooms", "bathrooms", "listing_price",
    "month_id", "longitude", "latitude", "lsoa", "msoa", "region"
  )
) |>
  mutate(property_type = forcats::as_factor(property_type)) |>
  prepare_transactions("listing_price", c("property_type", "bedrooms", "bathrooms"))

rm(msoa_proxies, lsoa_price)


# ==============================================================================
# 4. Hedonic and Upstream/Downstream Samples
# ==============================================================================
finish_sample <- function(exposure, transactions, id_col) {
  exposure |>
    inner_join(transactions, by = id_col) |>
    mutate(across(where(is.factor), forcats::fct_drop))
}

# Matches the complete-case sample of hedonic_continuous_prior.R (filtering on
# spill hours too before dropping the column, per the NA-Propagation Convention).
hedonic_sample <- function(transactions, market, dataset_name, id_col) {
  arrow::open_dataset(
    here::here("data", "processed", "analysis_datasets", "cross_section", market, dataset_name)
  ) |>
    filter(
      radius == RAD, n_spill_sites > 0,
      !is.na(spill_count_weekly_avg), !is.na(spill_hrs_weekly_avg)
    ) |>
    select(all_of(c(id_col, "spill_count_weekly_avg"))) |>
    collect() |>
    finish_sample(transactions, id_col)
}

# Builds both the all-sites upstream/downstream sample and the paired
# nearest-overflow sample (by the rules of updown_both_sites.R) from a single
# scan of each pair dataset.
river_samples <- function(transactions, market, dataset_name, pairs_file, id_col) {
  lateral_col <- if (market == "sales") "house_lateral_m" else "rental_lateral_m"
  euclid_col <- if (market == "sales") "spill_house_euclid_m" else "spill_rental_euclid_m"

  river_pairs <- load_river_pairs(pairs_file) |>
    filter(
      spill_lateral_m <= LATERAL_DIST,
      .data[[lateral_col]] <= LATERAL_DIST,
      dist_river_m <= RAD,
      .data[[euclid_col]] <= RAD
    ) |>
    select(all_of(c(id_col, "site_id", "direction", "dist_river_m")))

  exposure <- arrow::open_dataset(
    here::here("data", "processed", "analysis_datasets", "cross_section", market, dataset_name)
  ) |>
    filter(radius == RAD) |>
    select(all_of(c(
      id_col, "site_id", "distance_m", "spill_count_weekly_avg", "spill_hrs_weekly_avg"
    ))) |>
    collect()

  # All-sites updown drops transactions with any incomplete site in the Euclidean
  # radius (before joining river pairs); paired nearest checks only its two sites.
  incomplete <- exposure |>
    filter(is.na(spill_count_weekly_avg) | is.na(spill_hrs_weekly_avg)) |>
    distinct(across(all_of(id_col)))

  paired <- exposure |>
    inner_join(river_pairs, by = c(id_col, "site_id"))
  rm(exposure, river_pairs)

  updown <- paired |>
    anti_join(incomplete, by = id_col) |>
    filter(!is.na(direction)) |>
    group_by(across(all_of(id_col))) |>
    summarise(
      upstream_count = sum(spill_count_weekly_avg * (direction == 1)),
      downstream_count = sum(spill_count_weekly_avg * (direction == 0)),
      .groups = "drop"
    ) |>
    finish_sample(transactions, id_col)

  nearest_dir <- function(upstream, suffix) {
    paired |>
      filter(direction == upstream | dist_river_m == 0) |>
      group_by(across(all_of(id_col))) |>
      filter(dist_river_m == min(dist_river_m)) |>
      filter(distance_m == min(distance_m)) |>
      summarise(
        count = sum(spill_count_weekly_avg),
        hrs = sum(spill_hrs_weekly_avg),
        dist_river = first(dist_river_m),
        .groups = "drop"
      ) |>
      rename_with(function(x) paste0(x, "_", suffix), c(count, hrs)) |>
      rename_with(function(x) paste0(x, "_", suffix, "_m"), dist_river)
  }

  # Also require non-missing spill hours to match updown_both_sites.R.
  nearest <- nearest_dir(1, "up") |>
    inner_join(nearest_dir(0, "down"), by = id_col) |>
    filter(
      dist_river_up_m > 0, dist_river_down_m > 0,
      !is.na(count_up), !is.na(hrs_up), !is.na(count_down), !is.na(hrs_down)
    ) |>
    select(-hrs_up, -hrs_down) |>
    finish_sample(transactions, id_col)

  list(updown = updown, nearest = nearest)
}

cat("Building samples...\n")
river_sales <- river_samples(
  sales, "sales", "prior_to_sale_site_group_pairs", "spill_house_signed.csv", "house_id"
)
river_rentals <- river_samples(
  rentals, "rentals", "prior_to_rental_site_group_pairs", "spill_rental_signed.csv", "rental_id"
)

samples <- list(
  hedonic = list(
    sales = hedonic_sample(sales, "sales", "prior_to_sale", "house_id"),
    rentals = hedonic_sample(rentals, "rentals", "prior_to_rental", "rental_id")
  ),
  updown = list(sales = river_sales$updown, rentals = river_rentals$updown),
  nearest = list(sales = river_sales$nearest, rentals = river_rentals$nearest)
)
rm(sales, rentals, river_sales, river_rentals)

for (design in names(samples)) {
  for (market in names(samples[[design]])) {
    cat(sprintf(
      "  %s / %s: %s observations\n",
      design, market, format(nrow(samples[[design]][[market]]), big.mark = ",")
    ))
  }
}

for (proxy in AREA_PROXIES) {
  cat(sprintf(
    "  Hedonic sales without %s: %s\n",
    proxy, format(sum(is.na(samples$hedonic$sales[[proxy]])), big.mark = ",")
  ))
}


# ==============================================================================
# 5. Income Tiers and Standardisation
# ==============================================================================
# Tercile cut-offs and standardisation (centre/scale) come from `reference`,
# nationally or within region, with approximately equal transaction counts per
# tercile.
proxy_cutoffs <- function(reference, proxy, cut) {
  vals <- reference |> filter(!is.na(.data[[proxy]]))
  if (cut == "region") {
    vals <- vals |> group_by(region)
  }
  vals |>
    summarise(
      q1 = stats::quantile(.data[[proxy]], 1 / 3),
      q2 = stats::quantile(.data[[proxy]], 2 / 3),
      centre = mean(.data[[proxy]]),
      scale = stats::sd(.data[[proxy]]),
      .groups = "drop"
    )
}

add_tiers <- function(data, proxy, cut, cutoffs = proxy_cutoffs(data, proxy, cut)) {
  out <- data |> filter(!is.na(.data[[proxy]]))
  if (cut == "region") {
    out <- out |> inner_join(cutoffs, by = "region")
  } else {
    out <- out |>
      mutate(
        q1 = cutoffs$q1,
        q2 = cutoffs$q2,
        centre = cutoffs$centre,
        scale = cutoffs$scale
      )
  }
  out |>
    mutate(
      tier = factor(
        case_when(
          .data[[proxy]] <= q1 ~ "low",
          .data[[proxy]] <= q2 ~ "mid",
          TRUE ~ "high"
        ),
        levels = TIERS
      ),
      z = (.data[[proxy]] - centre) / scale
    ) |>
    select(-q1, -q2, -centre, -scale)
}

# Precompute national and regional cut-offs/standardisation on hedonic sales.
area_cutoffs <- lapply(c(region = "region", national = "national"), function(cut) {
  lapply(
    stats::setNames(AREA_PROXIES, AREA_PROXIES),
    function(proxy) proxy_cutoffs(samples$hedonic$sales, proxy, cut)
  )
})


# ==============================================================================
# 6. Estimation and Summary Helpers
# ==============================================================================
# Interact all FEs and controls with tier so the joint tier model reproduces
# separate per-tier regressions while retaining 1 km Conley covariance across
# tier boundaries for high-vs-low tests.
tier_fixed_effects <- function(market) {
  categorical <- if (market == "sales") {
    c("property_type", "old_new", "duration")
  } else {
    "property_type"
  }
  paste(c("msoa^tier", "tier^year", paste0(categorical, "^tier")), collapse = " + ")
}

tier_controls <- function(market, design) {
  controls <- c(
    if (market == "rentals") c("bedrooms", "bathrooms"),
    if (design == "nearest") RIVER_DISTANCES
  )
  if (length(controls)) paste0("i(tier, ", controls, ")")
}

fit <- function(rhs, fixed_effects, data) {
  fixest::feols(
    stats::as.formula(paste("log_price ~", paste(rhs, collapse = " + "), "|", fixed_effects)),
    data = data, vcov = spatial_vcov(), lean = TRUE
  )
}

fit_pooled <- function(data, market, design) {
  rhs <- c(
    EXPOSURE[[design]],
    if (design == "nearest") RIVER_DISTANCES,
    PROPERTY_CONTROLS[[market]]
  )
  fit(rhs, "msoa + year", data)
}

fit_tier <- function(data, market, design) {
  fit(
    c(paste0("i(tier, ", EXPOSURE[[design]], ")"), tier_controls(market, design)),
    tier_fixed_effects(market), data
  )
}

# Linear interaction of exposure with the standardised proxy z, keeping
# tier-interacted FEs and controls. The main effect z is absorbed by msoa^tier
# for MSOA-level proxies and identified from within-MSOA variation for lsoa_price.
fit_slope <- function(data, market, design) {
  exposure <- EXPOSURE[[design]]
  fit(
    c(exposure, paste0(exposure, ":z"), "z", tier_controls(market, design)),
    tier_fixed_effects(market), data
  )
}

# Estimate, standard error, and p-value of a linear combination of coefficients.
combination <- function(model, terms, weights = rep(1, length(terms))) {
  estimate <- sum(weights * stats::coef(model)[terms])
  variance <- stats::vcov(model)[terms, terms, drop = FALSE]
  std_error <- sqrt(drop(t(weights) %*% variance %*% weights))
  dof <- fixest::degrees_freedom(model, type = "t")
  tibble::tibble(
    estimate = estimate, std_error = std_error,
    p_value = 2 * stats::pt(-abs(estimate / std_error), dof), nobs = stats::nobs(model)
  )
}

tier_term <- function(tier, exposure) {
  paste0("tier::", tier, ":", exposure)
}

# Extract per-tier estimates, high-minus-low contrasts, and continuous slopes
# (plus upstream-minus-downstream differences for river designs).
summarise_tier_model <- function(split, slope, design) {
  exposure <- EXPOSURE[[design]]
  term_row <- function(model_obj, model_name, term_name, terms,
                       weights = rep(1, length(terms))) {
    combination(model_obj, terms, weights) |>
      mutate(model = model_name, term = term_name)
  }

  rows <- list()
  for (tier in TIERS) {
    for (variable in exposure) {
      rows[[length(rows) + 1L]] <- term_row(
        split, "tier", paste(variable, tier), tier_term(tier, variable)
      )
    }
    if (design != "hedonic") {
      rows[[length(rows) + 1L]] <- term_row(
        split, "tier", paste("upstream - downstream", tier),
        tier_term(tier, exposure), c(1, -1)
      )
    }
  }

  for (variable in exposure) {
    rows[[length(rows) + 1L]] <- term_row(
      split, "tier", paste(variable, "high - low"),
      tier_term(c("high", "low"), variable), c(1, -1)
    )
  }

  if (design != "hedonic") {
    rows[[length(rows) + 1L]] <- term_row(
      split, "tier", "upstream - downstream high - low",
      c(tier_term("high", exposure), tier_term("low", exposure)), c(1, -1, -1, 1)
    )
  }

  if (!is.null(slope)) {
    for (variable in exposure) {
      rows[[length(rows) + 1L]] <- term_row(
        slope, "continuous", paste(variable, "x proxy"), paste0(variable, ":z")
      )
    }
    if (design != "hedonic") {
      rows[[length(rows) + 1L]] <- term_row(
        slope, "continuous", "upstream - downstream x proxy",
        paste0(exposure, ":z"), c(1, -1)
      )
    }
  }

  bind_rows(rows)
}

summarise_pooled_model <- function(model, design) {
  exposure <- EXPOSURE[[design]]
  rows <- lapply(exposure, function(variable) {
    combination(model, variable) |> mutate(model = "pooled", term = variable)
  })
  if (design != "hedonic") {
    rows[[length(rows) + 1L]] <- combination(model, exposure, c(1, -1)) |>
      mutate(model = "pooled", term = "upstream - downstream")
  }
  bind_rows(rows)
}

tier_summary <- function(data, design) {
  data |>
    group_by(tier) |>
    summarise(
      n = n(),
      n_msoa = n_distinct(msoa),
      mean_price = mean(price_level),
      across(all_of(EXPOSURE[[design]]), list(mean = mean, sd = stats::sd)),
      .groups = "drop"
    ) |>
    tidyr::pivot_longer(-tier, names_to = "statistic") |>
    mutate(tier = as.character(tier))
}


# ==============================================================================
# 7. Estimate Specifications and Export Results
# ==============================================================================
estimates <- list()
tier_stats <- list()
saved_models <- list()

for (design in names(samples)) {
  for (market in names(samples[[design]])) {
    cat(sprintf("\n%s / %s\n", design, market))
    data <- samples[[design]][[market]]

    pooled <- fit_pooled(data, market, design)
    estimates[[length(estimates) + 1L]] <- summarise_pooled_model(pooled, design) |>
      mutate(design = design, market = market, proxy = "none", cut = "none")
    if (design %in% c("hedonic", "nearest")) {
      saved_models[[design]][[market]]$pooled <- list(model = pooled, n = nrow(data))
    }

    for (i in seq_len(nrow(VARIANTS))) {
      proxy <- VARIANTS$proxy[i]
      cut <- VARIANTS$cut[i]
      cat(sprintf("  %s, %s cut-offs\n", proxy, cut))
      # Own price uses within-sample cut-offs and standardisation; area proxies use
      # the hedonic sales sample's national or regional parameters throughout.
      tiered <- if (proxy == "own_price") {
        add_tiers(data, proxy, cut)
      } else {
        add_tiers(data, proxy, cut, area_cutoffs[[cut]][[proxy]])
      }

      split <- fit_tier(tiered, market, design)
      slope <- if (proxy != "own_price") fit_slope(tiered, market, design)
      estimates[[length(estimates) + 1L]] <- summarise_tier_model(split, slope, design) |>
        mutate(design = design, market = market, proxy = proxy, cut = cut)
      tier_stats[[length(tier_stats) + 1L]] <- tier_summary(tiered, design) |>
        mutate(design = design, market = market, proxy = proxy, cut = cut)

      if (design %in% c("hedonic", "nearest") && cut == TABLE_CUT &&
          proxy %in% names(TABLE_PROXIES)) {
        saved_models[[design]][[market]][[proxy]] <- list(joint = split, slope = slope)
      }
    }
  }
}

estimates <- bind_rows(estimates) |>
  relocate(design, market, proxy, cut, model, term)
tier_stats <- bind_rows(tier_stats) |>
  relocate(design, market, proxy, cut)

rio::export(estimates, file.path(output_dir, "estimates.csv"))
rio::export(tier_stats, file.path(output_dir, "tier_stats.csv"))


# ==============================================================================
# 8. Agreement Between Proxies
# ==============================================================================
reference <- samples$hedonic$sales

# Regional terciles computed per proxy so each pair uses all rows observed for
# both proxies, rather than intersecting with unrelated proxies.
tiers <- reference |>
  group_by(region) |>
  mutate(across(c(msoa_price, msoa_nssec, lsoa_price), function(x) {
    q <- stats::quantile(x, c(1 / 3, 2 / 3), na.rm = TRUE)
    factor(
      case_when(
        is.na(x) ~ NA_character_,
        x <= q[1] ~ "low",
        x <= q[2] ~ "mid",
        TRUE ~ "high"
      ),
      levels = TIERS
    )
  })) |>
  ungroup()

agreement <- bind_rows(
  tiers |>
    filter(!is.na(msoa_price), !is.na(msoa_nssec)) |>
    count(msoa_price, msoa_nssec) |>
    transmute(pair = "msoa_price vs msoa_nssec", first = msoa_price, second = msoa_nssec, n),
  tiers |>
    filter(!is.na(msoa_price), !is.na(lsoa_price)) |>
    count(msoa_price, lsoa_price) |>
    transmute(pair = "msoa_price vs lsoa_price", first = msoa_price, second = lsoa_price, n)
)
rio::export(agreement, file.path(output_dir, "proxy_agreement.csv"))

complete <- reference |> filter(if_all(all_of(AREA_PROXIES), ~ !is.na(.x)))
cat("\nSpearman correlations across hedonic sales transactions:\n")
print(round(stats::cor(select(complete, all_of(AREA_PROXIES)), method = "spearman"), 3))

msoa_level <- reference |>
  distinct(msoa, msoa_price, msoa_nssec) |>
  filter(!is.na(msoa_price), !is.na(msoa_nssec))
cat(
  "Spearman correlation across MSOAs, price level and NS-SEC share:",
  round(stats::cor(msoa_level$msoa_price, msoa_level$msoa_nssec, method = "spearman"), 3),
  "\n"
)

cat("\nWrote estimates to", output_dir, "\n")


# ==============================================================================
# 9. Export Slide Tables
# ==============================================================================
# One table per design (hedonic, paired nearest-overflow) and proxy in
# TABLE_PROXIES (national cut-offs), with five columns per market: pooled, three
# split-sample terciles (for per-tercile N and Adj. R^2), and the linear
# interaction with the standardised proxy (fit_slope, keeping tier-interacted
# FEs and controls). High = low p-values come from the joint tier model so 1 km
# Conley covariance across tier boundaries is accounted for.

number_cell <- function(value, digits = 3L) {
  formatted <- sub("^-0(\\.0+)?$", "0\\1", formatC(value, format = "f", digits = digits))
  sprintf("\\num{%s}", formatted)
}

coefficient_cells <- function(model, term) {
  if (!term %in% names(stats::coef(model))) return(c("", ""))
  row <- fixest::coeftable(model)[term, ]
  c(
    paste0(number_cell(row[["Estimate"]]), significance_stars(row[["Pr(>|t|)"]])),
    paste0("(", number_cell(row[["Std. Error"]]), ")")
  )
}

p_cell <- function(p_value) {
  if (p_value < 0.001) "$<$\\num{0.001}" else number_cell(p_value)
}

# Assemble the five column models, joint tier model, and price medians per market.
market_models <- function(data, market, design, cached_pooled = NULL, cached_proxy = NULL) {
  # Reuse the cached pooled fit only when no rows were dropped for a missing proxy.
  all_model <- if (!is.null(cached_pooled) && nrow(data) == cached_pooled$n) {
    cached_pooled$model
  } else {
    fit_pooled(data, market, design)
  }
  columns <- c(
    list(all = all_model),
    lapply(
      stats::setNames(TIERS, TIERS),
      function(tier) fit_pooled(filter(data, .data$tier == .env$tier), market, design)
    ),
    list(slope = cached_proxy$slope %||% fit_slope(data, market, design))
  )
  joint <- cached_proxy$joint %||% fit_tier(data, market, design)
  medians <- c(
    stats::median(data$price_level),
    vapply(
      TIERS,
      function(tier) stats::median(data$price_level[data$tier == tier]),
      numeric(1)
    ),
    stats::median(data$price_level)
  )
  list(columns = columns, joint = joint, medians = medians)
}

slide_table <- function(design, proxy, path) {
  design <- match.arg(design, c("hedonic", "nearest"))
  exposure <- EXPOSURE[[design]]
  share <- TABLE_PROXIES[[proxy]]
  fits <- lapply(c(sales = "sales", rentals = "rentals"), function(market) {
    tiered <- add_tiers(
      samples[[design]][[market]], proxy, TABLE_CUT, area_cutoffs[[TABLE_CUT]][[proxy]]
    )
    market_models(
      tiered, market, design,
      cached_pooled = saved_models[[design]][[market]]$pooled,
      cached_proxy = saved_models[[design]][[market]][[proxy]]
    )
  })
  columns <- c(fits$sales$columns, fits$rentals$columns)

  coefficient_rows <- function(label, term) {
    cells <- vapply(columns, coefficient_cells, character(2), term = term)
    c(table_row(label, cells[1, ]), table_row("", cells[2, ]))
  }

  high_low_row <- function(label, terms, weights) {
    p_vals <- vapply(fits, function(m) {
      p_cell(combination(m$joint, terms, weights)$p_value)
    }, character(1))
    table_row(label, c(
      "", sprintf("\\multicolumn{3}{c}{%s}", p_vals[["sales"]]), "",
      "", sprintf("\\multicolumn{3}{c}{%s}", p_vals[["rentals"]]), ""
    ))
  }

  if (design == "hedonic") {
    body <- c(
      coefficient_rows("Spills per week (avg.)", exposure),
      coefficient_rows(paste0("Spills per week $\\times$ ", share), paste0(exposure, ":z")),
      high_low_row(
        "$p$-value, high $=$ low",
        tier_term(c("high", "low"), exposure),
        c(1, -1)
      )
    )
  } else {
    labels <- c("Nearest upstream site", "Nearest downstream site")
    direction_p <- unlist(lapply(fits, function(m) {
      cols <- m$columns[names(m$columns) != "slope"]
      c(
        vapply(cols, function(col_model) {
          p_cell(combination(col_model, exposure, c(1, -1))$p_value)
        }, character(1)),
        ""
      )
    }), use.names = FALSE)
    body <- c(
      table_row("Spills per week (avg.)", rep("", 10L)),
      coefficient_rows(paste0("\\quad ", labels[1]), exposure[1]),
      coefficient_rows(paste0("\\quad ", labels[2]), exposure[2]),
      coefficient_rows(
        paste0("\\quad ", labels[1], " $\\times$ ", share),
        paste0(exposure[1], ":z")
      ),
      coefficient_rows(
        paste0("\\quad ", labels[2], " $\\times$ ", share),
        paste0(exposure[2], ":z")
      ),
      table_row("$p$-value, upstream $=$ downstream", direction_p),
      high_low_row(
        "$p$-value, upstream $-$ downstream gap: high $=$ low",
        c(tier_term("high", exposure), tier_term("low", exposure)),
        c(1, -1, -1, 1)
      ),
      table_row("River distance to each site", rep("Yes", 10L))
    )
  }

  medians <- c(fits$sales$medians, fits$rentals$medians)
  lines <- c(
    "\\begin{tabular}{l*{10}{c}}",
    "\\toprule",
    " & \\multicolumn{5}{c}{House Sales} & \\multicolumn{5}{c}{House Rentals} \\\\",
    "\\cmidrule(lr){2-6}\\cmidrule(lr){7-11}",
    table_row("", rep(c("All", "Low", "Middle", "High", "Linear"), 2L)),
    table_row("", paste0("(", 1:10, ")")),
    "\\midrule",
    body,
    table_row("Property controls", rep("Yes", 10L)),
    table_row("Location FE", rep("MSOA", 10L)),
    table_row("Time FE", rep("Year", 10L)),
    table_row("Median price or weekly rent (\\pounds)", number_cell(medians, digits = 0L)),
    table_row(
      "Observations",
      sprintf("\\num{%d}", as.integer(vapply(columns, stats::nobs, numeric(1))))
    ),
    table_row(
      "Adj. $R^2$",
      vapply(columns, function(model) number_cell(fixest::r2(model, "ar2")), character(1))
    ),
    "\\bottomrule",
    "\\end{tabular}"
  )
  writeLines(lines, path)
}

for (proxy in names(TABLE_PROXIES)) {
  suffix <- sub("msoa_", "", proxy)
  slide_table(
    "hedonic", proxy,
    file.path(table_dir, paste0("hedonic_count_income_groups_", suffix, ".tex"))
  )
  slide_table(
    "nearest", proxy,
    file.path(table_dir, paste0("ud_both_dir_count_income_groups_", suffix, ".tex"))
  )
}

cat("Wrote slide tables to", table_dir, "\n")
