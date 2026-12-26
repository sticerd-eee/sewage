# Exploratory 250 m slope contrasts. Run after prepare.R from the repository root.
options(arrow.use_altrep = FALSE)
suppressPackageStartupMessages(library(data.table))
source(here::here("docs", "reports", "2026-12-13-001-hedonic-diagnostics", "common.R"))
input <- function(...) here::here("data", "processed", ...)
spatial <- function(name) here::here(
  "docs", "reports", "2026-12-09-001-public-attention-updown-river", "cache", name
)

# Use the existing English postcode-to-district assignment. Count covered
# articles in the twelve complete months ending before the transaction month.
local_articles <- function() {
  news <- new.env()
  sys.source(here::here("scripts", "R", "09_analysis", "05_news",
                       "did_attention_repeat_local_coverage.R"), envir = news)
  district <- as.data.frame(news$lsoa_districts())
  panel <- as.data.table(read_parquet(news$CONFIG$panel,
                                    col_select = c("LAD25CD", "month", "own_count")))
  setorder(panel, LAD25CD, month)
  panel[, month_id := (data.table::year(month) - 2021L) * 12L + data.table::month(month)]
  stopifnot(!anyDuplicated(district$lsoa), !anyNA(panel$own_count),
            all(panel[, all(diff(month_id) == 1), by = LAD25CD]$V1))
  panel[, articles := shift(frollsum(own_count, 12L)), by = LAD25CD]
  list(district = district,
       panel = as.data.frame(panel[month_id %in% 1:48, .(LAD25CD, month_id, articles)]))
}

read_market <- function(market, family, fields) {
  key <- if (market == "Sales") "house_id" else "rental_id"
  open_dataset(input("analysis_datasets", "cross_section", tolower(market), family)) |>
    filter(radius == 250L) |>
    select(id = all_of(key), all_of(fields)) |>
    collect() |> as.data.frame()
}

# Site IDs are shared across the paired exposure data, signed paths and the
# daily panel. Check that the selected pairs reconstruct the pooled measure.
market_pairs <- function(market, d) {
  family <- if (market == "Sales") "prior_to_sale_site_group_pairs" else "prior_to_rental_site_group_pairs"
  p <- read_market(market, family, c("site_id", "distance_m", "spill_hrs",
                                    "spill_count_weekly_avg", "n_days_in_window")) |>
    inner_join(select(d, id, n_spill_sites, easting, northing, date, year),
               by = "id", relationship = "many-to-one")
  stopifnot(!anyDuplicated(p[c("site_id", "id")]), all(p$distance_m <= 250),
            all(p$n_days_in_window == as.integer(p$date - as.Date("2021-01-01"))))
  check <- as.data.table(p)[, .(num = .N, total = sum(spill_count_weekly_avg)), by = id]
  idx <- match(d$id, check$id)
  stopifnot(all(check$num[idx] == d$n_spill_sites), max(abs(check$total[idx] - d$x)) < 1e-8)
  p
}

direction_data <- function(p, d) {
  paths <- read_parquet(spatial("signed_inland_pairs.parquet")) |>
    filter(euclid_m <= 250, dist_river_m <= 250, dist_river_m > 0) |>
    as.data.frame()
  # With one nearby site, the entire x belongs to the path being compared.
  # Require both directions around the same overflow within each market.
  matched <- p |>
    filter(n_spill_sites == 1L) |>
    inner_join(paths, by = c("easting", "northing", "site_id"), relationship = "many-to-one") |>
    filter(abs(distance_m - euclid_m) < .01) |>
    filter(any(direction == 1L) & any(direction == -1L), .by = site_id) |>
    transmute(id, g = as.integer(direction == 1L), river_length = dist_river_m / 100)
  inner_join(d, matched, by = "id", relationship = "one-to-one")
}

# Baseline recurrence is measured before the analysed transactions. Require
# evidence for all four quarters at every site and at least one active quarter.
recurrence_data <- function(p, d) {
  q <- open_dataset(input("spills", "site_group_spills_quarterly.parquet")) |>
    filter(year == 2021L) |>
    select(site_id, quarter, annual_status, spill_hrs_qt) |> collect()
  stopifnot(!anyDuplicated(q[c("site_id", "quarter")]))
  activity <- p |>
    filter(year >= 2022L) |> select(id, site_id, n_spill_sites) |>
    left_join(q, by = "site_id", relationship = "many-to-many") |>
    summarise(known = n() == 4L * first(n_spill_sites) &&
                all(annual_status %in% c("reported_positive", "reported_zero")) &&
                all(is.finite(spill_hrs_qt)),
              active = n_distinct(quarter[spill_hrs_qt > 0]), .by = id) |>
    filter(known, active > 0) |> transmute(id, g = as.integer(active == 4L))
  inner_join(d, activity, by = "id", relationship = "one-to-one")
}

# Reconstruct hours from the same clipped intervals as the prior engine.
# The published daily file's splitter ends at 23:59:59, losing one second
# per midnight crossed. Requiring exact agreement there would select on
# duration. Here each day's upper endpoint is the following midnight.
daily_hours <- function(sites) {
  origin <- as.numeric(as.POSIXct("2021-01-01", tz = "UTC"))
  cutoff <- as.numeric(as.POSIXct("2024-01-01", tz = "UTC"))
  events <- open_dataset(input("spills", "matched_events",
                              "spill_events_matched.parquet")) |>
    filter(year >= 2021L, site_id %in% sites) |>
    select(site_id, start_time, end_time) |> collect() |> as.data.frame() |> as.data.table()
  events[, start := pmax(as.numeric(start_time), origin)]
  events[, end := pmin(as.numeric(end_time), cutoff)]
  events <- events[end > start, .(site_id, start, end)]
  first <- floor((events$start - origin) / 86400)
  length_days <- as.integer(ceiling((events$end - origin) / 86400) - first)
  stopifnot(all(length_days >= 1L))
  slices <- events[rep(seq_len(.N), times = length_days)]
  slices[, day := rep(first, times = length_days) + sequence(length_days) - 1L]
  slices[, midnight := origin + day * 86400]
  slices[, hrs := (pmin(end, midnight + 86400) - pmax(start, midnight)) / 3600]
  stopifnot(all(slices$hrs > 0), abs(sum(slices$hrs) - sum(events$end - events$start) / 3600) < 1e-5)
  slices[, .(spill_hrs = sum(hrs)), by = .(site_id, date = as.Date("2021-01-01") + day)]
}

# The daily panel's count indicates a spilling day. Only decompose duration.
# Daily totals must agree with the matched prior-window hours at every site.
# Missing rain on a positive day invalidates that entire site-window.
rain_data <- function(p, d) {
  p <- as.data.table(p)[year <= 2023L]
  sites <- unique(p$site_id)
  daily <- open_dataset(input("spills", "site_group_spills_daily_with_rainfall.parquet")) |>
    filter(site_id %in% sites, year <= 2023L) |>
    select(site_id, date, site_missing, rain = rainfall_max_9cell_d01_strict) |>
    collect() |> as.data.frame() |> as.data.table()
  setorder(daily, site_id, date)
  hours <- daily_hours(sites)
  daily[, spill_hrs := 0]
  daily[hours, on = .(site_id, date), spill_hrs := i.spill_hrs]
  stopifnot(abs(sum(daily$spill_hrs) - sum(hours$spill_hrs)) < 1e-5)
  # A contiguous, complete calendar at each site permits indexing the
  # cumulative totals directly by the final included day of each pair.
  calendar <- seq(as.Date("2021-01-01"), as.Date("2023-12-31"), by = "day")
  check <- daily[, .(complete = .N == length(calendar) && all(date == calendar),
                     start = .I[1L]), by = site_id]
  stopifnot(all(check$complete), !anyNA(daily$site_missing))
  daily[, bad := site_missing | !is.finite(spill_hrs) | (spill_hrs > 0 & !is.finite(rain))]
  daily[, dry := fifelse(!bad & spill_hrs > 0 & rain < .25, spill_hrs, 0)]
  daily[, c("dry", "total", "bad") :=
          .(cumsum(dry), cumsum(spill_hrs), cummax(as.integer(bad))), by = site_id]
  p[, idx := check$start[match(site_id, check$site_id)] + n_days_in_window - 1L]
  stopifnot(!anyNA(p$idx), all(daily$date[p$idx] == p$date - 1L),
            all(daily$site_id[p$idx] == p$site_id))
  p[, ok := daily$bad[idx] == 0L & is.finite(daily$total[idx]) &
              abs(daily$total[idx] - spill_hrs) < 1e-5]
  stopifnot(all(p$ok | daily$bad[p$idx] > 0L))
  message("Pairs: ", nrow(p), ", incomplete: ", sum(daily$bad[p$idx] > 0),
          ", daily vs pair duration mismatch after missing exclusions: ",
          sum(daily$bad[p$idx] == 0L & !p$ok))
  p[, dry := daily$dry[idx]]
  agg <- p[, .(ok = all(ok), dry = sum(dry), total = sum(spill_hrs)), by = id]
  out <- d |>
    inner_join(as.data.frame(agg[ok == TRUE]), by = "id", relationship = "one-to-one") |>
    mutate(dry = 7 * dry / n_days_in_window, wet = hours - dry)
  message("Rainfall reconciliation: ", nrow(out), " rows, minimum wet ", min(out$wet),
          ", missing wet ", sum(is.na(out$wet)), ", largest difference ",
          max(abs(out$hours - 7 * out$total / out$n_days_in_window)))
  stopifnot(all(out$year <= 2023L), min(out$wet) > -1e-5,
            max(abs(out$hours - 7 * out$total / out$n_days_in_window)) < 1e-7)
  out
}

# Estimate x and x times group, with a separate level unless already included.
# For rain, x is total hours and extra is dry hours. Thus the same two
# coefficients give wet and dry-minus-wet marginal log-price slopes.
contrast <- function(d, market, variant, rhs = "x + extra + g") {
  rain <- variant == "dry"
  if (rain) {
    d$x <- d$hours
    d$extra <- d$dry
  } else {
    d <- d[!is.na(d$g), , drop = FALSE]
    d$extra <- d$x * d$g
  }
  message(market, " ", variant, " eligible ", nrow(d))
  bind_rows(lapply(seq_along(time_names), function(spec) {
    model <- fit_one(d, market, spec, rhs)
    sample <- d[obs(model), , drop = FALSE]
    b <- coef(model)[c("x", "extra")]
    v <- vcov(model)[names(b), names(b)]
    s <- sqrt(c(v[1, 1], v[2, 2], sum(v)))
    stopifnot(all(is.finite(b)), all(s > 0), nobs(model) == nrow(sample))
    data.frame(market, spec, variant, term = "difference",
               b = unname(b[2]), se = s[2], n = nobs(model), df = degrees_freedom(model, "t"),
               b0 = unname(b[1]), se0 = s[1], b1 = sum(b), se1 = s[3],
               n0 = if (rain) sum(sample$wet > 1e-7) else sum(sample$g == 0L),
               n1 = if (rain) sum(sample$dry > 1e-7) else sum(sample$g == 1L),
               eligible = nrow(d))
  }))
}

run_market <- function(market, news) {
  d <- get_data(market)
  p <- market_pairs(market, d)
  river <- read_parquet(spatial("coord_river_cso_dist.parquet")) |>
    select(easting, northing, river_dist_m)
  coast <- read_market(market, "prior_characteristics", "min_coast_dist_m")
  samples <- list(
    river = d |> inner_join(river, by = c("easting", "northing"), relationship = "many-to-one") |>
      mutate(g = as.integer(river_dist_m <= 100)),
    coast = d |> inner_join(coast, by = "id", relationship = "one-to-one") |>
      mutate(g = as.integer(min_coast_dist_m <= 2000)),
    direction = direction_data(p, d),
    news = d |> inner_join(news$district, by = "lsoa", relationship = "many-to-one") |>
      inner_join(news$panel, by = c("LAD25CD", "month_id"), relationship = "many-to-one") |>
      mutate(g = as.integer(articles > 0)),
    flat = d |> filter(property_type %in% c("F", "S", "D", "T", "B")) |>
      mutate(g = as.integer(property_type == "F")),
    persistent = recurrence_data(p, d),
    dry = rain_data(p, d)
  )
  bind_rows(lapply(names(samples), function(variant) {
    rhs <- switch(variant, flat = "x + extra", dry = "x + extra",
                  direction = "x + extra + g + river_length + min_distance",
                  "x + extra + g")
    contrast(samples[[variant]], market, variant, rhs)
  }))
}

news <- local_articles()
rows <- bind_rows(lapply(markets, run_market, news = news))
stopifnot(nrow(rows) == 98L, !anyDuplicated(rows[c("market", "variant", "spec")]),
          all(rows$n0 > 0 & rows$n1 > 0),
          all(with(subset(rows, variant != "dry"), n0 + n1 == n)))
rows$p <- 2 * pt(-abs(rows$b / rows$se), rows$df)
rows$p_holm <- p.adjust(rows$p, method = "holm")
save_rows(rows, "heterogeneity")
print(rows[rows$spec == 7, ])
