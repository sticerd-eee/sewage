# Run with Rscript from the project root. Only aggregate statistics are written.
suppressPackageStartupMessages({
  library(data.table)
  library(fixest)
  library(here)
})
setDTthreads(2)
setFixest_nthreads(1)
arrow::set_cpu_count(2)
options(arrow.use_altrep = FALSE)
out <- here("docs", "reports", "2026-12-16-001-hedonic-local-comparisons")
input <- function(...) here("data", "processed", ...)
read_cols <- function(path, cols) {
  d <- as.data.table(arrow::read_parquet(path, col_select = dplyr::all_of(cols)))
  setkey(d, NULL)
  d
}
cross_section <- function(market, part, radius, cols) {
  src <- arrow::open_dataset(input("analysis_datasets", "cross_section", tolower(market), part, paste0("radius=", radius)))
  as.data.table(as.data.frame(dplyr::collect(dplyr::select(src, dplyr::all_of(cols)))))
}

prepare <- function(market, radius) {
  sale <- market == "Sales"
  id <- if (sale) "house_id" else "rental_id"
  price <- if (sale) "price" else "listing_price"
  part <- if (sale) "prior_to_sale" else "prior_to_rental"
  cols <- c(id, "n_spill_sites", "spill_count_weekly_avg", "spill_hrs_weekly_avg")
  d <- cross_section(market, part, radius, cols)[n_spill_sites > 0 &
    is.finite(spill_count_weekly_avg) & is.finite(spill_hrs_weekly_avg)]
  setnames(d, c(id, "spill_count_weekly_avg"), c("tx", "x"))
  controls <- if (sale) c("old_new","duration") else c("bedrooms","bathrooms")
  path <- if (sale) "transactions/sales.parquet" else "transactions/rentals.parquet"
  h <- read_cols(input(path), c(id, price, "qtr_id", "lsoa", "msoa", "latitude",
                                "longitude", "property_type", controls))
  setnames(h, c(id,price), c("tx","price"))
  d <- h[d, on = "tx", nomatch = NULL]
  rm(h)
  d <- d[complete.cases(d) & price > 0]
  stopifnot(!anyDuplicated(d$tx))
  for (v in c("property_type", if (sale) controls)) set(d, j = v, value = factor(d[[v]]))
  d[, year := 2021L + (qtr_id - 1L) %/% 4L]
  d[, cq := (qtr_id - 1L) %% 4L + 1L]
  d[, dy := paste(sub(" [0-9]{3}[A-Z]$", "", lsoa), year)]
  d[, log_price := log(price)]
  transactions <- d$tx
  src <- arrow::open_dataset(input("analysis_datasets", "repeat_transactions", paste0(tolower(market), "_repeat_mapping.parquet")))
  ids <- src |>
    dplyr::select(dplyr::all_of(c(id,"repeat_id"))) |>
    dplyr::filter(.data[[id]] %in% transactions) |>
    dplyr::collect() |>
    as.data.frame() |>
    as.data.table()
  setnames(ids, id, "tx")
  stopifnot(!anyDuplicated(ids$tx), !anyNA(ids$repeat_id))
  rid <- ids$repeat_id[match(d$tx, ids$tx)]
  d[, home := .GRP, by = .(key_id = ifelse(is.na(rid), paste0("t",tx), paste0("r",rid)))]
  rm(ids, rid)
  # Represent exact sets by sorted site IDs. Site IDs are unique within transaction.
  pair <- paste0(part, "_site_group_pairs")
  p <- cross_section(market, pair, radius, c(id,"site_id"))
  setnames(p,id,"tx")
  p[, j := match(tx, d$tx)]
  p <- p[!is.na(j), .(j,site_id)]
  setorder(p,j,site_id)
  stopifnot(!anyDuplicated(p, by=c("j","site_id")), all(tabulate(p$j, nrow(d)) == d$n_spill_sites))
  # Vectorised set key to avoid evaluating paste for each individual sale.
  key <- rep("", nrow(d))
  p[, position := rowid(j)]
  for (k in seq_len(max(p$position))) {
    a <- p[position == k]
    key[a$j] <- paste(key[a$j], a$site_id, sep = "/")
  }
  d[, sites := match(key, unique(key))]
  d
}

top_share <- function(w,k) sum(head(sort(w,decreasing=TRUE),k))
n80 <- function(w) which(cumsum(sort(w,decreasing=TRUE)) >= .8)[1]

# For a given transaction, find the largest absolute frequency difference
# against a different home. Evaluate both directions of the comparison.
compare_homes <- function(x, home) {
  if (length(x) < 2L) return(0)
  gap <- pmax(x-min(x), max(x)-x)
  if (!anyDuplicated(home)) return(gap)
  for (j in unique(home[duplicated(home)])) {
    other <- x[home != j]
    own <- x[home == j]
    gap[home == j] <- if(length(other)) pmax(own-min(other),max(other)-own) else 0
  }
  gap
}

support <- function(z,market,place) {
  rbindlist(lapply(list("area",c("area","qtr_id"),c("area","qtr_id","property_type")),function(groups) {
    z[, max_gap := compare_homes(x, home), by=groups]
    rbindlist(lapply(c(0.1,0.25,0.5,1),function(threshold) {
      keep <- z$max_gap >= threshold
      data.table(market,place,matched=paste(groups,collapse="+"),threshold,
                 n=nrow(z),share_obs=mean(keep),share_ss=sum(z$weight[keep]))
    }))
  }))
}

analyse <- function(market, radius) {
  message(Sys.time(), " Preparing ",market," ",radius)
  d <- prepare(market,radius)
  gc()
  controls <- if (market == "Sales") "property_type + old_new + duration" else
    "property_type + bedrooms + bathrooms"
  model <- function(dat, place, partial = FALSE, spatial = TRUE, time = "dy + cq") {
    lhs <- if (partial) "x ~ " else "log_price ~ x + "
    fe <- if (!nzchar(time)) place else if (startsWith(time,paste0(place,"^"))) time else paste(place, "+", time)
    f <- as.formula(paste(lhs, controls, "|", fe))
    feols(f, data = dat, notes = FALSE, fixef.tol = 1e-8,
          vcov = if (partial || !spatial) "iid" else conley(1))
  }
  fits <- list()
  record <- function(dat, place, test, spatial=TRUE, time="dy + cq") {
    fit <- model(dat,place,spatial=spatial,time=time)
    fits[[length(fits)+1L]] <<- data.table(market,radius,place,test,n=nobs(fit),
      beta=unname(coef(fit)["x"]),se_conley=if(spatial) unname(se(fit)["x"]) else NA_real_,
      p_conley=if(spatial) unname(pvalue(fit)["x"]) else NA_real_)
    fit
  }
  base_l <- model(d,"lsoa",spatial=FALSE)
  common <- d[obs(base_l)]
  rm(base_l)
  stopifnot(common[,all(uniqueN(msoa)==1L),by=lsoa][,all(V1)])
  diagnostics <- list()
  overlap <- list()
  for (place in c("msoa","lsoa")) {
    message(Sys.time(), " Estimating ",market," ",radius," ",place)
    fit <- record(d,place,"baseline")
    z <- d[obs(fit)]
    z[, area := get(place)]
    aux <- model(z,place,partial=TRUE)
    stopifnot(nobs(aux)==nrow(z))
    rx <- resid(aux)
    u <- resid(fit)
    ss <- sum(rx^2)
    stopifnot(abs(sum(rx*z$log_price)/ss - coef(fit)[["x"]]) < 1e-6)
    z[, weight := rx^2/ss]
    z[, score := rx*u/ss]
    h <- z[,.(w=sum(weight), influence=abs(sum(score))),by=home]
    g <- z[,.(w=sum(weight), homes=uniqueN(home), sets=uniqueN(sites),
              spread=max(x)-min(x), influence=abs(sum(score))),by=area]
    # Compare properties in the same calendar year-quarter with different sets of overflows.
    z[, comparison := uniqueN(sites)>1L & uniqueN(home)>1L, by=.(area,qtr_id)]
    # Remove any candidate whose only different set is at the same home.
    if (z[,any(uniqueN(sites)>1L),by=.(home,area,qtr_id)][,any(V1)]) {
      z[comparison==TRUE, comparison := {
        a <- .SD
        vapply(seq_len(.N),function(i)any(a$home!=a$home[i] & a$sites!=a$sites[i]), logical(1))
      },by=.(area,qtr_id),.SDcols=c("home","sites")]
    }
    z[, span_one := max(x)-min(x)>=1,by=.(area,qtr_id)]
    z[, within_one := pmax(x-min(x),max(x)-x)>=1, by=area]
    z[, peer_one := pmax(x-min(x),max(x)-x)>=1,by=.(area,qtr_id)]
    top_pct <- function(frac) top_share(h$w,ceiling(nrow(h)*frac))
    diagnostics[[place]] <- data.table(market,radius,place,n=nrow(z),properties=nrow(h),
      areas=nrow(g),median_homes=median(g$homes),ss=ss,properties_eff=1/sum(h$w^2),
      properties_80=n80(h$w),areas_eff=1/sum(g$w^2),areas_80=n80(g$w),
      top1_home=max(h$w),top10_homes=top_share(h$w,10),top1pct_homes=top_pct(.01),
      top1_area=max(g$w),top10_areas=top_share(g$w,10),share_areas_lt10=mean(g$homes<10),
      weight_lt5=g[homes<5,sum(w)],weight_lt10=g[homes<10,sum(w)],weight_lt20=g[homes<20,sum(w)],
      weight_different_sets=g[sets>1,sum(w)],same_qtr_different_set=mean(z$comparison),
      weight_same_qtr_different_set=z[comparison==TRUE,sum(weight)],
      weight_span_one=g[spread>=1,sum(w)],same_qtr_span_one=mean(z$span_one),
      obs_one=mean(z$within_one),same_qtr_one=mean(z$peer_one))
    if (radius == 250) overlap[[place]] <- support(z,market,place)
    setorder(h,-w)
    setorder(g,-w)
    drops <- list(top10=head(h$home,10),top001=head(h$home,ceiling(.001*nrow(h))),
                  top01=head(h$home,ceiling(.01*nrow(h))))
    for (test in names(drops)) {
      record(z[!home %in% drops[[test]]],place,test,spatial=radius==250)
    }
    record(z[!area %in% head(g$area,10)],place,"top10_areas",spatial=radius==250)
    record(z[!home %in% head(h[order(-influence),home],10)],place,"score10",spatial=FALSE)
    for (k in c(5,10,20)) {
      record(z[area %in% g[homes>=k,area]],place,paste0("min",k),spatial=radius==250)
    }
    if (radius==250) {
      # Same set of properties for both geographic choices.
      record(common,place,"common")
      record(common,place,"common_quarter",time="dy + qtr_id")
      record(common,place,"common_no_time",time="",spatial=FALSE)
      record(z[comparison==TRUE],place,"different_set_same_quarter")
      record(z,place,"area_by_quarter",time=paste0(place,"^qtr_id"))
      for (v in head(h[order(-influence),home],5)) {
        record(z[home!=v],place,"single_high_score",spatial=FALSE)
      }
    }
    rm(z,fit,aux,h,g)
    gc()
  }
  results <- list(diagnostics=rbindlist(diagnostics),refits=rbindlist(fits))
  if (radius == 250) results$overlap <- rbindlist(overlap)
  results
}
args <- commandArgs(trailingOnly = TRUE)
for (radius in if(length(args)) as.integer(args) else c(250L,500L,1000L)) {
  results <- lapply(c("Rentals","Sales"),analyse,radius=radius)
  for (key in names(results[[1]])) {
    fwrite(rbindlist(lapply(results,"[[",key)),file.path(out,paste0(key,"_",radius,".csv")))
  }
  message(Sys.time(), " Complete ",radius)
}
