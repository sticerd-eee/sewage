source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
# Greedy matching, neither the price nor the realised rate is a matching variable.
match_local <- function(m) {
  d <- readRDS(cache(paste0("spatial_",m)))[known==TRUE][order(id)]
  d[,unit:=.I]
  exact <- c("lsoa","yq","property_type",if(m=="Sales") c("duration","old_new") else c("bedrooms","bathrooms"))
  d[,stratum:=.GRP,by=exact]
  a <- d[,.(stratum,u=unit)]
  candidates <- a[a,on="stratum",allow.cartesian=TRUE,.(u,v=i.u)][u<v]
  candidates[, `:=`(distance=sqrt((d$easting[u]-d$easting[v])^2+(d$northing[u]-d$northing[v])^2),
    days=abs(as.integer(d$date[u]-d$date[v])),equal_count=d$n_spill_sites[u]==d$n_spill_sites[v],
    same=d$sites[u]==d$sites[v])]
  candidates <- candidates[distance<=250 & distance>0 & days<=45]
  setorder(candidates,distance,days,u,v)
  run <- function(pool,design) {
    used <- logical(nrow(d))
    keep <- logical(nrow(pool))
    u <- pool$u
    v <- pool$v
    for(i in seq_len(nrow(pool))) {
      if(!used[u[i]]&&!used[v[i]]) {
        used[u[i]] <- used[v[i]] <- keep[i] <- TRUE
      }
    }
    z <- pool[keep]
    print(list(m,design,nrow(pool),nrow(z)))
    if(!nrow(z))return(NULL)
    sel <- d[c(z$u,z$v)]
    sel[,pair:=rep(seq_len(nrow(z)),times=2)]
    stopifnot(!anyDuplicated(sel$id),all(d$stratum[z$u]==d$stratum[z$v]))
    g <- feols(log_price~x|pair,sel,vcov=conley(1),notes=FALSE)
    dx <- d$x[z$u]-d$x[z$v]
    dy <- d$log_price[z$u]-d$log_price[z$v]
    stopifnot(abs(slope(dx,dy)-coef(g)[1])<1e-8)
    gap <- function(val) slope(dx,d[[val]][z$u]-d[[val]][z$v])
    data.table(market=m,design,possible=nrow(pool),pairs=nrow(z),areas=uniqueN(sel$lsoa),
       nonzero=sum(abs(dx)>1e-9),distance_median=median(z$distance),days_median=median(z$days),
       median_abs_dx=median(abs(dx)),rms_dx=sqrt(mean(dx^2)),effective_pairs=sum(dx^2)^2/sum(dx^4),
       b=coef(g)[1],se=se(g)[1],river_m=gap("river"),near_bank=gap("bank"),
       overflow_m=gap("min_distance"),site_count=gap("n_spill_sites"),
       coast_1km=gap("tide"),omitted=gap(if(m=="Sales")"catB" else "fallback"))
  }
  many(list(run(candidates[same==FALSE],"different sets"),
            run(candidates[same==FALSE & equal_count==TRUE],"different sets, same count"),
            run(candidates[same==TRUE],"same set")))
}
output(many(lapply(markets,match_local)),"spatial_pairs")
