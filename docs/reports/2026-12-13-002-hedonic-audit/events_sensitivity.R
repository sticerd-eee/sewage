# Value of changing the event series, isolated from deleting transactions.
source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
cw <- readRDS(cache("events_crosswalk"))
cw <- readRDS(cache("events_pooled"))[,.(site_id,year,pooled)][cw,on=c("site_id","year")]
ticks <- readRDS(cache("events_ticks"))
origin <- as.numeric(as.POSIXct("2021-01-01",tz="UTC"))
setorder(cw,site_id,year)
cw[,':='(suspect=cummax(as.integer(conflict)),
         mixed=cummax(as.integer(n_outlets>1)),
         gaps=cummax(as.integer(partial)),
         reversal=cummax(as.integer(annual_status=="reported_zero" & !is.na(intervals))),
         large=cummax(as.integer(usable & n_outlets==1 & abs(n-raw_count)>5)),
         uu=cummax(as.integer(water_company=="United Utilities" & year<=2022))),
   by=site_id]
make <- function(m) {
 d <- readRDS(cache(m))
 p <- readRDS(cache(paste0("pairs",m)))[id%in%d$id]
 yr <- function(t)2021L+findInterval(t,c(365,730,1095,1461))
 p[,year:=yr(n_days_in_window-1L)]
 flags <- c("suspect","mixed","gaps","reversal","large","uu")
 p <- cw[,c("site_id","year",flags),with=FALSE][p,on=c("site_id","year")]
 p[,year:=yr(n_days_in_window)-1L]
 q <- cw[,.(site_id,year,prev_count=ifelse(usable,n,NA_real_),prev_ea=raw_count,pooled)]
 p <- q[p,on=c("site_id","year")]
 p[,c("original","minute"):= {
   k <- match(.BY$site_id,ticks$site_id)
   times <- origin+n_days_in_window*86400
   if(is.na(k))list(0L,0L) else list(findInterval(times,ticks$full[[k]],left.open=TRUE),
                                    findInterval(times,ticks$minute[[k]],left.open=TRUE))
 },by=site_id]
 stopifnot(all(p$original==p$spill_count,na.rm=TRUE))
 t <- p[,c(list(check=sum(original),short_count=sum(minute),previous=sum(prev_count)*7/365,
               pool=sum(pooled)*7/365,ea=sum(prev_ea)*7/365),lapply(.SD,max)),by=id,.SDcols=flags]
 z <- t[d,on="id"]
 r <- z[is.finite(x)&is.finite(hours)]
 stopifnot(all(r$check==r$spill_count))
 r[,x_min:=short_count*7/n_days_in_window]
 r[,changed:=abs(x_min-x)>1e-8]
 z <- z[is.finite(previous)&is.finite(ea)]
 # Retrospective annual checks condition on monitoring evidence and can select
 # on post-transaction activity. None is a recommended ex ante filter.
 options <- list(baseline=r,minute=copy(r)[,x:=x_min],
                 one_outlet=r[mixed==0],agreement=r[suspect==0],
                 full_membership=r[gaps==0],no_annual_reversals=r[reversal==0],
                 no_large=r[large==0],no_uu=r[uu==0],
                 previous_event=copy(z)[,x:=previous],previous_ea=copy(z)[,x:=ea],
                 previous_pooled=copy(z)[,x:=pool],
                 previous_paired=z[is.finite(x)][,x:=pool],
                 previous_single_event=copy(z[mixed==0])[,x:=previous],
                 previous_single_ea=copy(z[mixed==0])[,x:=ea])
 results <- list()
 for(s in c(1L,5L,7L)){
   b <- fit(r,m,s)
   u <- r[obs(b)]
   rx <- partial(u,m,s,"x")
   leverage <- function(j)sum(rx[j]^2)/sum(rx^2)
   for(key in names(options)) {
     a <- options[[key]]
     fit_a <- fit(a,m,s)
     if(key %in% c("previous_pooled","previous_paired")) {
       v <- if(key=="previous_pooled")"prev" else "pair_prev"
       check <- ref("windows")[market==m & spec==s & variant==v]
       stopifnot(nrow(check)==1L,check$n==nobs(fit_a),abs(check$b-coef(fit_a)["x"])<1e-7,
                 abs(check$se-se(fit_a)["x"])<1e-7)
     }
     results[[key]] <- cbind(data.table(market=m,spec=s,variant=key,before_fe=nrow(a),mean_x=mean(a$x)),
                                stat(fit_a))
     if(!grepl("previous",key)){
        j <- if(key=="minute")u$changed else !u$id%in%a$id
        results[[key]][,':='(affected=sum(j),partial_leverage=leverage(j))]
     }
   }
   if(s==1L) rows <- list()
   rows[[as.character(s)]] <- many(results)
 }
 many(rows)
}
out <- many(lapply(markets,make))
stopifnot(all(out[variant=="previous_event",n]==out[variant=="previous_ea",n]),
          all(out[variant=="previous_single_event",n]==out[variant=="previous_single_ea",n]),
          all(out[variant=="baseline",n]==out[variant=="minute",n]))
output(out,"events_sensitivity")
print(out[spec==7])
