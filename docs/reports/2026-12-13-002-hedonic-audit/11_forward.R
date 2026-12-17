source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
source(file.path(root,"blocks.R"))
# A fixed future year is constant within a set. Instead, test whether the
# history available at each sale predicts its own subsequent 365-day window.
# Reset the count, allow a 7-day gap, use neither future events nor outcomes
# to form the historical regressor. Matched identities remain retrospective.
a <- readRDS(cache("reliability_annual"))
e <- as.data.table(read_parquet(input("matched_events_annual_data","matched_events_annual_data.parquet"),
        col_select=c("site_id","start_time","end_time","year")))
origin <- as.numeric(as.POSIXct("2021-01-01",tz="UTC"))
e <- e[year>=2021,.(site_id,start=as.numeric(start_time)-origin,end=as.numeric(end_time)-origin)]
e <- e[is.finite(start)&is.finite(end)&end>start][order(site_id,start)]
out <- list()
for(m in markets){
 d <- read_market(m)[n_days_in_window+372<=1461]
 p <- readRDS(cache(paste0("pairs",m)))[id%in%d$id,.(id,site_id,day=n_days_in_window+7L)]
 bysite <- split(e[site_id%in%p$site_id],by="site_id")
 u <- unique(p[,.(site_id,day)])
 valid <- function(day){
  yr <- 2021L+findInterval(day,c(365,730,1095))
  a[data.table(site_id=u$site_id,year=yr),on=c("site_id","year"),ok]
 }
 u[,known:=valid(day)&valid(day+364)]
 u[known==TRUE,fwd:={
    z <- bysite[[as.character(.BY$site_id)]]
    vapply(day,function(t){
      if(is.null(z))return(0L)
      lo <- t*86400; hi <- lo+365*86400
      ix <- z$start<hi&z$end>lo
      length(stamps(pmax(z$start[ix],lo),pmin(z$end[ix],hi)))
    },integer(1))
 },by=site_id]
 stopifnot(all(is.na(u$fwd)==!u$known))
 p <- u[p,on=c("site_id","day")]
 sets <- p[,.(grp=paste(sort(site_id),collapse="."),forward=7*sum(fwd)/365),by=id]
 d[, `:=`(set_fe=paste(lsoa,sets$grp[match(id,sets$id)]),future=sets$forward[match(id,sets$id)])]
 saveRDS(d[,.(id,future)],cache(paste0("fwd",m)))
 for(cohort in c("All","2022 onward")){
   sub <- if(cohort=="All") d else d[year>=2022]
   scored <- sub[is.finite(future)]
   z <- scored[obs(fit(scored,m,7,v="iid"))]
   for(s in c(1,5,7)){
     tim <- gsub("lsoa","set_fe",fixed[s])
     x1 <- partial(z,m,s,"x")
     r <- partial(z,m,s,"x",fe=tim)
     z[, `:=`(within_x=r,between_x=x1-r)]
     f <- fit(z,m,s,out="future",drop=FALSE)
     g <- fit(z,m,s,out="future",rhs="within_x + between_x",drop=FALSE)
     h <- fit(z,m,s,out="future",fe=tim)
     wt <- sum(r^2)/sum(x1^2)
     stopifnot(abs(sum(coef(g)[1:2]*c(wt,1-wt))-coef(f)[1])<1e-6,
               abs(coef(h)[1]-coef(g)[1])<1e-6)
     out[[paste(m,s,cohort)]] <- cbind(data.table(market=m,spec=s,cohort,
       eligible=nrow(sub),scored=nrow(scored),within_share=wt,within=unname(coef(h)[1]),
       within_se=unname(se(h)[1]),across=unname(coef(g)[2]),across_se=unname(se(g)[2]),
       price=coef(fit(z,m,s,v="iid"))[["x"]]),stat(f))
   }
 }
}
output(many(out),"forward")

