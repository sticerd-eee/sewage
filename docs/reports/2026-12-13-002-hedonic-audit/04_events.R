source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
source(file.path(root,"blocks.R"))
area <- function(t,stamp) {
  stamp <- sort(stamp)
  j <- findInterval(t,stamp)
  t*j-c(0,cumsum(stamp))[1+j]
}
origin <- as.POSIXct("2021-01-01",tz="UTC")
e <- as.data.table(read_parquet(input("matched_events_annual_data","matched_events_annual_data.parquet"),
        col_select=c("site_id","start_time","end_time","year")))
e <- e[year>=2021,.(site_id,start=pmax(0,as.numeric(start_time)-as.numeric(origin)),end=as.numeric(end_time)-as.numeric(origin))]
e <- e[is.finite(start)&is.finite(end)&end>start][order(site_id,start)]
cross <- as.data.table(read_parquet(input("matched_events_annual_data","site_group_crosswalk.parquet")))
setorder(cross,site_id,year)
cross[,bad:=cummax(as.integer(annual_status%in%c("absent","reported_na") |
                    (annual_status=="reported_positive" & matched_event_count==0L)))==1L,by=site_id]
stopifnot(!anyDuplicated(cross,by=c("site_id","year")),!anyNA(cross$bad))
sites <- cross[!is.na(ngr)&is.finite(easting)&is.finite(northing),.SD[.N],by=site_id]
setkey(e,site_id)
# Endpoints include the forecast counterfactual at a common 365-day cutoff,
# and the rental creation day (if eligible), holding site memberships fixed.
audit <- list(); timing <- list()
for(m in markets){
 d <- readRDS(cache(m))
 p <- readRDS(cache(paste0("pairs",m)))[id%in%d$id]
 z <- sites[p,on="site_id"][d[,.(id,px=easting,py=northing)],on="id",nomatch=NULL]
 stopifnot(max(abs(z$distance_m-sqrt((z$px-z$easting)^2+(z$py-z$northing)^2)))<1e-6,
    all(z$distance_m<=250),all(d$n_spill_sites==p[,.N,by=id][d,on="id",N]))
 p[,created:=if(m=="Rentals")as.integer(d$listing_created[match(id,d$id)]-as.Date(origin)) else NA_integer_]
 # Stamps can be evaluated at all transaction dates with a single binary search.
 use <- unique(p$site_id)
 bysite <- split(e[site_id%in%use],by="site_id")
 p[,c("count","hours_check","frozen","created_count"):= {
   a <- bysite[[as.character(.BY$site_id)]]
   t <- n_days_in_window*86400
   ticks <- if(is.null(a)) numeric() else stamps(a$start,a$end)
   hours <- if(is.null(a)) rep(0,.N) else (area(t,a$start)-area(t,a$end))/3600
   list(findInterval(t,ticks,left.open=TRUE),hours,rep(findInterval(365*86400,ticks,left.open=TRUE),.N),
        findInterval(created*86400,ticks,left.open=TRUE))
 },by=site_id]
 invalid <- function(days) {
   yr <- 2021L+findInterval(days-1L,c(365,730,1095,1461))
   cross[data.table(site_id=p$site_id,year=yr),on=c("site_id","year"),bad]
 }
 p[,unknown:=invalid(n_days_in_window)]
 p[,creation_bad:=invalid(created)]
 r <- p[,.(blocked=any(unknown),count=sum(count),hrs=sum(hours_check),
    frozen=7*sum(frozen)/365,create_x=if(is.na(created[1])||created[1]<30||any(creation_bad))NA_real_ else
      7*sum(created_count)/created[1]),by=id][d,on="id"]
 r[,rebuilt:=fifelse(blocked,NA_real_,count*7/n_days_in_window)]
 audit[[m]] <- r[,.(market=m,n=.N,pairs=nrow(p),wrong_missing=sum(blocked!=is.na(x)),
     wrong_count=sum(spill_count!=count,na.rm=TRUE),wrong_hours=sum(abs(hrs-spill_hrs)>1e-6,na.rm=TRUE),
     max_hours_error=max(abs(hrs-spill_hrs),na.rm=TRUE),wrong_pair=sum(p$count!=p$spill_count,na.rm=TRUE),
     wrong_rate=sum(abs(rebuilt-x)>1e-10,na.rm=TRUE))]
 print(audit[[m]])
 saveRDS(r[,.(id,rebuilt,blocked,frozen,create_x)],cache(paste0("rebuild",m)),compress=FALSE)
 r <- r[is.finite(x)&is.finite(hours)]
 variants <- list(rebuilt=copy(r)[,x:=rebuilt],freeze2021=copy(r)[,x:=frozen],
    after_q1=r[yq>1],after_year=r[year>=2022])
 if(m=="Rentals"){
   r[,age:=as.integer(date-listing_created)]
   variants$created_common <- r[is.finite(create_x)]
   variants$created_x <- r[is.finite(create_x)][,x:=create_x]
   variants$created_clock <- copy(variants$created_x)[, `:=`(year=as.integer(format(listing_created,"%Y")),
     cq=(as.integer(format(listing_created,"%m"))-1)%/%3+1)]
   variants$created_clock[, `:=`(yq=4*(year-2021)+cq,dy=paste(lad,year))]
   variants$created_clock[,trend:=(yq-1)/4]
   variants$confirmed <- r[!is.na(rented)]
   variants$prompt <- r[age>=0&age<=60]
   output(r[,.(n=.N,median=median(price)),by=.(fallback=is.na(rented),age_bin=cut(age,c(-Inf,-1,0,60,365,Inf)))],"dating")
 }
 for(key in names(variants)) for(s in 1:7) {
    v <- variants[[key]]
    f <- fit(v,m,s)
    u <- v[obs(f)]
    xx <- partial(u,m,s,"x")
    timing[[paste(m,key,s)]] <- cbind(data.table(market=m,spec=s,variant=key),stat(f),
      data.table(first_share=mean(u$yq==1),first_leverage=sum(xx[u$yq==1]^2)/sum(xx^2),variance=mean(xx^2)))
 }
}
output(many(audit),"event_replication"); output(many(timing),"timing")

