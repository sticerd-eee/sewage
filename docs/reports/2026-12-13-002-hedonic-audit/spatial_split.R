source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
# Residualise on successively finer location-by-site-set cells on M7's sample.
# Transacted homes are different within these cells. The exposure can move only with date.
audit <- function(m) {
  eligible <- readRDS(cache(paste0("spatial_",m)))[known==TRUE]
  d <- eligible[obs(fit(eligible,m,7))]
  d[,lset:=paste(lsoa,sites)]
  d[,lpc:=paste(lsoa,postcode)]
  stopifnot(d[,all(uniqueN(lset)==1),by=lpc][,all(V1)])
  decomp <- many(lapply(c(1L,5L,7L),function(s) {
    rx <- partial(d,m,s,"x")
    ry <- partial(d,m,s,"log_price")
    q <- sum(rx^2)
    a <- partial(d,m,s,"x",fe=sub("lsoa","lset",fixed[s]))
    p <- partial(d,m,s,"x",fe=sub("lsoa","lpc",fixed[s]))
    components <- cbind(within_postcode=p,within_set_extra=a-p,across_sets=rx-a)
    ss <- colSums(components^2)
    num <- drop(crossprod(components,ry))
    contribution <- num/q
    b <- coef(fit(d,m,s))["x"]
    stopifnot(abs(sum(ss)/q-1)<1e-6,max(abs(crossprod(components)-diag(ss)))/q<1e-6,
              abs(sum(contribution)-b)<1e-7)
    data.table(market=m,n=nrow(d),spec=s,component=colnames(components),
               b=b,share_ss=ss/q,slope=num/ss,contribution=contribution)
  }))
  # Freeze eligibility ex post at the last calendar year observed in this market.
  # Use annual evidence to select locations, maintaining the historical transaction rate.
  cw <- as.data.table(read_parquet(input("spills","matched_events","site_group_crosswalk.parquet")))
  valid <- cw[year%in%2021:max(eligible$year),.(ok=all(annual_status=="reported_zero" |
                  (annual_status=="reported_positive" & matched_event_count>0))),by=site_id]
  p <- readRDS(cache(paste0("pairs",m)))
  setkeyv(p,NULL)
  p[,ok:=valid$ok[match(site_id,valid$site_id)]]
  stopifnot(!anyNA(p$ok))
  final <- p[,.(stable=all(ok)),by=id]
  d0 <- readRDS(cache(paste0("spatial_",m)))
  d0[,stable:=final$stable[match(id,final$id)]]
  stopifnot(!anyNA(d0$stable),all(d0$known[d0$stable]))
  frozen <- many(lapply(c(1L,5L,7L),function(s) {
    f <- fit(d0[stable==TRUE],m,s)
    cbind(data.table(market=m,spec=s,eligible=sum(d0$stable),original=sum(d0$known),
                     stable_2021=sum(d0$stable & d0$year==2021),original_2021=sum(d0$known & d0$year==2021)),
          stat(f))
  }))
  list(split=decomp,frozen=frozen)
}
a <- lapply(markets,audit)
for(key in c("split","frozen"))output(many(lapply(a,"[[",key)),paste0("spatial_",key))

# Control completeness matters for rental listings. Keep functional form identical
# across complete and additional rows by centring at complete-case medians.
p <- as.data.table(as.data.frame(dplyr::collect(dplyr::filter(open_dataset(input("analysis_datasets","cross_section","rentals","prior_to_rental","radius=250")),n_spill_sites>0))))
setkeyv(p,NULL)
vars <- c("rental_id","latitude","longitude","property_type","bedrooms","bathrooms","lsoa","qtr_id","rented")
z <- as.data.table(read_parquet(input("transactions","rentals.parquet"),col_select=dplyr::all_of(vars)))
setkeyv(z,NULL)
d <- z[p,on="rental_id"]
d[,`:=`(known=is.finite(spill_count_weekly_avg)&is.finite(spill_hrs_weekly_avg),x=spill_count_weekly_avg,
        year=2021L+(qtr_id-1L)%/%4L,cq=1+(qtr_id-1L)%%4L,yq=qtr_id,
        log_price=log(listing_price),no_beds=as.integer(is.na(bedrooms)),no_baths=as.integer(is.na(bathrooms)),
        no_type=as.integer(is.na(property_type)),no_lsoa=as.integer(is.na(lsoa)))]
d[,dy:=paste(sub(" [0-9]{3}[A-Z]$","",lsoa),year)]
d[,pcok:=!is.na(qtr_id)&!is.na(lsoa)&is.finite(log_price)&no_beds+no_baths+no_type==0]
output(d[,.(total=.N,n=sum(known),price=median(listing_price),fallback=mean(is.na(rented)),
            sites=mean(n_spill_sites),mean_x=mean(x,na.rm=TRUE)),
         keyby=.(pcok,no_beds,no_baths,no_type,no_lsoa)],"spatial_listing_loss")
d <- d[known & !is.na(lsoa)&!is.na(qtr_id)&is.finite(log_price)]
stopifnot(sum(d$pcok)==nrow(read_market("Rentals")))
d[is.na(property_type),property_type:="missing"]
d[is.na(bedrooms),bedrooms:=median(d$bedrooms,na.rm=TRUE)]
d[is.na(bathrooms),bathrooms:=median(d$bathrooms,na.rm=TRUE)]
d[,property_type:=factor(property_type)]
results <- many(lapply(c(1L,5L,7L),function(s) {
  one <- function(group,a,pc=TRUE,add=NULL) {
    cbind(data.table(market="Rentals",spec=s,design=group),
          stat(fit(a,"Rentals",s,pc=pc,add=add)))
  }
  z <- many(list(one("reference",d[pcok==TRUE]),one("complete, no property controls",d[pcok==TRUE],FALSE),
                 one("all, no property controls",d,FALSE),
                 one("all, missing indicators",d,TRUE,"no_beds+no_baths")))
  stopifnot(abs(z$b[1]-ref("baseline")[market=="Rentals"&spec==s,b])<1e-7)
  z
}))
output(results,"spatial_listing_models")
