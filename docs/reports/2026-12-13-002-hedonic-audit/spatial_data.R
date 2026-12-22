source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
geo <- readRDS(cache("spatial_geo"))
cw <- as.data.table(read_parquet(input("matched_events_annual_data","site_group_crosswalk.parquet")))
loc <- cw[year%in%2021:2024 & !is.na(ngr) & is.finite(easting)&is.finite(northing)][order(-year)]
loc <- unique(loc,by="site_id")[,.(site_id,e=easting,n=northing,water_company)]
uptime <- as.data.table(read_parquet(input("unique_spill_sites.parquet")))
u <- melt(uptime,id.vars=c("site_id","water_company"),measure.vars=paste0("edm_operation_percent_",2021:2024))
u[,year:=as.integer(sub(".*_","",variable))]
u[,scale_by:=if(median(value,na.rm=TRUE)>1) 100 else 1,by=.(water_company,year)]
u[,fraction:=value/scale_by]
output(u[,.(members=.N,median_value=median(value,na.rm=TRUE),divisor=first(scale_by),
             unknown=sum(is.na(fraction)),outside=sum(fraction>1|fraction<0,na.rm=TRUE)),
         keyby=.(water_company,year)],"spatial_operation")
u[,pass:=is.finite(fraction)&fraction>=.90&fraction<=1]
up <- u[,.(pass=all(pass)),keyby=.(site_id,year)]
up[,prior_pass:=cummin(pass)==1L,by=site_id]
make <- function(m) {
  d <- readRDS(cache(m))
  d[,`:=`(known=is.finite(x)&is.finite(hours),j=.I,flat=as.numeric(property_type=="F"),
            last_yr=as.integer(format(date-1,"%Y")))]
  d[geo,on=.(easting,northing),`:=`(river=i.river,coast=i.coast,river_june=i.river_june)]
  idname <- if(m=="Sales") "house_id" else "rental_id"
  f <- if(m=="Sales")"house_site_spills" else "rental_site_spills"
  a <- as.data.table(as.data.frame(dplyr::collect(dplyr::filter(open_dataset(input("cross_section",tolower(m),f)), distance_m<=300))))
  # Fragments can arrive in non-key order despite inherited sorted metadata.
  setkeyv(a,NULL)
  setkeyv(d,NULL)
  setnames(a,idname,"id")
  a <- a[d[,.(id,j,last_yr,easting,northing)],on="id",nomatch=0L]
  a[loc,on="site_id",`:=`(de=i.e-easting,dn=i.n-northing,company=i.water_company)]
  stopifnot(!anyDuplicated(a,by=c("id","site_id")),all(abs(sqrt(a$de^2+a$dn^2)-a$distance_m)<1e-5))
  a[up,on=.(site_id, last_yr=year),good:=i.prior_pass]
  a[,unknown:=annual_returns_absent|annual_returns_na|reported_positive_without_matched_events]
  stopifnot(!anyNA(a$unknown),!anyNA(a$good))
  setorder(a,j,distance_m,site_id)
  p <- a[distance_m<=250]
  z <- p[,.(set=paste(sort.int(site_id),collapse="."), nearest=first(company),
            num=.N,missing=any(unknown),absent=any(annual_returns_absent),blank=any(annual_returns_na),
            no_match=any(reported_positive_without_matched_events),good90=all(good),
            count=sum(spill_count)),by=j]
  stopifnot(identical(z$j,d$j),all(z$num==d$n_spill_sites),all(z$missing==!d$known),
            all(z$count[d$known]==d$spill_count[d$known]))
  d <- cbind(d,z[,.(sites=set,company=nearest,good90,absent,blank,no_match)])
  d[,edge:=a[,min(abs(distance_m-250)),by=j]$V1]
  stopifnot(!anyNA(d$edge),!anyNA(d$coast),!anyNA(d$river))
  d[, `:=`(tide=as.numeric(coast<=1000),bank=as.numeric(river<=100),
          multi=as.numeric(n_spill_sites>1),river_band=cut(river,c(0,50,100,250,500,1000,Inf),include.lowest=TRUE),
          alt_band=cut(river_june,c(0,50,100,250,500,1000,Inf),include.lowest=TRUE),
          cso_band=cut(min_distance,seq(0,250,50),include.lowest=TRUE),
          coast_band=cut(coast,c(0,100,250,500,1000,5000,Inf),include.lowest=TRUE),
          site_band=factor(pmin(n_spill_sites,3L)))]
  d[,cells:=interaction(river_band,cso_band,drop=TRUE)]
  d[,local_year:=paste(lsoa,year)]
  if(m=="Sales") d[, `:=`(catB=as.numeric(ppd_category=="B"),newbuild=as.numeric(old_new=="Y"),
                            lease=as.numeric(duration=="L"))] else d[,fallback:=as.numeric(is.na(rented))]
  saveRDS(d,cache(paste0("spatial_",m)),compress=FALSE)
  saveRDS(a[,.(j,site_id,de,dn,distance_m,spill_count,unknown)],cache(paste0("spatial_links_",m)),compress=FALSE)
  print(d[,.(near=.N,known=sum(known),good=sum(known&good90),any_missing=sum(!known),
             error=sum(!is.finite(river)),rivers_diff=sum(abs(river-river_june)>50))])
}
invisible(lapply(markets,make))
