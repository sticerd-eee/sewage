source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
dir.create(file.path(root,"cache"),showWarnings=FALSE)
dir.create(file.path(root,"results"),showWarnings=FALSE)
prepare <- function(m) {
 sale <- m=="Sales"
 family <- if(sale)"prior_to_sale" else "prior_to_rental"
 site <- paste0(family,"_site_group_pairs")
 k <- if(sale)"house_id" else "rental_id"
 price_col <- if(sale)"price" else "listing_price"
 when <- if(sale)"date_of_transfer" else "rented_est"
 property <- if(sale)"transactions/sales.parquet" else "transactions/rentals.parquet"
 specifics <- if(sale)c("old_new","duration","ppd_category","record_status") else
   c("bedrooms","bathrooms","listing_created","rented","latest_to_rent","receptions","epc_energy_efficiency")
 read_radius <- function(f) {
   a <- as.data.table(as.data.frame(dplyr::collect(open_dataset(input("analysis_datasets","cross_section",tolower(m),f,"radius=250")))))
   setkeyv(a,NULL)
   setnames(a,k,"id"); setkey(a,id); a
 }
 p <- read_radius(site)
 stopifnot(!anyDuplicated(p,by=c("id","site_id")))
 saveRDS(p,cache(paste0("pairs",m)),compress=FALSE)
 d <- read_radius(family)
 nr <- nrow(d)
 d <- d[n_spill_sites>0]
 stopifnot(nrow(d)==uniqueN(p$id),all(d$id%in%p$id))
 cols <- c(k,price_col,when,"postcode","property_type","qtr_id","month_id","lsoa","msoa",
           "latitude","longitude","easting","northing","country","region","quality",specifics)
 u <- as.data.table(read_parquet(input(property),col_select=dplyr::all_of(cols)))
 trans <- nrow(u)
 setnames(u,c(k,price_col),c("id","source_price"))
 stopifnot(!anyDuplicated(u$id),!anyDuplicated(d$id))
 u <- u[id%in%d$id]
 setkeyv(u,NULL)
 z <- u[d,on="id"]
 stopifnot(nrow(z)==nrow(d),identical(z$id,d$id))
 stopifnot(all(z$source_price==z[[price_col]]))
 z[, `:=`(date=as.Date(get(when)),price=as.numeric(source_price),x=spill_count_weekly_avg,
   hours=spill_hrs_weekly_avg,lad=sub(" [0-9]{3}[A-Z]$","",lsoa),
   year=2021L+(qtr_id-1L)%/%4L,trend=(qtr_id-1L)/4,yq=qtr_id,ym=month_id,
   cq=(qtr_id-1L)%%4L+1L,cm=(month_id-1L)%%12L+1L)]
 z[,dy:=paste(lad,year)]
 z[,log_price:=log(price)]
 stopifnot(all(z$date-as.Date("2021-01-01")==z$n_days_in_window),min(z$n_days_in_window)>=30,
    all(z$year==as.integer(format(z$date,"%Y"))),all(z$cm==as.integer(format(z$date,"%m"))),
    all(z$cq==(z$cm-1)%/%3+1),all.equal(z$x,z$spill_count*7/z$n_days_in_window)==TRUE)
 z <- z[is.finite(log_price)&complete.cases(z[,c("lsoa","property_type","qtr_id",specifics[1:2]),with=FALSE])]
 for (col in c("property_type",specifics[1:2])) if(is.character(z[[col]])) set(z,j=col,value=factor(z[[col]]))
 saveRDS(z,cache(m),compress=FALSE)
 print(z[,.(market=m,total=trans,prior=nr,near=nrow(d),controls=.N,known=sum(is.finite(x)&is.finite(hours)),
        days_min=min(n_days_in_window),days_max=max(n_days_in_window),missing=sum(!is.finite(x)),zero=sum(x==0,na.rm=TRUE))])
}
output(many(lapply(markets,prepare)),"flow")
capture.output(sessionInfo(),file=file.path(root,"session.txt"))
