source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","common.R"))
fr <- fread(file.path(root,"cache","flood.csv"))
fr[,pc:=gsub(" ","",Postcode)]
stopifnot(!anyDuplicated(fr$pc),nrow(fr)>1400000)
print(fr[, .N,by=GWTR_RISK])
prepare <- function(m){
 sale <- m=="Sales"
 k <- if(sale) "house_id" else "rental_id"
 pc <- if(sale)c("old_new","duration") else c("bedrooms","bathrooms")
 family <- if(sale)"prior_to_sale" else "prior_to_rental"
 f <- paste0(family,"_site_group_pairs")
 cols <- c(k,"postcode","easting","northing","latitude","longitude","property_type","qtr_id","lsoa","msoa","country",pc)
 d <- as.data.table(read_parquet(input(if(sale)"transactions/sales.parquet" else "transactions/rentals.parquet"),col_select=dplyr::all_of(cols)))
 setnames(d,k,"id")
 d <- d[complete.cases(d[,c("lsoa","property_type","qtr_id",pc),with=FALSE])]
 for(j in c("property_type",pc)) if(is.character(d[[j]]))set(d,j=j,value=factor(d[[j]]))
 d[,pc:=gsub(" ","",toupper(postcode))]
 d[,postcode:=NULL]
 coords <- list()
 for(rad in c(250L,500L,1000L)){
  read <- function(folder, fields){
   a <- as.data.table(as.data.frame(dplyr::collect(dplyr::select(open_dataset(input("analysis_datasets","cross_section",tolower(m),folder,paste0("radius=",rad))),dplyr::all_of(c(k,fields))))))
   setkeyv(a,NULL);setnames(a,k,"id");a
  }
  outcome <- if(sale)"price" else "listing_price"
  a <- read(family,c(outcome,"n_spill_sites","min_distance","spill_count_weekly_avg","spill_hrs_weekly_avg"))
  z <- d[a[n_spill_sites>0 & is.finite(spill_count_weekly_avg)&is.finite(spill_hrs_weekly_avg)],on="id",nomatch=0L]
  stopifnot(!anyDuplicated(z$id))
  z[, `:=`(log_price=log(get(outcome)),x=spill_count_weekly_avg,year=2021L+(qtr_id-1L)%/%4L,
           trend=(qtr_id-1L)/4,yq=qtr_id,cq=(qtr_id-1L)%%4L+1L)]
  z[,dy:=paste(sub(" [0-9]{3}[A-Z]$","",lsoa),year)]
  z[fr,on="pc",`:=`(high=i.HIGH_CNT,med=i.MED_CNT,low=i.LOW_CNT,gw=i.GWTR_RISK)]
  print(z[,.(n=.N,flood=sum(!is.na(high)),high=sum(high>0,na.rm=TRUE)),by=country])
  p <- read(f,c("site_id","distance_m","spill_count_weekly_avg"))
  p[,j:=match(id,z$id)]
  p <- p[!is.na(j)]
  stopifnot(!anyDuplicated(p,by=c("j","site_id")),all(p$distance_m>0),all(p$distance_m<=rad))
  p[, `:=`(w=100/distance_m,ex=2^(-distance_m/100),wf=100/pmax(distance_m,10),r=spill_count_weekly_avg)]
  a <- p[,.(rate=sum(r),nsite=.N,idw=sum(w*r),matched=sum(w),expw=sum(ex*r),sumexp=sum(ex),
            floor10=sum(wf*r),sumfloor=sum(wf),near=site_id[which.min(distance_m)],dist=min(distance_m)),keyby=j]
  stopifnot(identical(a$j,seq_len(nrow(z))),max(abs(a$rate-z$x))<1e-8,all(a$nsite==z$n_spill_sites),all(abs(a$dist-z$min_distance)<1e-6))
  for(h in c(50,100,250,500,1000))if(rad>=h){
   v <- p[distance_m<=h & distance_m>switch(as.character(h),"50"=0,"100"=50,"250"=100,"500"=250,"1000"=500),.(rate=sum(r),n=.N),by=j]
   a[,paste0("r",h):=0];a[,paste0("n",h):=0L]
   set(a,i=v$j,j=paste0("r",h),value=v$rate);set(a,i=v$j,j=paste0("n",h),value=v$n)
  }
  z <- cbind(z,a[,!"j"])
  stopifnot(all(is.finite(z$log_price)))
  saveRDS(z,cache(paste0(m,rad)),compress=FALSE)
  coords[[as.character(rad)]] <- unique(z[,.(easting,northing)])
  rm(p,z,a);gc()
 }
 unique(rbindlist(coords))
}
coords <- unique(rbindlist(lapply(markets,prepare)))
stopifnot(!anyNA(coords))
write_parquet(coords,file.path(root,"cache","coords.parquet"))
print(nrow(coords))
