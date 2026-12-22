source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
# Fixed displacements in random directions. Keep original LSOA and SE coordinates.
# Include newly exposed homes originally 250-300m away as a second diagnostic.
set.seed(20261213)
entrants <- function(m) {
  sale <- m=="Sales"
  f <- if(sale)"house_site_spills" else "rental_site_spills"
  id <- if(sale)"house_id" else "rental_id"
  h <- if(sale)"house_price.parquet" else "zoopla/zoopla_rentals.parquet"
  pc <- if(sale)c("old_new","duration") else c("bedrooms","bathrooms")
  date <- if(sale)"date_of_transfer" else "rented_est"
  val <- if(sale)"price" else "listing_price"
  a <- as.data.table(as.data.frame(dplyr::collect(dplyr::filter(open_dataset(input("cross_section",tolower(m),f)), distance_m<=300))))
  setkeyv(a,NULL)
  setnames(a,id,"uid")
  a <- a[!uid%in%a[distance_m<=250,uid]]
  cols <- c(id,date,val,pc,"lsoa","property_type","postcode","latitude","longitude","qtr_id","easting","northing")
  d <- as.data.table(read_parquet(input(h),col_select=dplyr::all_of(cols)))
  setkeyv(d,NULL)
  setnames(d,c(id,date,val),c("uid","date","value"))
  d <- d[uid%in%a$uid & complete.cases(d[,c("lsoa","property_type","qtr_id",pc),with=FALSE]) & is.finite(log(value))]
  setorder(d,uid)
  d[,year:=2021+(qtr_id-1)%/%4]
  d[,`:=`(j=.I,dy=paste(sub(" [0-9]{3}[A-Z]$","",lsoa),year),cq=(qtr_id-1)%%4+1,
          n_days_in_window=as.numeric(as.Date(date)-as.Date("2021-01-01")),log_price=log(value))]
  for(v in c("property_type",pc)) if(is.character(d[[v]]))set(d,j=v,value=factor(d[[v]]))
  a <- a[d[,.(uid,j,easting,northing)],on="uid",nomatch=0L]
  cw <- as.data.table(read_parquet(input("matched_events_annual_data","site_group_crosswalk.parquet")))
  loc <- unique(cw[year%in%2021:2024 & !is.na(ngr) & is.finite(easting)&is.finite(northing)][order(-year)],by="site_id")
  a[loc,on="site_id",`:=`(de=i.easting-easting,dn=i.northing-northing)]
  a[,unknown:=annual_returns_absent|annual_returns_na|reported_positive_without_matched_events]
  stopifnot(all(a$distance_m>250),all(abs(sqrt(a$de^2+a$dn^2)-a$distance_m)<1e-5),!anyNA(a$unknown))
  list(d=d,a=a)
}
run_shift <- function(m) {
  d <- readRDS(cache(paste0("spatial_",m)))
  a <- readRDS(cache(paste0("spatial_links_",m)))
  k <- match(d$postcode,sort(unique(d$postcode)))
  stopifnot(!anyNA(k),identical(d$j,seq_len(nrow(d))))
  base <- a$distance_m<=250
  j <- a$j
  added <- entrants(m)
  u <- added$d
  v <- added$a
  ku <- match(u$postcode,sort(unique(u$postcode)))
  stopifnot(!anyNA(ku),!any(u$postcode%in%d$postcode))
  do_one <- function(offset,trial) {
    theta <- runif(max(k),0,2*pi)
    dx <- offset*cos(theta)[k[j]]
    dy <- offset*sin(theta)[k[j]]
    inc <- if(offset==0) base else (a$de-dx)^2+(a$dn-dy)^2<=250^2
    moved <- tabulate(j[inc!=base],nbins=nrow(d))>0L
    stopifnot(!any(moved & d$edge>offset+1e-8))
    # Aggregate only present sites, propagating NA whenever evidence fails.
    z <- a[inc,.(count=sum(spill_count),bad=any(unknown)),by=j]
    alive <- rep(FALSE,nrow(d))
    alive[z$j[!z$bad]] <- TRUE
    alt <- numeric(nrow(d))
    alt[z$j] <- z$count*7/d$n_days_in_window[z$j]
    alt[!alive] <- NA_real_
    if(offset==0) stopifnot(isTRUE(all.equal(alt,d$x)))
    fresh <- d[alive]
    fresh[,x:=alt[alive]]
    common <- fresh[known==TRUE]
    f <- stat(fit(fresh,m,7))
    g <- stat(fit(common,m,7))
    h <- stat(fit(d[alive & known],m,7))
    # Use a separate deterministic seed without changing the original-near draws.
    saved <- .Random.seed
    set.seed(71000+offset*100+trial)
    ph <- runif(max(ku),0,2*pi)
    assign(".Random.seed",saved,.GlobalEnv)
    take <- (v$de-offset*cos(ph)[ku[v$j]])^2+(v$dn-offset*sin(ph)[ku[v$j]])^2 <= 250^2
    add <- v[take,.(count=sum(spill_count),bad=any(unknown)),by=j][bad==FALSE]
    new <- u[add$j]
    new[,x:=add$count*7/n_days_in_window]
    use <- c("log_price","x","latitude","longitude","property_type","lsoa","dy","cq",
             if(m=="Sales") c("duration","old_new") else c("bedrooms","bathrooms"))
    full <- stat(fit(rbindlist(list(fresh[,..use],new[,..use])),m,7))
    data.table(market=m,offset,trial,known=sum(d$known),vulnerable=sum(d$known & d$edge<=offset),
         changed=sum(d$known & moved),lost=sum(d$known & !alive),gained=sum(!d$known & alive),
         rms=sqrt(mean((alt-d$x)^2,na.rm=TRUE)),n=f$n,b=f$b,se=f$se,
         common_n=g$n,common_shifted=g$b,common_original=h$b,
         new_from_outside=nrow(new),all_n=full$n,all_b=full$b,all_se=full$se)
  }
  many(c(list(do_one(0,0)),lapply(c(25,50),function(x) many(lapply(1:20,function(i)do_one(x,i))))))
}
shift <- many(lapply(markets,run_shift))
output(shift,"spatial_shift")
output(shift[,.(draws=.N,at_risk=mean(vulnerable/known),changed=mean(changed/known),
                 lost=mean(lost/known),regained=mean(gained),new_from_outside=mean(new_from_outside),
                 rms=mean(rms),common_original=mean(common_original),common_shifted=mean(common_shifted),
                 near_only=mean(b),all_b=mean(all_b),minimum=min(all_b),maximum=max(all_b)),by=.(market,offset)],
       "spatial_shift_summary")
