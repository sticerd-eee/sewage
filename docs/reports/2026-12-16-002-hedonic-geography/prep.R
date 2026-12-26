source(here::here("docs","reports","2026-12-16-002-hedonic-geography","base.R"))
annual <- readRDS(here("docs","reports","2026-12-13-002-hedonic-audit","cache","reliability_annual.rds"))
stopifnot(!anyDuplicated(annual,by=c("site_id","year")),all(annual[ok==TRUE,is.finite(rate)]))
ids_for <- function(ids,m,id) {
  map <- open_dataset(input("analysis_datasets","repeat_transactions",paste0(tolower(m),"_repeat_mapping.parquet"))) |>
    dplyr::select(dplyr::all_of(c(id,"repeat_id"))) |>
    dplyr::filter(.data[[id]] %in% ids) |> dplyr::collect()
  stopifnot(!anyDuplicated(map[[id]]),!anyNA(map$repeat_id))
  ref <- map$repeat_id[match(ids,map[[id]])]
  # Unique transaction fallback when a home is absent from the repeated file.
  u <- match(ref,unique(ref))
  u[is.na(ref)] <- length(u)+which(is.na(ref))
  u
}
one <- function(m,r) {
  message(Sys.time()," ",m," ",r)
  id <- if(m=="Sales") "house_id" else "rental_id"
  family <- if(m=="Sales") "prior_to_sale_site_group_pairs" else "prior_to_rental_site_group_pairs"
  keep <- c("id","yq","dy","cq","year","msoa","lsoa","x","log_price","easting","northing",
            "latitude","longitude","nsite","property_type",if(m=="Sales") c("old_new","duration") else c("bedrooms","bathrooms"))
  d <- readRDS(cache(paste0(m,r)))[,..keep]
  d[,district:=sub(" [0-9]{3}[A-Z]$","",lsoa)]
  d[,home:=ids_for(id,m,if(m=="Sales") "house_id" else "rental_id")]
  stopifnot(!anyNA(d),!anyDuplicated(d$id))
  p <- open_dataset(input("analysis_datasets","cross_section",tolower(m),family,paste0("radius=",r))) |>
    dplyr::select(dplyr::all_of(c(id,"site_id"))) |> dplyr::collect() |> as.data.frame() |> as.data.table()
  p <- data.table(j=match(p[[id]],d$id),site_id=p$site_id)[!is.na(j)]
  setorder(p,j,site_id)
  stopifnot(!anyDuplicated(p,by=c("j","site_id")),all(tabulate(p$j,nrow(d))==d$nsite))
  for(yr in 2023:2024){
    a <- annual[year==yr & ok==TRUE]
    p[,v:=a$rate[match(site_id,a$site_id)]]
    by_site <- p[,.(rate=sum(v)),by=j]
    stopifnot(identical(by_site$j,seq_len(nrow(d))))
    set(d,j=paste0("future",yr),value=by_site$rate)
  }
  p[,pos:=rowid(j)]
  site_key <- rep("",nrow(d))
  for(k in seq_len(max(p$pos))){
    b <- p[pos==k]
    site_key[b$j] <- paste(site_key[b$j],b$site_id,sep="/")
  }
  d[,sites:=match(site_key,unique(site_key))]
  saveRDS(d,keyfile(m,r),compress=FALSE)
}
for(r in radii) for(m in rev(markets)) {
  one(m,r)
  gc()
}
