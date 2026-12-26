source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
# Separate property set, same observation process. Diagnostic negative
# control: a distant-market price index cannot be a local spill outcome
# conditional on time if there is no aggregate response or spatial interference.
# Its projection WITHOUT time controls measures potential calendar contamination.
far_index <- function(m) {
 sale <- m=="Sales"
 k <- if(sale)"house_id" else "rental_id"
 family <- if(sale)"prior_to_sale" else "prior_to_rental"
 y <- if(sale)"price" else "listing_price"
 p <- open_dataset(input("analysis_datasets","cross_section",tolower(m),family,"radius=1000")) |>
    dplyr::filter(n_spill_sites==0) |> dplyr::select(dplyr::all_of(c(k,y))) |> dplyr::collect() |> as.data.frame() |> as.data.table()
 path <- if(sale)"transactions/sales.parquet" else "transactions/rentals.parquet"
 cols <- c(k,"lsoa","easting","northing","qtr_id","property_type","country",
            if(sale)c("old_new","duration") else c("bedrooms","bathrooms"))
 u <- as.data.table(read_parquet(input(path),col_select=dplyr::all_of(cols)))
 setkeyv(p,NULL)
 setkeyv(u,NULL)
 j <- match(p[[k]],u[[k]])
 stopifnot(!anyNA(j), !anyDuplicated(j))
 z <- u[j]
 stopifnot(identical(z[[k]],p[[k]]),nrow(z)==nrow(p))
 set(z,j=y,value=p[[y]])
 z <- z[complete.cases(z)&get(y)>0&country=="England"]
 z[, `:=`(yq=qtr_id,log_price=log(get(y)),year=2021+(qtr_id-1)%/%4,
    lad=sub(" [0-9]{3}[A-Z]$","",lsoa))]
 z[,dy:=paste(lad,year)]
 g <- fit(z,m,5,rhs="1",v="iid")
 common <- fixef(g)$yq
 # Normalisation relative to Q1 has no effect on a slope with LSOA FE
 index <- data.table(yq=as.numeric(names(common)),log_index=as.numeric(common-common["1"]),
                     market=m,remote_n=nobs(g))
 output(index,paste0("index",m))
 index
}
out <- list(); aux <- list()
for(m in markets){
 d <- read_market(m)
 idx <- far_index(m)
 d[,benchmark:=idx$log_index[match(yq,idx$yq)]]
 stopifnot(!anyNA(d$benchmark))
 d[,adj:=log_price-benchmark]
 d[,opposite:=if(m=="Sales")as.numeric(property_type=="D") else as.numeric(property_type=="F")]
 if(m=="Sales") d[,excluded:=as.numeric(ppd_category=="B")] else d[,excluded:=as.numeric(is.na(rented))]
 for(s in 1:7) {
   f <- fit(d,m,s,out="adj")
   q <- ref("baseline")[market==m & spec==s]
   proj <- stat(fit(d,m,s,out="benchmark",v="iid"))
   stopifnot(abs(proj$b+coef(f)[["x"]]-q$b)<1e-7)
   out[[paste(m,s)]] <- cbind(data.table(market=m,spec=s,price_loading=proj$b,original=q$b),stat(f))
   for(test in c("excluded","opposite")) {
      rhs <- if(test=="excluded") "x" else if(m=="Sales") "x + old_new + duration" else "x + bedrooms + bathrooms"
      a <- fit(d,m,s,out=test,rhs=rhs,pc=test=="excluded")
      aux[[paste(m,s,test)]] <- cbind(data.table(market=m,spec=s,outcome=test),stat(a))
   }
 }
}
output(many(out),"benchmark");output(many(aux),"negative")

