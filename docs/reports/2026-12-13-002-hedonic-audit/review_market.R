# Independent portability check of the disjoint-market calendar index.
# Fit national and regional time indices by within-LSOA normal equations.
root <- here::here("docs","reports","2026-12-13-002-hedonic-audit")
result <- function(n) file.path(root,"results",paste0(n,".csv"))
within_lsoa <- function(y,g){
  id <- match(g,unique(g))
  mu <- rowsum(y,id,reorder=FALSE)/tabulate(id)
  y-mu[id,,drop=FALSE]
}
controls <- function(d,m){
  if(m=="Sales") model.matrix(~property_type+old_new+duration,d)[,-1,drop=FALSE] else
                  model.matrix(~property_type+bedrooms+bathrooms,d)[,-1,drop=FALSE]
}
index <- function(m){
 sale <- m=="Sales"
 k <- if(sale)"house_id" else "rental_id"
 family <- if(sale)"prior_to_sale" else "prior_to_rental"
 y <- if(sale)"price" else "listing_price"
 p <- arrow::open_dataset(here::here("data","processed","analysis_datasets","cross_section",tolower(m),family,"radius=1000")) |>
    dplyr::filter(n_spill_sites==0) |> dplyr::select(dplyr::all_of(c(k,y))) |> dplyr::collect() |> as.data.frame()
 path <- if(sale)"transactions/sales.parquet" else "transactions/rentals.parquet"
 cols <- c(k,"lsoa","easting","northing","qtr_id","property_type","country","region",
            if(sale)c("old_new","duration","ppd_category") else c("bedrooms","bathrooms","rented"))
 u <- as.data.frame(arrow::read_parquet(here::here("data","processed",path),col_select=dplyr::all_of(cols)))
 pos <- match(p[[k]],u[[k]])
 stopifnot(!anyNA(pos),!anyDuplicated(pos))
 z <- u[pos,setdiff(names(u),k)]
 z$log_y <- log(p[[y]])
 z <- z[complete.cases(z[,setdiff(names(z),c("rented","region","ppd_category"))]) & is.finite(z$log_y) & z$country=="England",]
 ref <- read.csv(result(paste0("index",m)))
 # Include one-off LSOAs. Their demeaned data are zero.
 print(c(nrow(p),nrow(z),sum(duplicated(z$lsoa)|duplicated(z$lsoa,fromLast=TRUE)),ref$remote_n[1L],sum(is.na(z$region))))
 stopifnot(sum(duplicated(z$lsoa)|duplicated(z$lsoa,fromLast=TRUE))==ref$remote_n[1L])
 estimate <- function(w){
   C <- controls(w,m)
   Q <- model.matrix(~factor(qtr_id),w)[,-1,drop=FALSE]
   X <- within_lsoa(cbind(C,Q,w$log_y),w$lsoa)
   # Cross-products are sufficient statistics and combine across regions
   # as long as LSOAs are nested in regions.
   crossprod(X)
 }
 fit_index <- function(a){
   n <- nrow(a)
   g <- solve(a[-n,-n],a[-n,n])
   unname(c(0,tail(g,nrow(ref)-1L)))
 }
 by_region <- lapply(split(seq_len(nrow(z)),z$region),function(i)estimate(z[i,]))
 national <- fit_index(Reduce("+",by_region))
 stopifnot(max(abs(national-ref$log_index))<1e-6)
 regional <- lapply(by_region,fit_index)
 comparison <- if(sale)z[z$ppd_category=="A",] else z[!is.na(z$rented),]
 restricted <- fit_index(estimate(comparison))
 d <- as.data.frame(readRDS(file.path(root,"cache",paste0(m,".rds"))))
 d <- subset(d,is.finite(spill_count)&is.finite(spill_hrs)&country=="England")
 d <- d[duplicated(d$lsoa)|duplicated(d$lsoa,fromLast=TRUE),]
 d$regional <- vapply(seq_len(nrow(d)),function(i)regional[[d$region[i]]][d$qtr_id[i]],0.)
 M <- within_lsoa(cbind(x=7*d$spill_count/d$n_days_in_window,y=log(d$source_price),
                  national=national[d$qtr_id],regional=d$regional,restricted=restricted[d$qtr_id],
                  controls(d,m)),d$lsoa)
 r <- qr.resid(qr(M[,-(1:5)]),M[,1:5])
 beta <- sum(r[,1]*r[,2])/sum(r[,1]^2)
 do.call(rbind,lapply(3:5,function(j){
   cindex <- sum(r[,1]*r[,j])/sum(r[,1]^2)
   unrestricted <- qr.coef(qr(r[,c(1,j)]),r[,2])
   data.frame(market=m,index=colnames(r)[j],near_n=nrow(d),far_n=if(j==5)nrow(comparison)else nrow(z),
     original=beta,index_slope=cindex,unit_adjusted=beta-cindex,
     half_loading=beta-.5*cindex,loading=unrestricted[2],free_adjusted=unrestricted[1],
     residual_gap=unrestricted[1]-(beta-unrestricted[2]*cindex))
 }))
}
tab <- do.call(rbind,lapply(c("Sales","Rentals"),index))
print(tab)
stopifnot(max(abs(tab$residual_gap))<1e-7)
write.csv(tab,result("review_market"),row.names=FALSE)
