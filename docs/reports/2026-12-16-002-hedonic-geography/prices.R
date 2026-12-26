source(here::here("docs","reports","2026-12-16-002-hedonic-geography","base.R"))
# Estimate a pre-sample neighbourhood price index, excluding the focal coordinate.
Rcpp::cppFunction('
NumericMatrix nearby_prices(NumericVector east, NumericVector north, NumericVector val, IntegerVector count,
                      NumericVector x, NumericVector y) {
  std::unordered_map<int,std::vector<int> > buckets;
  for (int j=0;j<east.size();++j)
    buckets[int(east[j]/500)*10000+int(north[j]/500)].push_back(j);
  NumericMatrix ans(x.size(),4);
  for (int i=0;i<x.size();++i) {
    int key=int(x[i]/500)*10000+int(y[i]/500);
    for (int a=-1;a<=1;a++) for (int b=-1;b<=1;b++){
      auto hit=buckets.find(key+10000*a+b);
      if (hit==buckets.end()) continue;
      for (auto j:hit->second) {
        double dx=x[i]-east[j],dy=y[i]-north[j],ds=dx*dx+dy*dy;
        if (ds<=0 || ds>250000) continue;
        ans(i,2)+=val[j]; ans(i,3)+=count[j];
        if (ds<=62500) { ans(i,0)+=val[j]; ans(i,1)+=count[j]; }
      }
    }
  }
  return ans;
}',includes='#include <unordered_map>')
make_index <- function(){
  d <- open_dataset(input("transactions", "sales_long_run.parquet")) |>
    dplyr::filter(qtr_id>=-23,qtr_id<=-4,ppd_category=="A",price>0) |>
    dplyr::select(price,qtr_id,property_type,old_new,duration,easting,northing) |>
    dplyr::collect() |> as.data.frame() |> as.data.table() |> na.omit()
  message("Historic sales ",nrow(d))
  d[,v:=resid(feols(log(price)~property_type+old_new+duration|qtr_id,data=d,fixef.rm="none"))]
  h <- d[,.(val=sum(v),count=.N),by=.(easting,northing)]
  x <- unique(rbindlist(lapply(radii,function(r)rbindlist(lapply(markets,function(m)
    readRDS(keyfile(m,r))[,.(easting,northing)])))))
  z <- nearby_prices(h$easting,h$northing,h$val,h$count,x$easting,x$northing)
  for(i in seq(1,nrow(x),length.out=5)){
    i <- as.integer(i)
    dist2 <- (h$easting-x$easting[i])^2+(h$northing-x$northing[i])^2
    stopifnot(sum(h$count[dist2>0 & dist2<=62500])==z[i,2],sum(h$count[dist2>0 & dist2<=250000])==z[i,4])
  }
  x[,a250:=ifelse(z[,2]>=10,z[,1]/z[,2],NA_real_)]
  x[,a500:=ifelse(z[,4]>=10,z[,3]/z[,4],NA_real_)]
  x
}
index <- make_index()
one <- function(m,r){
  index[,covered:=TRUE]
  d <- index[readRDS(keyfile(m,r)),on=.(easting,northing)]
  stopifnot(all(d$covered))
  res <- list()
  for(h in c("a250","a500")){
    message(Sys.time()," ",m," ",r," ",h)
    z <- keep_common(d[is.finite(get(h))],m)
    for(g in places)for(t in clocks){
      fe <- spec(g,t)
      rx <- resid(fit_scale(z,m,fe,"x","1"))
      ry <- resid(fit_scale(z,m,fe,h,"1"))
      ss <- sum(rx^2)
      b <- sum(rx*z$log_price)/ss
      ra <- rx-sum(rx*ry)/sum(ry^2)*ry
      res[[paste(h,g,t)]] <- data.table(market=m,radius=r,place=g,clock=t,index=h,n=nrow(z),available=nrow(d),
        pre_sd=sd(ry),pre_slope=sum(rx*ry)/ss,pre_cor=cor(rx,ry),base=b,adjusted=sum(ra*z$log_price)/sum(ra^2))
    }
  }
  rbindlist(res)
}
for(r in radii)write_result(rbindlist(lapply(rev(markets),one,r=r)),paste0("prices",r))
