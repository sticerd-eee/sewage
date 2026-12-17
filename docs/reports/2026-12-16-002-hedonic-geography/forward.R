source(here::here("docs","reports","2026-12-16-002-hedonic-geography","base.R"))
one <- function(m,r) {
  d <- readRDS(keyfile(m,r))
  res <- list()
  for(case in 1:3){
    yr <- c(2023,2024,2024)[case]
    start <- if(case==3)2022 else 2021
    message(Sys.time()," ",m," ",r," ",yr)
    d[,future:=get(paste0("future",yr))]
    z <- keep_common(d[year>=start & year<yr & is.finite(future)],m)
    for(t in clocks)for(g in places){
      f <- spec(g,t)
      rx <- resid(fit_scale(z,m,f,"x","1"))
      ry <- resid(fit_scale(z,m,f,"future","1"))
      ss <- sum(rx^2)
      slope <- sum(rx*ry)/ss
      res[[paste(case,t,g)]] <- data.table(market=m,radius=r,place=g,clock=t,forecast=yr,start=start,n=nrow(z),
         available=d[year>=start & year<yr,.N],slope=slope,correlation=cor(rx,ry),signal=ss*slope^2)
    }
  }
  rbindlist(res)
}
for(r in radii)write_result(rbindlist(lapply(rev(markets),one,r=r)),paste0("forward",r))
