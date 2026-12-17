source(here::here("docs","reports","2026-12-16-002-hedonic-geography","support.R"))
restricted <- function(m,r){
  d <- keep_common(readRDS(keyfile(m,r)),m)
  d[,cell:=.GRP,by=.(lsoa,yq,property_type)]
  gap <- gaps(d)
  res <- list()
  for(k in c(.1,.25)){
    z <- keep_common(d[gap>=k],m)
    message(Sys.time()," ",m," ",r," ",k)
    for(g in places)for(t in clocks){
      fe <- spec(g,t)
      fit <- fit_scale(z,m,fe,v=conley(1))
      res[[paste(k,g,t)]] <- data.table(market=m,radius=r,place=g,clock=t,gap=k,n=nrow(z),
        coef=unname(coef(fit)[1]),se=unname(se(fit)[1]))
    }
  }
  rbindlist(res)
}
for(r in radii)write_result(rbindlist(lapply(rev(markets),restricted,r=r)),paste0("restricted",r))
