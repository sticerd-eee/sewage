source(here::here("docs","reports","2026-12-16-002-hedonic-geography","base.R"))
one <- function(m){
  d <- lapply(radii,function(r)readRDS(keyfile(m,r)))
  ids <- Reduce(intersect,lapply(d,function(x)x$id))
  z <- keep_common(d[[1]][id%in%ids],m)
  res <- list()
  for(j in seq_along(radii)){
    r <- radii[j]
    message(Sys.time()," ",m," ",r)
    ij <- match(z$id,d[[j]]$id)
    stopifnot(all(z$log_price==d[[j]]$log_price[ij]),all(z$lsoa==d[[j]]$lsoa[ij]))
    z[,x:=d[[j]]$x[ij]]
    for(g in places)for(t in clocks){
      fe <- spec(g,t)
      mod <- fit_scale(z,m,fe,v=conley(1))
      rx <- resid(fit_scale(z,m,fe,"x","1"))
      res[[paste(r,g,t)]] <- data.table(market=m,radius=r,place=g,clock=t,n=nrow(z),available=nrow(d[[j]]),
        coef=unname(coef(mod)[1]),se=unname(se(mod)[1]),ss=sum(rx^2))
    }
  }
  rbindlist(res)
}
write_result(rbindlist(lapply(rev(markets),one)),"common_radii")
