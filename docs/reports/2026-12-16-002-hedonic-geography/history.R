source(here::here("docs","reports","2026-12-16-002-hedonic-geography","base.R"))
one <- function(m,r){
  d <- keep_common(readRDS(keyfile(m,r)),m)
  z <- keep_common(d[year>2021],m)
  ans <- list()
  for(g in places)for(t in clocks){
    message(Sys.time()," ",m," ",r," ",g," ",t)
    fe <- spec(g,t)
    rx <- resid(fit_scale(d,m,fe,"x","1"))
    w <- rx^2/sum(rx^2)
    alt <- fit_scale(z,m,fe,v=conley(1))
    ans[[paste(g,t)]] <- data.table(market=m,radius=r,place=g,clock=t,n=nrow(z),
     n21=mean(d$year==2021),ss21=sum(w[d$year==2021]),q1n=mean(d$yq==1),q1ss=sum(w[d$yq==1]),
     coef=unname(coef(alt)[1]),se=unname(se(alt)[1]))
  }
  rbindlist(ans)
}
for(r in radii)write_result(rbindlist(lapply(rev(markets),one,r=r)),paste0("history",r))
