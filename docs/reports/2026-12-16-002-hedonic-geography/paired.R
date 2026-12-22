source(here::here("docs","reports","2026-12-16-002-hedonic-geography","base.R"))
one <- function(m,r){
  d <- keep_common(readRDS(keyfile(m,r)),m)
  G <- uniqueN(d$district)
  series <- list()
  for(g in places){
    d[,localset:=.GRP,by=c(g,"sites")]
    for(t in clocks){
      message(Sys.time()," ",m," ",r," ",g," ",t)
      f <- spec(g,t)
      rx <- resid(fit_scale(d,m,f,"x","1"))
      ss <- sum(rx^2)
      mod <- fit_scale(d,m,f)
      b <- unname(coef(mod)[1])
      sc <- rowsum(rx*resid(mod)/ss,d$district)
      paired <- function(other) sqrt(sum((other$sc-sc)^2)*G/(G-1))
      # Same area and overflow set, absorbing its own mean while retaining time controls.
      fset <- paste("localset +",if(t=="YQ")"yq" else "dy + cq")
      rt <- resid(fit_scale(d,m,fset,"x","1"))
      k <- match(g,places)
      ans <- data.table(market=m,radius=r,place=g,clock=t,n=nrow(d),coef=b,ss=ss,
                        set_share=sum(rt^2)/ss,set_beta=sum(rt*d$log_price)/sum(rt^2),
                        paired_se=NA_real_,removed_beta=NA_real_,removed_share=NA_real_,
                        coarse_beta=NA_real_,time_se=NA_real_,both=NA_real_)
      if(k>1){
        prev <- series[[paste(places[k-1],t)]]
        delta <- prev$rx-rx
        stopifnot(abs(sum(rx*delta)/ss)<1e-6)
        ans$coarse_beta <- prev$row$coef
        ans$paired_se <- paired(prev)
        ans$removed_beta <- sum(delta*d$log_price)/sum(delta^2)
        ans$removed_share <- sum(delta^2)/sum(prev$rx^2)
      }
      if(t=="DY"){
        ans$time_se <- paired(series[[paste(g,"YQ")]])
        ans$both <- unname(coef(fit_scale(d,m,paste(g,"+ dy + yq")))[1])
      }
      series[[paste(g,t)]] <- list(rx=rx,sc=sc,row=ans)
    }
  }
  rbindlist(lapply(series,function(v)v$row))
}
for(r in radii)write_result(rbindlist(lapply(rev(markets),one,r=r)),paste0("paired",r))
