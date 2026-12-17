source(here::here("docs","reports","2026-12-16-002-hedonic-geography","base.R"))
pub <- report()
one <- function(m,r) {
  d <- readRDS(keyfile(m,r))
  stopifnot(d[,.(k=uniqueN(district)),by=msoa][,max(k)]==1,
            d[,.(k=uniqueN(msoa)),by=lsoa][,max(k)]==1)
  res <- list()
  for(g in places){
    d[,area:=get(g)]
    for(t in clocks){
      message(Sys.time()," ",m," ",r," ",g," ",t)
      fe <- spec(g,t)
      mod <- fit_scale(d,m,fe,v=conley(1),drop=TRUE)
      z <- d[obs(mod)]
      ref <- pub[market==m & radius==r & clock==t & place==g]
      rx <- resid(fit_scale(z,m,fe,"x","1"))
      ss <- sum(rx^2)
      b <- unname(coef(mod)[1])
      stopifnot(nrow(ref)==1,ref$n==nrow(z),abs(b-ref$coef)<1e-7,abs(se(mod)[1]-ref$se_conley)<1e-7,
                abs(ss/ref$ss_resid-1)<1e-6,abs(sum(rx*z$log_price)/ss-b)<1e-6)
      z[,w:=rx^2/ss]
      z[,s:=rx*resid(mod)/ss]
      hh <- z[,.(wt=sum(w),score=sum(s)),by=home]
      setorder(hh,-wt)
      stopifnot(nrow(hh)==ref$properties,which(cumsum(hh$wt)>=.8)[1]==ref$properties_80)
      top <- head(hh$home,ceiling(nrow(hh)/100))
      big <- hh$home[head(order(-abs(hh$score)),10)]
      a <- unique(z[,.(area,home)])[,.(nh=.N),by=area]
      z[,nh:=a$nh[match(area,a$area)]]
      # A within-area, same-quarter and property-type comparison with a distinct set of overflows.
      z[,mixed:=min(sites)!=max(sites),by=.(area,yq,property_type)]
      local <- z[,.(wt=sum(w)),by=msoa][order(-wt)]
      refit <- function(keep) unname(coef(fit_scale(z[keep],m,fe,drop=TRUE))[1])
      res[[paste(g,t)]] <- cbind(ref,data.table(
        top1=sum(head(hh$wt,length(top))),top10=sum(head(hh$wt,10)),top10m=sum(head(local$wt,10)),
        narea=nrow(a),small_area=mean(a$nh<10),small_n=mean(z$nh<10),small_ss=sum(z$w[z$nh<10]),
        mixed_n=mean(z$mixed),mixed_ss=sum(z$w[z$mixed]),
        trim1=refit(!z$home%in%top),trim10=refit(!z$home%in%big),
        trimarea=if(any(z$nh<10))refit(z$nh>=10) else b,trim10m=refit(!z$msoa%in%head(local$msoa,10))))
    }
  }
  rbindlist(res)
}
for(r in radii)write_result(rbindlist(lapply(rev(markets),one,r=r)),paste0("fits",r))
