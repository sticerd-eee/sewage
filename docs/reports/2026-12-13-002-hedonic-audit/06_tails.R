source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
previous <- ref("tails")
out <- pieces <- list()
for(m in markets){
 d <- read_market(m)
 d[,classification:=if(m=="Sales")ppd_category else ifelse(is.na(rented),"Fallback","Marked")]
 for(s in 1:7){
  sc <- readRDS(cache(paste0("score",m,s)))
  z <- d[match(sc$id,id)]
  stopifnot(identical(z$id,sc$id))
  b <- slope(sc$rx,sc$ry)
  w <- sc$rx/sum(sc$rx^2)
  for(annual in c(FALSE,TRUE))for(cut in c(.001,.005,.01,.05)){
    group <- if(annual)"year" else "pool"
    key <- paste0(group,"_",round(1000*cut))
    d[,period:=if(annual)year else 0]
    d[, `:=`(low=quantile(price,cut),high=quantile(price,1-cut)),by=period]
    d[, `:=`(side=fifelse(price<low,"Lower",fifelse(price>high,"Upper","Centre")),
        capped=log(pmin(high,pmax(low,price))))]
    zz <- d[match(sc$id,id)]
    f <- fit(d,m,s,out="capped")
    kept <- d[side=="Centre"]
    h <- fit(kept,m,s)
    kept <- kept[obs(h)]
    stopifnot(identical(d$id[obs(f)],sc$id))
    # Cap is a fixed-design response perturbation. For deletion, allocate
    # the full change in slope weights on original outcome residuals.
    a <- partial(kept,m,s,"x")
    wt <- numeric(nrow(zz))
    idx <- match(kept$id,zz$id)
    stopifnot(!anyNA(idx))
    wt[idx] <- a/sum(a^2)
    zz[, `:=`(cap=w*(capped-log_price),trim=(wt-w)*sc$u)]
    zz[side=="Centre" & !id%in%kept$id,side:="New singleton"]
    # Symmetric average of lower-first and upper-first refits.
    lo <- coef(fit(d[price>=low],m,s,v="iid"))[["x"]]
    hi <- coef(fit(d[price<=high],m,s,v="iid"))[["x"]]
    for(op in c("cap","trim")){
      v <- paste0(op,"_",key)
      r <- previous[market==m & spec==s & variant==v]
      ff <- if(op=="cap")f else h
      ar <- stat(ff); delta <- ar$b-b
      err <- sum(zz[[op]])-delta
      stopifnot(nrow(r)==1,r$n==ar$n,abs(ar$b-r$b)<1e-7,abs(ar$se-r$se)<1e-7,abs(err)<1e-7)
      lower <- if(op=="cap")zz[side=="Lower",sum(cap)] else (lo-b+ar$b-hi)/2
      upper <- delta-lower
      out[[paste(m,s,v)]] <- cbind(data.table(market=m,spec=s,op,group,pct=100*cut),ar,
        data.table(base=b,delta,lower,upper,deleted=zz[side%in%c("Lower","Upper"),sum(get(op))],
          refit=zz[!side%in%c("Lower","Upper"),sum(get(op))],closure=err,
          b_check=ar$b-r$b,se_check=ar$se-r$se))
    }
    # Marginal partitions, never add across different dimensions.
    for(g in c("property_type","classification","region","year","yq")){
       r <- zz[,.(n=.N,cap=sum(cap),trim=sum(trim)),by=.(side,label=as.character(get(g)))]
       pieces[[paste(m,s,key,g)]] <- r[, `:=`(market=m,spec=s,group=group,pct=cut*100,dimension=g)]
    }
  }
  message(m," tails ",s)
 }
}
output(many(out),"tails");output(many(pieces),"tail_groups")
