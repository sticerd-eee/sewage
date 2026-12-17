source(here::here("docs","reports","2026-12-13-001-hedonic-diagnostics","common.R"))
# Quantile ties stay together. The original, including genuine high prices, is always retained as reference.
tail_checks <- function(market) {
  d <- get_data(market)
  rows <- list()
  cuts <- list()
  original <- lapply(1:7,function(i) obs(fit_one(d,market,i)))
  run <- function(z,variant,kept=FALSE){
    message(market, " ", variant)
    if(kept) stopifnot(identical(z$id,d$id))
    rows[[variant]] <<- bind_rows(lapply(1:7,function(i) {
      m <- fit_one(z,market,i)
      if(kept) stopifnot(identical(obs(m),original[[i]]))
      data.frame(market=market,spec=i,variant=variant,term="x",b=unname(coef(m)["x"]),
                 se=unname(se(m)["x"]),n=nobs(m))
    }))
  }
  for(by_year in c(FALSE,TRUE)) for(q in c(.001,.005,.01,.05)) {
    g <- if(by_year) d$year else rep(0L,nrow(d))
    key <- paste0(if(by_year)"year" else "pool","_",1000*q)
    bounds <- data.frame(price=d$price,period=g) |>
      group_by(period) |>
      summarise(lo=quantile(price,q),hi=quantile(price,1-q),low=sum(price<lo),
                high=sum(price>hi),n=n(),.groups="drop") |>
      mutate(market=market,cut=q,group=key)
    cuts[[key]] <- bounds
    l <- bounds$lo[match(g,bounds$period)]
    h <- bounds$hi[match(g,bounds$period)]
    w <- d
    w$log_price <- log(pmin(h,pmax(l,d$price)))
    run(w,paste0("cap_",key),TRUE)
    run(d[d$price>=l & d$price<=h,],paste0("trim_",key))
  }
  for(q in c(.001,.005,.01,.05)){
    h <- quantile(d$x,1-q)
    w <- d
    w$x <- pmin(h,d$x)
    run(w,paste0("xcap_",1000*q),TRUE)
    run(d[d$x<=h,],paste0("xtrim_",1000*q))
    cuts[[paste0("x_",q)]] <- data.frame(period=0L,lo=0,hi=unname(h),low=0,
      high=sum(d$x>h),n=nrow(d),market=market,cut=q,group=paste0("x_",1000*q))
  }
  if(market=="Sales"){
    run(d[d$ppd_category=="A",],"category_a")
    run(d[d$property_type!="O",],"no_other")
  }
  run(d[which(d$country=="England"),],"england")
  # Diagnostic only. Rank by partial leverage on the observed baseline sample.
  rows[["leverage"]] <- bind_rows(lapply(1:7,function(i) {
    dd <- d[original[[i]],]
    r <- resid(feols(model_formula(market,i,"1","x"),dd,vcov="iid",fixef.rm="none"))
    idx <- order(abs(r),decreasing=TRUE)[seq_len(ceiling(.01*length(r)))]
    z <- fit_grid(dd[-idx,],market,"leverage",specs=i)
    z$ss_removed <- sum(r[idx]^2)/sum(r^2)
    z
  }))
  list(rows=bind_rows(rows),bounds=bind_rows(cuts))
}
out <- lapply(markets,tail_checks)
save_rows(bind_rows(lapply(out,"[[","rows")),"tails")
save_rows(bind_rows(lapply(out,"[[","bounds")),"thresholds")
