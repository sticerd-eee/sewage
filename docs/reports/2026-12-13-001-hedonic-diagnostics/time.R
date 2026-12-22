source(here::here("docs","reports","2026-12-13-001-hedonic-diagnostics","common.R"))
ref <- jsonlite::read_json(here("docs","reports","2026-11-16-001-hedonic-fe-specifications",
                                "results","fe_grid.json"),simplifyVector=TRUE)
# Residualise both variables in exactly the sample of each time model.
# Projecting on time controls net of location & property controls is an orthogonal decomposition.
partial <- function(z,market,spec){
  as.matrix(resid(feols(model_formula(market,spec,"1","c(x,log_price)"),
                       z,fixef.rm="none",vcov="iid",notes=FALSE)))
}
estimate <- function(market){
  d <- get_data(market)
  quarters <- list()
  rows <- list()
  effects <- list()
  for(i in 1:7) {
    m <- fit_one(d,market,i)
    z <- d[obs(m),]
    r0 <- partial(z,market,1)
    r <- partial(z,market,i)
    rt <- r0-r
    q <- ref |> filter(.data$panel==market,controls,location=="LSOA",time==time_names[i])
    b <- as.numeric(coef(m)["x"])
    s <- as.numeric(se(m)["x"])
    slope <- function(mat) sum(mat[,1]*mat[,2])/sum(mat[,1]^2)
    ss <- function(mat) sum(mat[,1]^2)
    share <- ss(rt)/ss(r0)
    within <- sum(r[,1]*r[,2])/ss(r0)
    between <- sum(rt[,1]*rt[,2])/ss(r0)
    stopifnot(nrow(q)==1, nrow(z)==q$n,abs(q$coef-b)<1e-7,abs(q$se_conley-s)<1e-7,
              abs(slope(r)-b)<1e-7,abs(ss(r)-q$ss_resid)/ss(r)<1e-6,
              abs(slope(r0)-within-between)<1e-6,abs(1-share-ss(r)/ss(r0))<1e-6)
    rows[[i]] <- data.frame(market=market,spec=i,variant="base",term="x",b=b,se=s,n=nrow(z),
        n0=nrow(d),sd_x=sqrt(mean(r[,1]^2)),raw_sd=sd(z$x),retained=ss(r)/sum((z$x-mean(z$x))^2),
        no_time=slope(r0),time_share=share,within=within,between=between,zero=mean(z$x==0),
        p25=quantile(z$x,.25),p75=quantile(z$x,.75),mean_x=mean(z$x),ref_price=median(z$price))
    # Economic illustrations. Positive dx indicates an increase. TOST bounds are in percent.
    dxs <- c(unit=1,iqr=IQR(z$x),sd=sd(z$x),remove_mean=-mean(z$x))
    fx <- function(eta) 100*expm1(eta)
    fx_rows <- data.frame(market=market,spec=i,contrast=names(dxs),dx=unname(dxs),
                         estimate=fx(b*dxs),lo=fx(b*dxs-qnorm(.975)*s*abs(dxs)),
                         hi=fx(b*dxs+qnorm(.975)*s*abs(dxs)),
                         lo90=fx(b*dxs-qnorm(.95)*s*abs(dxs)),hi90=fx(b*dxs+qnorm(.95)*s*abs(dxs)),
                         money=median(z$price)*expm1(b*dxs))
    for (delta in c(.25,.5,1)) {
      p <- pmax(pnorm((log1p(-delta/100)-b*dxs)/(s*abs(dxs))),
                pnorm((b*dxs-log1p(delta/100))/(s*abs(dxs))))
      stopifnot(all((p<.05)==(fx_rows$lo90 > -delta & fx_rows$hi90 < delta)))
      fx_rows[[paste0("tost",delta*100)]] <- p
    }
    effects[[i]] <- fx_rows
    if(i==1){
      z$adj <- r0[,2]
      z$rx <- r0[,1]
      for(k in sort(unique(z$yq))) {
        v <- z[z$yq==k,]
        cross <- fit_one(v,market,1L)
        quarters[[k]] <- data.frame(market=market,yq=k,quarter=paste0(v$year[1]," Q",v$cq[1]),
          x=mean(v$x),rx=mean(v$rx),adj=mean(v$adj),zero=mean(v$x==0),n=nrow(v),
          nx=nobs(cross),b=coef(cross)["x"],se=se(cross)["x"],days=mean(v$n_days_in_window))
      }
    }
  }
  list(baseline=bind_rows(rows),economic=bind_rows(effects),quarters=bind_rows(quarters))
}
res <- lapply(markets,estimate)
for(nm in names(res[[1]]))save_rows(bind_rows(lapply(res,"[[",nm)),nm)
