source(here::here("docs","reports","2026-12-13-001-hedonic-diagnostics","common.R"))
# Quantile indicators versus zero. Preserve ties. Linear spline anchored at zero.
# Report adjacent-slope changes jointly and slopes in each segment.
wald_p <- function(m, cols) {
  b <- coef(m)[cols]
  V <- vcov(m)[cols,cols,drop=FALSE]
  stopifnot(min(eigen(V,symmetric=TRUE)$values)>0)
  pchisq(sum(b*solve(V,b)),length(b),lower.tail=FALSE)
}
shape <- function(market) {
  z <- get_data(market)
  z$any_spill <- as.numeric(z$x>0)
  knots <- as.numeric(quantile(z$x[z$x>0], c(.25,.5,.75)))
  idx <- cut(z$x,c(0,knots,Inf),labels=FALSE)
  bounds <- data.frame(market=market,group=0:4,
                       upper=c(0,knots,max(z$x)),
                       n=as.integer(table(ifelse(z$x==0,0,idx))))
  for(k in 1:4) z[[paste0("q",k)]] <- as.numeric(!is.na(idx) & idx==k)
  for(k in 1:3) z[[paste0("h",k)]] <- pmax(z$x-knots[k],0)
  cols <- paste0("q",1:4)
  knots_x <- c("x",paste0("h",1:3))
  rows <- list(fit_grid(z,market,"any","any_spill","any_spill"),
               fit_grid(z,market,"positive_jump","any_spill + x",c("any_spill","x")),
               fit_grid(z[z$x>0,],market,"only_positive"),
               fit_grid(z,market,"hours","hours","hours"))
  for(i in 1:7) {
    bins <- fit_one(z,market,i,paste(cols,collapse=" + "))
    spline <- fit_one(z,market,i,paste(knots_x,collapse=" + "))
    q <- coef(bins)[cols]
    delta <- c(-1,0,0,1)
    mat <- lower.tri(diag(4),diag=TRUE)*1
    V <- vcov(spline)[knots_x,knots_x]
    rows <- c(rows,list(
      data.frame(market=market,spec=i,variant="bins",term=c(cols,"q4-q1"),
                 b=c(q,sum(delta*q)),se=c(se(bins)[cols],sqrt(sum(delta*(vcov(bins)[cols,cols]%*%delta)))),
                 n=nobs(bins),p_joint=wald_p(bins,cols)),
      data.frame(market=market,spec=i,variant="spline",term=cols,
                 b=as.numeric(mat%*%coef(spline)[knots_x]),se=sqrt(diag(mat%*%V%*%t(mat))),
                 n=nobs(spline),p_joint=wald_p(spline,knots_x[-1]))))
  }
  list(rows=bind_rows(rows),bounds=bounds)
}
out <- lapply(markets,shape)
save_rows(bind_rows(lapply(out,"[[","rows")),"shape")
save_rows(bind_rows(lapply(out,"[[","bounds")),"knots")
