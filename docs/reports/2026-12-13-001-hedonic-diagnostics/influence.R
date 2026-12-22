source(here::here("docs","reports","2026-12-13-001-hedonic-diagnostics","common.R"))
# Additive transaction contributions to the estimated slope, by quarter.
# Dropping a quarter also refits all controls and FE, hence a distinct diagnostic.
decompose <- function(market) {
  d <- get_data(market)
  all_quarters <- sort(unique(d$yq))
  bind_rows(lapply(1:7,function(i) {
    m <- fit_one(d,market,i)
    z <- d[obs(m),]
    r <- resid(feols(model_formula(market,i,"1","c(x,log_price)"), z,fixef.rm="none",vcov="iid"))
    z$ss <- r[,1]^2/sum(r[,1]^2)
    z$part <- r[,1]*r[,2]/sum(r[,1]^2)
    stopifnot(abs(sum(z$part)-coef(m)["x"])<1e-7)
    values <- z |> group_by(yq) |>
      summarise(share_n=n()/nrow(z), share_ss=sum(ss),contribution=sum(part),.groups="drop")
    bind_rows(lapply(all_quarters,function(k){
      # Keep the original quarterly trend, allowing a gap.
      out <- fit_one(d[d$yq!=k,],market,i)
      data.frame(market=market,spec=i,values[values$yq==k,],
                 b=coef(out)["x"],se=se(out)["x"],n=nobs(out))
    }))
  }))
}
save_rows(bind_rows(lapply(markets,decompose)),"influence")
