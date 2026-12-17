# Secondary check: the full prior report grid, focusing on the 1% cap.
source(here::here("docs","reports","2026-12-13-001-hedonic-diagnostics","common.R"))
ref <- jsonlite::read_json(here("docs","reports","2026-11-16-001-hedonic-fe-specifications",
                                "results","fe_grid.json"),simplifyVector=TRUE)
check_grid <- function(market) {
  d <- get_data(market)
  bounds <- quantile(d$price,c(.01,.99))
  d$capped <- log(pmin(bounds[2],pmax(bounds[1],d$price)))
  time <- c("None"="", "Linear trend"="", "Linear trend + calendar quarter"="cq",
            "Year"="year","Year-quarter"="yq","Year-month"="ym",
            "Year + calendar quarter"="year + cq","Year + calendar month"="year + cm",
            "LAD x year"="lad^year","LAD x year-quarter"="lad^yq","LAD x year-month"="lad^ym",
            "LAD x year + calendar quarter"="lad^year + cq",
            "LAD x year + LAD x calendar quarter"="lad^year + lad^cq",
            "LAD x year + LAD x calendar month"="lad^year + lad^cm","MSOA x year-quarter"="msoa^yq")
  r <- ref[ref$panel==market,]
  bind_rows(lapply(seq_len(nrow(r)),function(j){
    z <- r[j,]
    # Area-by-time effects already absorb their own area.
    area <- z$location!="None" && !startsWith(z$time,paste0(z$location," x "))
    fixed <- c(if(area) tolower(z$location),time[[z$time]])
    fixed <- fixed[nzchar(fixed)]
    rhs <- c("x",if(z$controls) base_ctrl(market,1),if(startsWith(z$time,"Linear")) "trend")
    f <- as.formula(paste("c(log_price,capped) ~",paste(rhs,collapse=" + "),
                          if(length(fixed)) paste("|",paste(fixed,collapse=" + ")) else ""))
    m <- feols(f,d,vcov=spatial_vcov(),notes=FALSE)
    stopifnot(identical(obs(m[[1]]),obs(m[[2]])), nobs(m[[1]])==z$n,
              abs(coef(m[[1]])["x"]-z$coef)<1e-7,abs(se(m[[1]])["x"]-z$se_conley)<1e-7)
    data.frame(market=market,time=z$time,location=z$location,pc=z$controls,n=z$n,
               original=z$coef,original_se=z$se_conley,b=coef(m[[2]])["x"],se=se(m[[2]])["x"])
  }))
}
save_rows(bind_rows(lapply(markets,check_grid)),"grid")
