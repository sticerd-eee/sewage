# The annual label is in a later calendar year than every scored transaction.
# Property-level calibration, conditional on ex-post matching and sample selection.
source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
annual <- readRDS(cache("reliability_annual"))
annual[,ea:=7*spill_count_ea_crosswalk/(365+(year==2024))]
year_wide <- dcast(annual,site_id~year,value.var=c("rate","ea"))
fieller <- function(z,m,s,f,g){
  # Invert the null on the x coefficient from log_price - theta * future.
  # Common controls and samples make the influence function linear in theta.
  y <- unname(coef(g)["x"]); r <- unname(coef(f)["x"])
  vy <- unname(se(g)["x"])^2
  vr <- unname(se(f)["x"])^2
  vb <- function(b){
    z[,test_y:=log_price-b*future]
    h <- fit(z,m,s,out="test_y")
    stopifnot(identical(obs(h),obs(g)),abs(coef(h)["x"]-(y-b*r))<1e-7)
    unname(se(h)["x"])^2
  }
  covar <- (vb(-.1)-vb(.1))/.4
  stopifnot(covar^2<=vy*vr)
  bounds <- function(prob){
    crit <- qnorm(.5+prob/2)^2
    a <- r*r-crit*vr; b <- -2*(y*r-crit*covar); c <- y*y-crit*vy
    stopifnot(a>0,b*b-4*a*c>=0)
    (-b+c(-1,1)*sqrt(b*b-4*a*c))/(2*a)
  }
  i90 <- bounds(.9); i95 <- bounds(.95)
  stopifnot(abs((y-i95[1]*r)^2/vb(i95[1])-qnorm(.975)^2)<1e-4)
  dx <- IQR(z$x[obs(g)])
  pct <- function(b) 100*expm1(dx*b)
  data.table(cov_price_future=covar,ratio=y/r,dx=dx,ratio_pct=pct(y/r),
             lo90=pct(i90[1]),hi90=pct(i90[2]),lo95=pct(i95[1]),hi95=pct(i95[2]))
}
metrics <- function(z,m,target,cohort,k,s,control_count=FALSE){
  z <- copy(z)
  z[,x:=get(k)]
  extra <- if(control_count)"factor(n_spill_sites)" else NULL
  f <- fit(z,m,s,out="future",add=extra)
  g <- fit(z,m,s,add=extra)
  stopifnot(identical(obs(f),obs(g)))
  w <- z[obs(f)]
  a <- partial(w,m,s,"x",add=extra)
  b <- partial(w,m,s,"future",add=extra)
  stopifnot(abs(slope(a,b)-coef(f)["x"])<1e-6,max(w$year)<target)
  w[,ss:=a*a]
  w[,cross:=a*b]
  out <- data.table(market=m,target=target,cohort=cohort,measure=k,spec=s,count_control=control_count,
             eligible=nrow(z),n=nrow(w),lsoa_count=uniqueN(w$lsoa),
             raw_corr=cor(w$x,w$future),raw_slope=cov(w$x,w$future)/var(w$x),
             rmse=sqrt(mean((w$x-w$future)^2)),raw_bias=mean(w$x-w$future),
             residual_corr=cor(a,b),calibration=unname(coef(f)["x"]),se=unname(se(f)["x"]),
             x_sd=sqrt(mean(a*a)),future_sd=sqrt(mean(b*b)),
             q1_ss=w[yq==1,sum(ss)]/sum(w$ss),q1_cov=w[yq==1,sum(cross)]/sum(w$cross),
             price_b=unname(coef(g)["x"]),price_se=unname(se(g)["x"]))
  if(s==7 && !control_count && cohort %in% c("all","full_years","omit_Q1"))
    out <- cbind(out,fieller(z,m,s,f,g))
  out
}
process <- function(m){
  d <- read_market(m)[year<2024]
  p <- readRDS(cache(paste0("pairs",m)))[id %in% d$id,.(id,site_id)]
  z <- year_wide[p,on="site_id"]
  stopifnot(nrow(z)==sum(d$n_spill_sites))
  ys <- setdiff(names(year_wide),"site_id")
  y <- z[,lapply(.SD,sum),by=id,.SDcols=ys]
  d <- merge(d,y,by="id")
  d[,previous:=fifelse(year==2022,rate_2021,fifelse(year==2023,rate_2022,NA_real_))]
  folder <- if(m=="Sales")"prior_12_months_to_sale" else "prior_12_months_to_rental"
  wk <- as.data.table(as.data.frame(dplyr::collect(open_dataset(input("analysis_datasets","cross_section",tolower(m),folder)))))[radius==250]
  setnames(wk,if(m=="Sales")"house_id" else "rental_id","id")
  setkeyv(wk,NULL)
  stopifnot(!anyDuplicated(wk$id))
  d[wk,on="id",trailing:=i.spill_count_weekly_avg]
  stopifnot(!anyNA(d$trailing),d[n_days_in_window<=365,all(abs(x-trailing)<1e-10)])
  out <- list()
  for(t in 2023:2024){
    f <- d[year<t]
    f[,future:=get(paste0("rate_",t))]
    f[,ea_future:=get(paste0("ea_",t))]
    # Missing target evidence is strictly unscored. Never zero impute.
    score <- f[is.finite(future)]
    message(m," to ",t," from ",nrow(f),", scored ",nrow(score))
    full <- score[year>=2022 & is.finite(previous) & is.finite(trailing)]
    a <- many(lapply(1:7,function(s)metrics(score,m,t,"all","x",s)))
    a[,history_n:=nrow(f)]
    out[[length(out)+1]] <- a
    out[[length(out)+1]] <- metrics(score,m,t,"all","x",7,TRUE)
    out[[length(out)+1]] <- metrics(score[n_spill_sites==1],m,t,"one_group","x",7)
    out[[length(out)+1]] <- metrics(score[yq>1],m,t,"omit_Q1","x",7)
    out[[length(out)+1]] <- metrics(score[yq==1],m,t,"only_Q1","x",7)
    out[[length(out)+1]] <- metrics(score[year==2021],m,t,"only_2021","x",7)
    out[[length(out)+1]] <- metrics(f[is.finite(ea_future)][,future:=ea_future],m,t,"EA_target","x",7)
    for(k in c("x","trailing","previous")){
      out[[length(out)+1]] <- metrics(full,m,t,"full_years",k,7)
    }
  }
  many(out)
}
result <- many(lapply(markets,process))
output(result,"reliability_properties")
output(result[is.finite(ratio),.(market,target,cohort,measure,n,price_b,calibration,
       cov_price_future,ratio,dx,ratio_pct,lo90,hi90,lo95,hi95)],"reliability_ratio")
print(result[spec==7,.(market,target,cohort,measure,count_control,n,raw_corr,residual_corr,
                       calibration,se,q1_ss,q1_cov,price_b,price_se)])
