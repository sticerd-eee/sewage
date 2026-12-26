# Historical-vintage forecast and descriptive components from the balanced event panel.
source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
readp <- function(...) as.data.table(read_parquet(input(...)))
ea <- readp("spills","annual_returns.parquet")
# Only fields from each given year. Use the original NGR field before project repairs.
freeze <- function(d){
  d <- d[!is.na(permit_reference_ea) & nzchar(permit_reference_ea) &
    grepl("^[A-Z]{2}[0-9]{10}$",outlet_discharge_ngr_og)]
  d[,key:=paste(water_company,permit_reference_ea,outlet_discharge_ngr_og,sep="|")]
  d[,n:=.N,by=.(year,key)]
  d[n==1L & is.finite(spill_count_ea),.(year,key,water_company,r=spill_count_ea*7/(365+(year==2024)))]
}
make_forecast <- function(history,t){
  stopifnot(all(history$year<t))
  # Comparison population is set at the forecast origin, before scoring.
  f <- freeze(history)[,.(years=.N,last=r[year==t-1L][1],pool=mean(r),
                          first=r[year==2021][1]),by=.(key,water_company)][years==t-2021L]
  f[,company_mean:=mean(pool),by=water_company]
  f[,naive:=mean(pool)]
  f
}
evaluate <- function(t){
  f <- make_forecast(ea[year<t],t)
  n0 <- nrow(f)
  target <- freeze(ea[year==t])
  z <- merge(f,target,by=c("key","water_company"))
  stopifnot(nrow(z)>0L,nrow(z)<=n0,!anyDuplicated(z$key))
  many(lapply(c("naive","company_mean","first","last","pool"),function(k){
    a <- z[[k]]; b <- z$r
    data.table(target=t,history=2021L,method=k,eligible=n0,scored=nrow(z),
               missing_mean=mean(f[!key %in% z$key,pool]),scored_mean=mean(z$pool),
               mean_forecast=mean(a),mean_actual=mean(b),bias=mean(a-b),
               mae=mean(abs(a-b)),rmse=sqrt(mean((a-b)^2)),
               skill=1-sum((a-b)^2)/sum((z$naive-b)^2),
               correlation=if(k!="naive")cor(a,b) else NA_real_,
               calibration=if(k!="naive")cov(a,b)/var(a) else NA_real_)
  }))
}
output(many(lapply(2022:2024,evaluate)),"reliability_forecast")
# Contractor records mix percentage and fractional units. Keep ambiguous outlier missing.
u <- readp("sites","unique_spill_sites.parquet")
op <- melt(u,id.vars=c("site_id","water_company"),
           measure.vars=paste0("edm_operation_percent_",2021:2024),variable.name="yr",value.name="raw")
op[,year:=as.integer(sub(".*_","",yr))]
op[,scale:=if(median(raw,na.rm=TRUE)>1) 100 else 1,by=.(water_company,year)]
op[,uptime:=fifelse(raw>=0 & raw<=scale,raw/scale,NA_real_)]
output(op[,.(scale=scale[1],outlets=.N,missing=sum(is.na(raw)),above=sum(raw>scale,na.rm=TRUE),
             low=sum(uptime<.9,na.rm=TRUE)),by=.(water_company,year)],"reliability_units")
walk <- readp("spills","matched_events","site_group_crosswalk.parquet")
walk[,ok:=annual_status=="reported_zero" | (annual_status=="reported_positive" & matched_event_count>0)]
op <- op[,.(uptime=min(uptime)),by=.(site_id,year)]
yrs <- readp("spills","site_group_spills_yearly.parquet")
yrs <- merge(yrs,walk[,.(site_id,year,ok,n_outlets)],by=c("site_id","year"))
yrs <- merge(yrs,op,by=c("site_id","year"))
yrs[,rate:=fifelse(ok,7*spill_count_yr/(365+(year==2024)),NA_real_)]
stopifnot(nrow(yrs)==4*13990,!anyDuplicated(yrs,by=c("site_id","year")),
          !anyNA(yrs[ok==TRUE,rate]))
saveRDS(yrs,cache("reliability_annual"))
q <- readp("spills","site_group_spills_quarterly.parquet")
q <- merge(q,yrs[,.(site_id,year,ok,uptime,n_outlets)],by=c("site_id","year"))
q <- merge(q,readRDS(cache("reliability_rain")),by=c("site_id","year","quarter"),all.x=TRUE)
q[,w:=7*spill_count_qt/days]
q[,balanced:=all(ok & is.finite(w) & is.finite(mm) & is.finite(uptime)),by=site_id]
q[,reliable:=balanced & all(uptime>=.9) & all(n_outlets==1),by=site_id]
q <- q[balanced==TRUE]
stopifnot(all(q[,.N,by=site_id]$N==16))
# Nested projections. Reporting year effects include all common shifts, including rainfall.
ss <- function(a) sum(a^2)
components <- function(z,cohort){
  f1 <- feols(w~1|site_id,z)
  f2 <- feols(w~1|site_id+qtr_id,z)
  f3 <- feols(w~mm+wet+heavy|site_id+qtr_id,z)
  f4 <- feols(w~mm+wet+heavy+uptime|site_id+qtr_id,z)
  fr <- feols(w~mm+wet+heavy|site_id,z)
  v <- c(ss(z$w-mean(z$w)),sapply(list(f1,f2,f3,f4),function(f) ss(resid(f))))
  stopifnot(all(diff(v)<=1e-8),abs(sum(-diff(v))+v[5]-v[1])<1e-6)
  x <- yrs[site_id %in% z$site_id]
  x[,adj:=rate-mean(rate),by=year]
  means <- x[,.(avg=mean(adj),within=var(adj)),by=site_id]
  # E(var of group means) = persistent variance + noise / T given iid transitory errors.
  nu <- mean(means$within)
  signal <- var(means$avg)-nu/4
  b <- dcast(x,site_id~year,value.var="rate")
  qmeans <- data.table(cohort=cohort,sites=nrow(b),site_fraction=1-v[2]/v[1],
    common_qtr=(v[2]-v[3])/v[1],rain_after_time=(v[3]-v[4])/v[1],
    uptime_after_rain=(v[4]-v[5])/v[1],remainder=v[5]/v[1],
    rain_share_of_within_first=1-ss(resid(fr))/v[2],
    rain_share_of_within_after_time=(v[3]-v[4])/v[2],
    uptime_slope=unname(coef(f4)["uptime"]),annual_signal=signal,annual_noise=nu,
    icc1=signal/(signal+nu),icc2=signal/(signal+nu/2),
    r21_22=cor(b[["2021"]],b[["2022"]]),r21_24=cor(b[["2021"]],b[["2024"]]),
    r12_34=cor(b[["2021"]]+b[["2022"]],b[["2023"]]+b[["2024"]]),
    r13_24=cor(b[["2021"]]+b[["2023"]],b[["2022"]]+b[["2024"]]))
  qmeans
}
output(many(list(components(q,"balanced"),components(q[reliable==TRUE],"single_high"))),
       "reliability_variance")
output(q[,.(sites=.N,rate=mean(w),sd_rate=sd(w),mm=mean(mm),heavy=mean(heavy),uptime=mean(uptime)),
         by=.(year,quarter)][order(year,quarter)],"reliability_quarters")
