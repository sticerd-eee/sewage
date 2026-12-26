source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
# Can short histories alone generate Q1 leverage? Generate independent
# increments at the site, shared across every linked address and endpoint.
# Set a fixed site rate, then layer on a common quarterly calendar.
set.seed(20261213)
a <- readRDS(cache("reliability_annual"))[ok & is.finite(rate),.(mu=mean(rate)),by=site_id]
q <- fread(file.path(root,"results","reliability_quarters.csv"))
days <- seq(as.Date("2021-01-01"),as.Date("2024-12-31"),by="day")
yr <- as.integer(format(days,"%Y")); qt <- 1+(as.integer(format(days,"%m"))-1)%/%3
factor_t <- q$rate[match(10*yr+qt,10*q$year+q$quarter)]
time_int <- cumsum(factor_t/mean(factor_t))
out <- windows <- list()
for(m in markets){
 d <- read_market(m)
 score <- readRDS(cache(paste0("score",m,7)))
 z <- d[match(score$id,id)]
 p <- readRDS(cache(paste0("pairs",m)))[id%in%z$id]
 setorder(p,site_id,n_days_in_window)
 p[,mu:=a$mu[match(site_id,a$site_id)]]
 stopifnot(!anyNA(p$mu))
 starts <- !duplicated(p$site_id)
 groups <- match(p$id,z$id)
 pos <- match(seq_len(nrow(z)),unique(groups))
 stopifnot(!anyNA(pos))
 index <- fread(file.path(root,"results",paste0("index",m,".csv")))
 benchmark <- index$log_index[match(z$yq,index$yq)]
 for(mech in c("Fixed","Short history","Common calendar","Both","Observed")){
   time <- if(mech%in%c("Common calendar","Both"))time_int[p$n_days_in_window] else p$n_days_in_window
   first <- which(starts)
   lam <- c(time[1],diff(time))
   lam[first] <- time[first]
   stopifnot(min(lam)>=0)
   noisy <- mech%in%c("Short history","Both")
   out[[paste(m,mech)]] <- many(lapply(seq_len(if(noisy)100 else 1),function(j){
     if(noisy){
       cs <- c(0,cumsum(rpois(nrow(p),p$mu*lam/7)))
       count <- cs[-1]-cs[first][cumsum(starts)]
       val <- 7*count/p$n_days_in_window
     } else val <- p$mu*time/p$n_days_in_window
     xsim <- if(mech=="Observed")z$x else as.numeric(rowsum(val,groups,reorder=FALSE))[pos]
     z[,xs:=xsim]
     r7 <- partial(z,m,7,"xs"); r1 <- partial(z,m,1,"xs")
     data.table(market=m,case=mech,draw=j,q1=mean(z$yq==1),share=sum(r7[z$yq==1]^2)/sum(r7^2),
       variance=mean(r7^2),early=mean(xsim[z$yq==1]),later=mean(xsim[z$yq!=1]),
       remote_b=slope(r1,benchmark),pooled=slope(r1,z$log_price),adjusted=slope(r7,z$log_price))
   }))
 }
 # Matched 365-day estimand on later transactions and its sample bridge.
 file <- if(m=="Sales")"prior_12_months_to_sale" else "prior_12_months_to_rental"
 tr <- as.data.table(as.data.frame(dplyr::collect(open_dataset(input("analysis_datasets","cross_section",tolower(m),file)))))
 tr <- tr[radius==250]; setnames(tr,if(m=="Sales")"house_id" else "rental_id","id")
 d[,trailing:=tr$spill_count_weekly_avg[match(id,tr$id)]]
 stopifnot(!anyNA(d$trailing))
 for(s in 1:7) {
   for(k in c("prior","base_m12_full","pair_m12_full")){
     u <- if(k=="prior")d else d[n_days_in_window>=365]
     if(k=="pair_m12_full")u <- copy(u)[,x:=trailing]
     f <- fit(u,m,s)
     prev <- ref("windows")[market==m & spec==s & variant==k]
     stopifnot(nrow(prev)==1,prev$n==nobs(f),abs(prev$b-coef(f)[["x"]])<1e-7)
     windows[[paste(m,s,k)]] <- cbind(data.table(market=m,spec=s,window=k,iqr=IQR(u$x[obs(f)])),stat(f))
   }
 }
}
draws <- many(out)
output(draws,"clock_draws")
output(draws[,.(draws=.N,n_share=mean(q1),q1_weight=mean(share),lo=quantile(share,.025),hi=quantile(share,.975),
  residual_var=mean(variance),q1_x=mean(early),later_x=mean(later),remote_b=mean(remote_b),
  pooled=mean(pooled),adjusted=mean(adjusted)),by=.(market,case)],"clock")
output(many(windows),"window")

