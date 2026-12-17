source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
# Each subspace is nested within the next. Apply omitted-variable algebra
# to orthogonal blocks, avoiding arbitrary district FE normalisations.
prior <- ref("baseline")
results <- list(); breakdown <- list(); checks <- list()
for(m in markets) {
 d <- read_market(m)
 store <- list()
 for(s in 1:7) {
   f <- fit(d,m,s); z <- copy(d[obs(f)])
   a <- stat(f); b <- a$b; err <- a$se
   q <- prior[market==m & spec==s]
   stopifnot(a$n==q$n,abs(q$b-b)<1e-7,abs(q$se-err)<1e-7)
   rx <- partial(z,m,s,"x"); ry <- partial(z,m,s,"log_price")
   x0 <- partial(z,m,1,"x"); y0 <- partial(z,m,1,"log_price")
   b0 <- slope(x0,y0); unrestricted <- prior[market==m & spec==1,b]
   S <- mean(rx^2); K <- mean(rx*ry); S0 <- mean(x0^2); K0 <- mean(x0*y0)
   sample_change <- b0-unrestricted
   cov_change <- (K-K0)/S0
   denom_change <- K*(1/S-1/S0)
   stopifnot(abs(b-K/S)<1e-8,abs(sample_change+cov_change+denom_change-b+unrestricted)<1e-7)
   store[[s]] <- data.table(id=z$id,rx,ry,u=resid(f),x0,y0)
   saveRDS(store[[s]],cache(paste0("score",m,s)),compress=FALSE)
   # Gelbach on the common sample. Jointly fit the long model. Added
   # time component of fitted y minus b*x, net of original controls.
   z[,net:=log_price-b*x]
   lev <- function(i,fe=fixed[i]) partial(z,m,i,"net",fe=fe)
   r0 <- y0-b*x0; prev <- r0
   pieces <- setNames(numeric(5),c("trend","year","season","district_year","quarter_shock"))
   add <- function(key,r) {
     pieces[key] <<- -slope(x0,prev-r)
     prev <<- r
   }
   if(s%in%2:3) add("trend",lev(2))
   if(s>=4) add("year",lev(4))
   if(s%in% c(3,5,7)) add("season",if(s==3)lev(3) else lev(4,"lsoa+year+cq"))
   if(s%in%6:7) add("district_year",lev(s))
   if(s==5) add("quarter_shock",lev(5))
   gel_gap <- sum(pieces)-(b-b0)
   stopifnot(abs(gel_gap)<1e-7,max(abs(prev-resid(f)))<1e-5)
   # Non-orthogonal alternative grouping via the seasonal coefficients in M7
   joint_season <- if(s==7) -slope(x0,fixef(f)$cq[as.character(z$cq)]) else NA_real_
   joint_dy <- if(s==7)b-b0-joint_season else NA_real_
   # Difference in the change if observable property mix is left uncontrolled.
   bare <- function(i) coef(fit(z,m,i,pc=FALSE,v="iid",drop=FALSE))[["x"]]
   no_pc <- bare(s); no_pc0 <- bare(1)
   mix <- (b-b0)-(no_pc-no_pc0)
   iqr <- IQR(z$x)
   results[[paste(m,s)]] <- cbind(data.table(market=m,spec=s),a,
      data.table(iqr,median=median(z$price),var0=S0,cov0=K0,variance=S,covariance=K,
      pct_removed=100*(1-S/S0),no_time=b0,sample_change,cov_change,denom_change,
      gap=b-unrestricted),as.data.table(as.list(pieces)),data.table(joint_season,joint_dy,
      bare_short=no_pc0,bare_long=no_pc,composition_increment=mix))
   checks[[paste(m,s)]] <- data.table(market=m,spec=s,delta_b=b-q$b,delta_se=err-q$se,delta_n=a$n-q$n,
     fwl=b-K/S,gel_gap,ss_share_gap=1-S/S0-q$time_share,
     within_gap=K/S0-q$within,between_gap=(K0-K)/S0-q$between)
   # Early leverage and Gelbach contribution by calendar quarter, normalised
   # by subtracting the LSOA+X projection from the omitted contribution.
   z[, `:=`(rx=rx,ry=ry,x0=x0,y0=y0,g=r0-prev)]
   nt <- nrow(z)
   breakdown[[paste(m,s)]] <- z[,.(n=.N,share=.N/nt,mean_x=mean(x),price_resid=mean(y0),
     x_resid=mean(x0),days=mean(n_days_in_window),leverage=sum(rx^2)/(nt*S),
     coefficient=sum(rx*ry)/(nt*S),shift=-sum(x0*g)/(nt*S0)),by=.(year,cq,yq)][, `:=`(market=m,spec=s)][order(yq)]
 }
}
output(many(results),"regression");output(many(checks),"replication");output(many(breakdown),"calendar")
print(many(results)[spec%in%c(5,7)])

