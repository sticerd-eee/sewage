source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
# Directly standardise the transacting mix across calendar quarters.
# Compare the same set of supported transactions before and after weighting.
out <- list()
for(m in markets){
 d <- read_market(m)
 if(m=="Sales")d[,profile:=paste(region,property_type,old_new,duration,ppd_category)]
 if(m=="Rentals")d[,profile:=paste(region,property_type,pmin(3,bedrooms),pmin(2,bathrooms),is.na(rented))]
 periods <- uniqueN(d$yq)
 # Use the model 7 common sample and prune to supported profiles and
 # non-singleton FE cells until closed. Check balance again after FE.
 d <- d[obs(fit(d,m,7,v="iid"))]
 u <- copy(d)
 repeat {
   initial <- nrow(u)
   u[,observed:=uniqueN(yq),by=profile]
   u <- u[observed==periods]
   u <- u[obs(fit(u,m,7,v="iid"))]
   if(nrow(u)==initial) break
 }
 u[,pooled_share:=.N/nrow(u),by=profile]
 u[,nq:=.N,by=yq]
 u[,wt:=pooled_share*nq/.N,by=.(profile,yq)]
 check <- u[,.(err=sum(wt)/first(nq)-first(pooled_share)),by=.(profile,yq)]
 stopifnot(max(abs(check$err))<1e-10,abs(sum(u$wt)-nrow(u))<1e-6)
 d[,wt:=1]
 for(variant in c("All","Supported","Constant mix")){
   v <- switch(variant,All=d,Supported=copy(u)[,wt:=1],u)
   for(s in c(1,5,7)){
      f <- feols(formula_for(m,s),v,weights=~wt,vcov=conley(1),notes=FALSE)
      stopifnot(nobs(f)==nrow(v))
      out[[paste(m,s,variant)]] <- cbind(data.table(market=m,spec=s,mix=variant,profiles=uniqueN(v$profile),
        effective=sum(v$wt)^2/sum(v$wt^2),max_weight=max(v$wt),max_imbalance=if(variant=="Constant mix")max(abs(check$err)) else NA_real_),stat(f))
   }
 }
}
w <- many(out)
w[,movement:=b-b[spec==1],by=.(market,mix)]
output(w,"composition"); print(w[spec==7])

