source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
# Exact deletion for top first-order scores and partial leverages.
# Overlapping memberships are repeated exclusions, never an additive partition.
cl <- inf <- inference <- groups <- list()
cross <- as.data.table(read_parquet(input("matched_events_annual_data","site_group_crosswalk.parquet")))
lookup <- unique(cross[,.(site_id,water_company)])
for(m in markets){
 d <- read_market(m)
 p <- readRDS(cache(paste0("pairs",m)))
 p[,company:=lookup$water_company[match(site_id,lookup$site_id)]]
 for(s in 1:7){
  sc <- readRDS(cache(paste0("score",m,s)))
  z <- d[match(sc$id,id)]
  stopifnot(identical(z$id,sc$id))
  ss <- sum(sc$rx^2)
  f <- fit(d,m,s); b <- coef(f)[["x"]]; e <- se(f)[["x"]]
  z[, `:=`(lev=sc$rx^2/ss,psi=sc$rx*sc$u/ss)]
  for(v in list("hetero",~lsoa,~lad,~lad+yq,conley(.5),conley(1),conley(2),conley(5))){
    err <- suppressWarnings(se(f,vcov=v)[["x"]])
    inference[[length(inference)+1]] <- data.table(market=m,spec=s,b,se=err,
       iqr=IQR(z$x),n=nrow(z))
  }
  selected <- unique(c(head(order(-abs(z$psi)),8),head(order(-z$lev),4),
                 which.max(z$price),which.min(z$price)))
  inf[[paste(m,s)]] <- data.table(market=m,spec=s,top1=sum(head(sort(z$lev,decreasing=TRUE),ceiling(nrow(z)*.01))),
    maximum=max(z$lev),eff=1/sum(z$lev^2),max_score=max(abs(z$psi)),
    max_std=max(abs(z$psi))/e)
  if(!s%in%c(1,5,7))next
  one <- function(del,key,tag){
    h <- fit(z[!del],m,s)
    diff <- b-coef(h)[["x"]]
    standard <- sqrt(sum(resid(h)^2)/(nobs(h)-h$nparams)/ss)
    cbind(data.table(market=m,spec=s,unit=key,label=as.character(tag),
      deleted=sum(del),lev=sum(z$lev[del]),score=sum(z$psi[del]),original=b,
      dfbeta=diff,dfbetas=diff/standard,spatial_units=diff/e),stat(h))
  }
  priv <- many(lapply(selected,function(i){
     a <- one(seq_len(nrow(z))==i,"transaction",z$id[i])
     cbind(a,z[i,.(year,cq,price,x,property_type,lad,n_spill_sites)])
  }))
  saveRDS(priv,cache(paste0("sensitive",m,s)))
  cl[[paste(m,s,"row")]] <- priv[,.(market,spec,unit,label=paste("case",seq_len(.N)),
         deleted,lev,score,original,dfbeta,dfbetas,spatial_units,n,b,se)]
  for(nm in c("lad","yq","year","site_id","company")){
    h <- if(nm%in%c("site_id","company"))unique(p[id%in%z$id,.(id,val=as.character(get(nm)))]) else z[,.(id,val=as.character(get(nm)))]
    h[,ix:=match(id,z$id)]
    a <- h[,.(n=.N,score=sum(z$psi[ix]),lev=sum(z$lev[ix])),by=val]
    cand <- if(nm%in%c("company","yq","year")) a$val else unique(c(head(a[order(-abs(score)),val],8),head(a[order(-lev),val],4)))
    groups[[paste(m,s,nm)]] <- a[val%in%cand][, `:=`(market=m,spec=s,unit=nm)]
    for(g in cand){
      ix <- h[val==g,ix]
      cl[[paste(m,s,nm,g)]] <- one(seq_len(nrow(z))%in%ix,nm,g)
    }
  }
  message(m," refits ",s)
 }
}
unc <- many(inference)
unc[,estimator:=rep(c("HC1","LSOA","District","District + year-quarter","Conley 500m","Conley 1km","Conley 2km","Conley 5km"),length.out=.N)]
stopifnot(max(abs(unc[estimator=="Conley 1km",se]-ref("baseline")$se))<1e-7)
output(unc,"inference"); output(many(inf),"leverage");output(many(cl),"influence")

