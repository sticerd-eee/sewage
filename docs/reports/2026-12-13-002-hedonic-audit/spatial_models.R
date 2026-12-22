source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
analyse <- function(m) {
  d <- readRDS(cache(paste0("spatial_",m)))
  # Cross-tab support and transaction composition among otherwise eligible observations.
  d[,support:=ifelse(all(known),"all",ifelse(any(known),"mixed","none")),by=local_year]
  d[,well:=as.numeric(known)]
  d[,rwt:=.N/sum(known),by=.(region,year,property_type,site_band)]
  d[,localwt:=.N/sum(known),by=local_year]
  d[,geo_change:=as.numeric(river_band!=alt_band)]
  d[,status:=ifelse(known,"complete",ifelse(absent,"absent",ifelse(blank,"missing metrics","unmatched positive")))]
  tbl <- function(g) {
    ans <- d[,.(total=.N,n=sum(known),fraction=mean(known),geomean=exp(mean(log_price)),flat=mean(flat),
                multi=mean(multi),bank=mean(bank),tide=mean(tide),zero=sum(x==0,na.rm=TRUE),
                absent=sum(absent),blank=sum(blank),unmatched=sum(no_match),pass90=sum(known & good90),
                price_known=exp(mean(log_price[known])),price_missing=exp(mean(log_price[!known])),
                x_known=mean(x[known]),distinct_postcodes=uniqueN(postcode[known]),
                distinct_sets=uniqueN(sites[known]),changed_band=sum(geo_change[known])),
                keyby=g]
    setnames(ans,g,"group")
    ans[,`:=`(field=g,group=as.character(group),market=m)]
    ans
  }
  d[,all_rows:="all"]
  selection <- many(lapply(c("all_rows","status","support","known","year","site_band","property_type","company"),tbl))
  # GRIDIND categories can be singletons. Retain frequency counts alone.
  quality <- d[,.(total=.N,n=sum(known)),keyby=quality]
  quality[,market:=m]
  area <- d[known==TRUE]
  area[,lset:=paste(lsoa,sites)]
  area[,lpc:=paste(lsoa,postcode)]
  area[,ssets:=uniqueN(sites),by=lsoa]
  area[,concurrent:=uniqueN(sites),by=.(lsoa,yq)]
  area[,distinct_sites:=uniqueN(sites),by=.(lsoa,yq,n_spill_sites,property_type)]
  piece <- list()
  fit_list <- list()
  for (s in c(1L,5L,7L)) {
    f <- fit(area,m,s)
    std <- stat(f)
    prior <- ref("baseline")[market==m & spec==s]
    stopifnot(abs(std$b-prior$b)<1e-7,abs(std$se-prior$se)<1e-7,std$n==prior$n)
    rows <- area[obs(f)]
    rx <- partial(rows,m,s,"x")
    q <- sum(rx^2)
    same <- function(design,z=area,fe=fixed[s],add=NULL,w=NULL) {
      if(is.null(w)) g <- fit(z,m,s,fe=fe,add=add) else
        g <- feols(formula_for(m,s,fe=fe,add=add),z,weights=w,vcov=conley(1),notes=FALSE)
      ss <- if(is.null(w)) sum(partial(z[obs(g)],m,s,"x",fe=fe,add=add)^2) else NA_real_
      r <- stat(g)
      cbind(data.table(market=m,spec=s,design),r,
            data.table(share_ss=ss/q,lo=r$b-1.96*r$se,hi=r$b+1.96*r$se))
    }
    # The first-stage shares below nest nuisance spaces. They are defined on
    # the full baseline sample, since FE singletons carry zero residuals.
    setw <- paste(sub("lsoa","lset",fixed[s],fixed=TRUE))
    pcw <- sub("lsoa","lpc",fixed[s],fixed=TRUE)
    grid <- list(same("reference"),same("June river",add="alt_band"),same("October river",add="river_band"),
      same("water + infrastructure",add="cells + site_band + coast_band"),
      same("same LSOA and site set",fe=setw),same("same postcode",fe=pcw),
      same("stable 25m",area[edge>25]),same("stable 50m",area[edge>50]),
      same("90% operation",area[good90==TRUE]),
      same("coarse reweight",w=~rwt),same("LSOA-year reweight",w=~localwt),
      same("common support",area[support=="mixed"]),
      same("common support reweight",area[support=="mixed"],w=~localwt))
    diagnostics <- many(grid)
    stopifnot(diagnostics[design=="same postcode",share_ss]<=diagnostics[design=="same LSOA and site set",share_ss]+1e-6,
              diagnostics[design=="same LSOA and site set",share_ss]<=1+1e-6)
    check <- ref("spatial")[market==m & spec==s & variant=="river_bins"]
    stopifnot(nrow(check)==1, abs(check$b-diagnostics[design=="October river",b])<1e-7)
    fit_list[[as.character(s)]] <- diagnostics
    omitted <- if(m=="Sales")"catB" else "fallback"
    structural <- c("flat",if(m=="Sales") c("newbuild","lease") else c("bedrooms","bathrooms"))
    other <- c("min_distance","n_spill_sites","river","bank","tide","multi",omitted)
    balance <- function(v) {
      pc <- !v%in%structural
      test <- fit(rows,m,s,out=v,pc=pc)
      worst <- stat(test)
      r <- partial(rows,m,s,"x",pc=pc)
      h <- partial(rows,m,s,v,pc=pc)
      stopifnot(abs(worst$b-slope(r,h))<1e-6)
      cbind(data.table(market=m,spec=s,variable=v,property_controls=pc,
                       mean=mean(rows[[v]]),correlation=cor(r,h)),worst)
    }
    piece[[as.character(s)]] <- many(lapply(c(structural,other),balance))
    if(s==7L) {
      ov <- many(lapply(c("ssets","concurrent","distinct_sites"),function(v) {
        b <- rows[[v]]>1
        data.table(market=m,comparison=v,total_n=nrow(rows),overlap_n=sum(b),fraction=mean(b),
                   share_ss=sum(rx[b]^2)/q)
      }))
      gap <- many(lapply(c("baseline","water + infrastructure","LSOA-year"),function(k) {
        x <- fit(d,m,s,rhs="well",add=if(k!="baseline")"cells + site_band + coast_band",
                 fe=if(k=="LSOA-year")"local_year+cq" else fixed[s])
        data.table(market=m,design=k,n=nobs(x),b=coef(x)["well"],se=se(x)["well"],
          price_pct=100*expm1(coef(x)["well"]))
      }))
      wt <- many(lapply(c("rwt","localwt"),function(v) {
        w <- area[[v]]
        data.table(market=m,wt=v,n=nrow(area),supported=sum(w),fraction=sum(w)/nrow(d),
                   max_w=max(w),effective_n=sum(w)^2/sum(w^2))
      }))
    }
  }
  list(selection=selection,quality=quality,models=many(fit_list),balance=many(piece),overlap=ov,gap=gap,weights=wt)
}
all_results <- lapply(markets,analyse)
for(key in names(all_results[[1]])) output(many(lapply(all_results,"[[",key)),paste0("spatial_",key))
