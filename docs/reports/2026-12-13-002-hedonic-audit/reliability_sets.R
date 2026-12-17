# Partition exposure variation into closed subsets of the original design.
# Residualising x again on exact site-set by LSOA cells gives pure timing contrasts.
source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
run_sets <- function(m){
  d <- read_market(m)
  p <- readRDS(cache(paste0("pairs",m)))[id %in% d$id,.(id,site_id)]
  setorder(p,id,site_id)
  stopifnot(!anyDuplicated(p,by=c("id","site_id")))
  ids <- p[,.(set=paste(site_id,collapse="_"),sites=.N),by=id]
  d[,cell:=paste(lsoa,ids$set[match(id,ids$id)])]
  stopifnot(all(d$n_spill_sites==ids$sites[match(d$id,ids$id)]))
  check <- d[,.(range_x=diff(range(x))),by=.(cell,date)]
  stopifnot(max(check$range_x)<1e-8)
  # Also use the same common sample in every model to attribute the price change.
  common <- Reduce(intersect,lapply(c(1L,5L,7L),function(s)obs(fit(d,m,s,v="iid"))))
  get_split <- function(s,shared){
    u <- if(shared) d[common] else d[obs(fit(d,m,s,v="iid"))]
    fe <- sub("lsoa","cell",fixed[s],fixed=TRUE)
    a <- partial(u,m,s,"x")
    y <- partial(u,m,s,"log_price")
    timing <- partial(u,m,s,"x",fe=fe)
    spatial <- a-timing
    stopifnot(abs(sum(spatial*timing)/sum(a^2))<1e-6)
    u[,within_x:=timing]
    u[,across_x:=spatial]
    f <- fit(u,m,s,rhs="within_x + across_x",drop=FALSE)
    b <- coef(f)
    se1 <- se(f)
    stopifnot(abs(b["within_x"]-slope(timing,y))<1e-6,
              abs(b["across_x"]-slope(spatial,y))<1e-6)
    z <- u[,.(n=.N,dates=uniqueN(date)),by=cell]
    out <- data.table(market=m,spec=s,sample=if(shared)"common" else "actual",n=nrow(u),
       cells=nrow(z),repeated_dates=sum(z[dates>1,n]),beta=slope(a,y),var_x=mean(a^2),
       timing_share=sum(timing^2)/sum(a^2),timing_beta=b["within_x"],timing_se=se1["within_x"],
       timing_contrib=sum(timing*y)/sum(a^2),set_beta=b["across_x"],set_se=se1["across_x"],
       set_contrib=sum(spatial*y)/sum(a^2),
       timing_q1_share=sum(timing[u$yq==1]^2)/sum(timing^2),
       set_q1_share=sum(spatial[u$yq==1]^2)/sum(spatial^2))
    stopifnot(abs(out$timing_contrib+out$set_contrib-out$beta)<1e-8)
    out
  }
  many(lapply(c(TRUE,FALSE),function(i)many(lapply(c(1L,5L,7L),get_split,shared=i))))
}
result <- many(lapply(markets,run_sets))
output(result,"reliability_sets")
print(result)
