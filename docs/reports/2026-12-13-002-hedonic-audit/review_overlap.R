# Reviewer challenge. No serial dependence is needed for a negative
# within-set slope on rolling outcomes when one deal's future is another's past.
root <- here::here("docs","reports","2026-12-13-002-hedonic-audit")
result <- function(n) file.path(root,"results",paste0(n,".csv"))
load_df <- function(n) as.data.frame(readRDS(file.path(root,"cache",paste0(n,".rds"))))
observed <- read.csv(result("forward"))
a <- load_df("reliability_annual")
rates <- tapply(a$rate[a$ok],a$site_id[a$ok],mean,na.rm=TRUE)
set.seed(20261213)
run <- function(m,cohort_name,draws=200L){
  d <- load_df(m)
  f <- load_df(paste0("fwd",m))
  d$forward <- f$future[match(d$id,f$id)]
  d <- d[is.finite(d$forward)&(cohort_name=="All"|d$year>=2022),]
  d <- d[order(d$id),]
  p <- load_df(paste0("pairs",m))
  p <- p[p$id%in%d$id,c("id","site_id","n_days_in_window")]
  p <- p[order(p$id,p$site_id),]
  stopifnot(identical(unique(p$id),d$id))
  tr <- match(p$id,d$id)
  set <- vapply(split(p$site_id,factor(tr,levels=seq_len(nrow(d)))),paste,collapse="_",FUN.VALUE="")
  d$cell <- paste(d$lsoa,set)
  # Absorb full design by direct blockwise QR. Singletons have zero
  # projected values. Full-rank district blocks are not assumed.
  t <- model.matrix(~factor(year),d)[,-1,drop=FALSE]
  id <- match(d$cell,unique(d$cell))
  count <- tabulate(id)
  demean <- function(y) y-(rowsum(y,id,reorder=FALSE)/count)[id,,drop=FALSE]
  T <- demean(t)
  blocks <- split(seq_len(nrow(d)),d$lad)
  local_qr <- lapply(blocks,function(i)qr(T[i,,drop=FALSE]))
  absorb <- function(y){
    y <- demean(y)
    for(k in seq_along(blocks)){
      i <- blocks[[k]]
      y[i,] <- qr.resid(local_qr[[k]],y[i,,drop=FALSE])
    }
    y
  }
  ctrl <- if(m=="Sales")model.matrix(~property_type+old_new+duration+factor(cq),d) else
                   model.matrix(~property_type+bedrooms+bathrooms+factor(cq),d)
  pc <- qr(absorb(ctrl[,-1,drop=FALSE]))
  sweep_x <- function(x) qr.resid(pc,absorb(x))
  actual <- sweep_x(cbind(d$x,d$forward))
  check <- sum(actual[,1]*actual[,2])/sum(actual[,1]^2)
  ref <- observed[observed$market==m & observed$cohort==cohort_name & observed$spec==7,]
  stopifnot(abs(check-ref$within)<1e-7)
  # Compress an independent Poisson daily process per site into increments
  # between the union of all query dates. No record-level shocks are redrawn
  # when two addresses share the same site and date.
  raw <- p$site_id*2000
  stopifnot(all(p$n_days_in_window+372<=1461))
  q <- sort(unique(c(raw,raw+p$n_days_in_window,raw+p$n_days_in_window+7,raw+p$n_days_in_window+372)))
  day <- q%%2000
  lambda <- ifelse(day==0,0,c(0,diff(day))*rates[as.character(q%/%2000)]/7)
  stopifnot(all(is.finite(lambda)),all(lambda>=0))
  zero <- match(raw,q)
  today <- match(raw+p$n_days_in_window,q)
  from <- match(raw+p$n_days_in_window+7,q)
  to <- match(raw+p$n_days_in_window+372,q)
  one <- function(){
    c1 <- cumsum(rpois(length(lambda),lambda))
    c2 <- cumsum(rpois(length(lambda),lambda))
    x <- (c1[today]-c1[zero])*7/p$n_days_in_window
    same <- (c1[to]-c1[from])*7/365
    independent <- (c2[to]-c2[from])*7/365
    rates <- rowsum(cbind(x,same,independent),tr,reorder=FALSE)
    rx <- sweep_x(rates[,1,drop=FALSE])
    c(sum(rx*rates[,2]),sum(rx*rates[,3]))/sum(rx^2)
  }
  sums <- replicate(draws,one())
  data.frame(market=m,cohort=cohort_name,design=c("Same stream","Independent future"),n_scored=nrow(d),
      actual=check,draws=draws,mean=rowMeans(sums),sd=apply(sums,1,sd),
      p025=apply(sums,1,quantile,.025),p975=apply(sums,1,quantile,.975))
}
tab <- do.call(rbind,lapply(c("Sales","Rentals"),function(m)
    do.call(rbind,lapply(c("All","2022 onward"),function(k){
      x <- run(m,k)
      print(x)
      x
    }))))
write.csv(tab,result("review_overlap"),row.names=FALSE)
