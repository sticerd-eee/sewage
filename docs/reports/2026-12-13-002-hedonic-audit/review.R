# Independent R implementation. No fixed-effects library, diagnostic helper,
# stored residuals, precomputed district variable, or sample indices required.
root <- here::here("docs","reports","2026-12-13-002-hedonic-audit")
result <- function(n) file.path(root,"results",paste0(n,".csv"))
load_market <- function(m) {
  d <- as.data.frame(readRDS(file.path(root,"cache",paste0(m,".rds"))))
  d <- subset(d,is.finite(spill_count)&is.finite(spill_hrs))
  d$year <- as.integer(format(d$date,"%Y"))
  d$season <- 1L + (as.integer(format(d$date,"%m"))-1L)%/%3L
  d$yq <- (d$year-2021L)*4L+d$season
  d$x <- 7*d$spill_count/as.integer(d$date-as.Date("2021-01-01"))
  d$log_y <- log(d$source_price)
  d$district <- sub(" [[:digit:]]{3}[[:upper:]]$","",d$lsoa)
  d$dy <- paste(d$district,d$year)
  d$dq <- paste(d$district,d$yq)
  d$place <- paste(d$latitude,d$longitude)
  d
}
# Search only latitude candidates, then use an exact spherical distance.
edges <- function(d){
  coords <- d[!duplicated(d$place),c("latitude","longitude","place")]
  coords <- coords[order(coords$latitude),]
  n <- nrow(coords)
  a <- coords$latitude*pi/180
  v <- coords$longitude*pi/180
  limit <- 1/6371.0088
  last <- findInterval(a+limit,a)
  stopifnot(all(last>=seq_len(n)))
  parts <- split(seq_len(n),seq_len(n)%/%512L)
  pair <- do.call(rbind,lapply(parts,function(i){
    j <- rep(i,last[i]-i)
    if(!length(j))return(NULL)
    k <- sequence(last[i]-i,from=i+1L)
    ok <- abs(v[j]-v[k])<=2.1*limit
    j <- j[ok]; k <- k[ok]
    keep <- sin((a[j]-a[k])/2)^2+cos(a[j])*cos(a[k])*sin((v[j]-v[k])/2)^2 <= sin(limit/2)^2
    cbind(j[keep],k[keep])
  }))
  list(i=pair[,1],j=pair[,2],keys=coords$place)
}
# Recursively delete records which are sole members of any absorbed group.
prune <- function(d,levels) {
  repeat {
    keep <- rep(TRUE,nrow(d))
    for (column in levels) {
      id <- d[[column]]
      keep <- keep & (duplicated(id)|duplicated(id,fromLast=TRUE))
    }
    if(all(keep))return(d)
    d <- d[keep,]
  }
}
# Exact two-step projection. First remove LSOAs. For local time, sweep
# the within-LSOA year/quarter indicators separately in each district.
# The district blocks have disjoint support, so only small QR fits are needed.
within_lsoa <- function(y,g){
  id <- match(g,unique(g))
  mu <- rowsum(y,id,reorder=FALSE)/tabulate(id)
  y-mu[id,,drop=FALSE]
}
dummy <- function(x) model.matrix(~factor(x))[, -1, drop=FALSE]
independent <- function(d,m,s,graph){
  fes <- switch(s,"lsoa","lsoa",c("lsoa","season"),c("lsoa","year"),c("lsoa","yq"),
                c("lsoa","dy"),c("lsoa","dy","season"),c("lsoa","dy","yq"),c("lsoa","dq"))
  d <- prune(d,fes)
  n <- nrow(d)
  pc <- if(m=="Sales") model.matrix(~property_type+old_new+duration,d) else
                   model.matrix(~property_type+bedrooms+bathrooms,d)
  common <- switch(s,NULL,d$yq,cbind(d$yq,dummy(d$season)),dummy(d$year),dummy(d$yq),
                     NULL,dummy(d$season),dummy(d$yq),NULL)
  rhs <- cbind(pc[,-1,drop=FALSE],common)
  X <- within_lsoa(cbind(d$x,d$log_y,rhs),d$lsoa)
  if(s>=6L) {
    t <- within_lsoa(dummy(if(s==9L)d$yq else d$year),d$lsoa)
    for (idx in split(seq_len(n),d$district)) {
       X[idx,] <- qr.resid(qr(t[idx,,drop=FALSE]),X[idx,,drop=FALSE])
    }
  }
  r <- qr.resid(qr(X[,-(1:2),drop=FALSE]),X[,1:2])
  x <- r[,1]; y <- r[,2]
  ss <- sum(x*x)
  b <- sum(x*y)/ss
  IF <- x*(y-b*x)/ss
  by_place <- rowsum(IF,match(d$place,graph$keys))
  vec <- numeric(length(graph$keys)); vec[as.integer(rownames(by_place))] <- by_place[,1]
  vc <- sum(vec^2)+2*sum(vec[graph$i]*vec[graph$j])
  # Nominal FE degrees of freedom consistent with the full-K convention.
  k <- sum(vapply(d[fes],function(x) length(unique(x))-1L,integer(1L)))+ncol(pc)+1L+as.integer(s%in%2:3)
  se <- sqrt(vc*(n-1)/(n-k))
  q <- IQR(d$x)
  data.frame(market=m,spec=s,n=n,b=b,se_spherical=se,ss=ss,iqr=q,
             lo90=100*expm1((b-qnorm(.95)*se)*q),hi90=100*expm1((b+qnorm(.95)*se)*q))
}
all_models <- lapply(c("Sales","Rentals"),function(m) {
  d <- load_market(m)
  graph <- edges(d)
  do.call(rbind,lapply(seq_len(9L),function(s)independent(d,m,s,graph)))
})
v <- do.call(rbind,all_models)
ref <- read.csv(result("regression"))
i <- match(paste(v$market,v$spec),paste(ref$market,ref$spec))
v$n_gap <- v$n-ref$n[i]
v$b_gap <- v$b-ref$b[i]
v$se_gap <- v$se_spherical-ref$se[i]
print(v)
write.csv(v,result("review"),row.names=FALSE)
stopifnot(all(v$n_gap[v$spec<=7]==0),max(abs(v$b_gap),na.rm=TRUE)<1e-8,
          max(abs(v$se_gap/ref$se[i]),na.rm=TRUE)<.025)
# Reverse the covariance-first path to check whether the main conclusion
# is an artifact of attributing the interaction to the last block.
w <- ref[,c("market","spec","sample_change","cov_change","denom_change","gap")]
w$denominator_first <- ref$cov0*(1/ref$variance-1/ref$var0)
w$covariance_last <- (ref$covariance-ref$cov0)/ref$variance
w$gelbach_sum <- rowSums(ref[,c("trend","year","season","district_year","quarter_shock")])
w$gelbach_joint_season <- ref$joint_season
w$gelbach_season_before_local <- ref$season
stopifnot(max(abs(w$gap-w$sample_change-w$denominator_first-w$covariance_last))<1e-7,
          max(abs(w$gap-w$sample_change-w$gelbach_sum))<1e-7)
write.csv(w,result("review_order"),row.names=FALSE)
