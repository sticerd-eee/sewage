source(here::here("docs","reports","2026-12-16-002-hedonic-geography","base.R"))
# Drop repeated observations of the same property when searching for a comparison.
gaps <- function(z){
  d <- z[,.(cell,home,x)]
  d[,lo:=min(x),by=cell]
  d[,hi:=max(x),by=cell]
  d[,gap:=pmax(x-lo,hi-x)]
  dup <- d[duplicated(d,by=c("cell","home")),unique(cell)]
  if(length(dup))d[cell%in%dup,gap:={
    gi <- gap
    for(j in unique(home[duplicated(home)])){
      other <- x[home!=j]
      gi[home==j] <- if(length(other)) pmax(x[home==j]-min(other),max(other)-x[home==j]) else 0
    }
    gi
  },by=cell]
  d$gap
}
one <- function(m,r){
  d <- keep_common(readRDS(keyfile(m,r)),m)
  res <- list()
  for(g in places){
    message(Sys.time()," ",m," ",r," ",g)
    d[,cell:=.GRP,by=c(g,"yq","property_type")]
    gap <- gaps(d)
    # Only within the same area, property type and year-quarter. Avoid redundant property type.
    rhs <- sub("property_type \\+ ","",controls(m))
    f <- as.formula(paste("log_price ~ x +",rhs,"| cell"))
    alt <- feols(f,d,fixef.tol=1e-8,notes=FALSE,vcov=conley(1))
    for(t in clocks){
      rx <- resid(fit_scale(d,m,spec(g,t),"x","1"))
      w <- rx^2/sum(rx^2)
      res[[paste(g,t)]] <- data.table(market=m,radius=r,place=g,clock=t,n=nrow(d),
       gap1=mean(gap>=1),gap025=mean(gap>=.25),gap01=mean(gap>=.1),
       weight1=sum(w[gap>=1]),weight025=sum(w[gap>=.25]),weight01=sum(w[gap>=.1]),
       strict_coef=unname(coef(alt)[1]),strict_se=unname(se(alt)[1]),strict_n=nobs(alt))
    }
  }
  rbindlist(res)
}
if(sys.nframe()==0)for(r in radii)write_result(rbindlist(lapply(rev(markets),one,r=r)),paste0("support",r))
