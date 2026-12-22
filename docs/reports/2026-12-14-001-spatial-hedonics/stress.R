source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","design.R"))
# Concentrate sensitivity tests on the original radius and two distinct estimands.
# Estimates use the original IQR even where a diagnostic drops observations.
one <- function(d,m,w,rad){
 a <- unlist(blocks(w,d),use.names=FALSE)
 d[,vx:=get(w)]
 d[,area:=sub(" [0-9]{3}[A-Z]$","",lsoa)]
 d[,unit:=paste(pc,lsoa)]
 d[,cell:=paste(lsoa,year)]
 d[, `:=`(high_n=log1p(high),low_n=log1p(low),med_n=log1p(med))]
 d[,win:=pmax(quantile(log_price,.05),pmin(log_price,quantile(log_price,.95))),by=year]
 f0 <- fit(d,m,7,rhs="vx",add=a,v="iid")
 idx <- obs(f0)
 span <- IQR(d$vx[idx])
 cat(m,rad,w,length(idx),"\n")
 report <- function(f,z=d,what){
  zz <- z[obs(f)]
  ix <- match("vx",names(coef(f)))
  n <- nrow(zz)
  score <- f$scores%*%(f$cov.iid/f$sigma2)[,ix]*sqrt(n/(n-f$nparams))
  data.table(check=what,n=n,b=unname(coef(f)[ix]),se=sqrt(spatial(zz)(score)[1,1]),iqr=span)
 }
 rerun <- function(what,z=d,adj=a,fe=fixed[7],out="log_price",drop=TRUE)
    report(fit(z,m,7,out=out,rhs="vx",add=adj,fe=fe,v="iid",drop=drop),z,what)
 out <- list(report(f0,what="reference"))
 add <- function(r)out[[length(out)+1]] <<- r
 add(rerun("winsor",out="win"))
 add(rerun("exposure99",d[vx<=quantile(vx,.99)]))
 add(rerun("one",d[nsite==1]))
 add(rerun("local_year",fe="cell+cq"))
 add(rerun("site",fe="lsoa+dy+cq+near"))
 add(rerun("flood_counts",adj=c(a,"high_n","low_n","med_n")))
 add(rerun("pre",adj=setdiff(a,unlist(groups[c("transport","industry","green","flood","terrain","size","works")] ))|>c("lplant","lbasin10","lbasin100","lbasin1000")))
 # Compare identical observations as we remove all time-invariant postcode differences.
 p <- fit(d,m,7,rhs="vx",fe="unit+dy+cq",v="iid")
 dd <- d[obs(p)]
 static <- dd[,lapply(.SD,function(v)diff(range(v))),by=unit,.SDcols=a]
 stopifnot(max(as.matrix(static[,..a]))<1e-8)
 add(rerun("pc_common",dd,drop=FALSE))
 add(report(p,what="pc"))
 # Delete whole districts with the largest signed score contributions. Because
 # district effects, LSOA and district-year are nested, no common FE is split.
 scores <- f0$scores%*%(f0$cov.iid/f0$sigma2)[,match("vx",names(coef(f0)))]
 h <- d[idx,.(area)]
 h[,score:=as.vector(scores)]
 r <- h[,.(s=sum(score)),by=area]
 add(rerun("minus_positive",d[area!=r$area[which.max(r$s)]]))
 add(rerun("minus_negative",d[area!=r$area[which.min(r$s)]]))
 add(rerun("minus_ten",d[!area%in%r[order(-abs(s))][1:10,area]]))
 # Test for a steeper price response in places that are close to water or at risk.
 # Give each subgroup its own infrastructure gradient.
 ints <- many(lapply(c("v100","major250","fh","past_r","tide1000","park150","multi","c100"),function(j){
    d[, `:=`(diffx=vx*get(j),diffw=get(weights[w])*get(j),diffn=nsite*get(j),diffd=ldist*get(j))]
    f <- fit(d,m,7,rhs="vx+diffx",add=c(a,"diffw","diffn","diffd"),v="iid")
    stopifnot(identical(obs(f),idx))
    ix <- match(c("vx","diffx"),names(coef(f)))
    B <- unname(coef(f)[ix])
    n <- nobs(f)
    V <- spatial(d[idx])(f$scores%*%(f$cov.iid/f$sigma2)[,ix]*sqrt(n/(n-f$nparams)))
    data.table(group=j,share=mean(d[[j]][idx]),n=n,iqr=span,b0=B[1],b1=sum(B),delta=B[2],
      se0=sqrt(V[1,1]),se1=sqrt(sum(V)),se=sqrt(V[2,2]),p=2*pt(-abs(B[2])/sqrt(V[2,2]),n-f$nparams))
 }))
 list(stress=many(out)[, `:=`(market=m,radius=rad,weight=w)][],heterogeneity=ints[, `:=`(market=m,radius=rad,weight=w)][])
}
for(m in c("Rentals","Sales")) for(rad in c(250,500)){
 d <- load_data(m,rad)
 prepare_controls(d)
 res <- lapply(c("x","expw"),function(w)one(d,m,w,rad))
 for(k in names(res[[1]]))fwrite(many(lapply(res,"[[",k)),file.path(root,"cache",paste0(k,m,rad,".csv")))
 rm(d);gc()
}
