source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","design.R"))
follow <- function(m){
 d <- load_data(m,250)
 prepare_controls(d)
 k <- if(m=="Sales")"house_id" else "rental_id"
 a <- as.data.table(as.data.frame(dplyr::collect(dplyr::select(open_dataset(input("analysis_datasets","cross_section",tolower(m),"prior_characteristics","radius=250")),dplyr::all_of(c(k,"min_coast_dist_m","any_bath_2124","bath_unknown_2124"))))))
 setkeyv(a,NULL); setnames(a,k,"id")
 d <- a[d,on="id"]
 stopifnot(!anyDuplicated(d$id),!anyNA(d$min_coast_dist_m))
 d[,area:=sub(" [0-9]{3}[A-Z]$","",lsoa)]
 d[, `:=`(unit=paste(pc,lsoa),cell=paste(lsoa,year))]
 d[,win:=pmax(quantile(log_price,.05),pmin(log_price,quantile(log_price,.95))),by=year]
 d[, `:=`(shore500=as.numeric(coast<=500),shore2000=as.numeric(coast<=2000),
          site2=as.numeric(min_coast_dist_m<=2000),bath=as.numeric(any_bath_2124))]
 for(j in c("tide1000","shore500","shore2000","site2","bath"))print(table(d[[j]],useNA="always"))
 results <- list()
 for(wgt in c("x","expw")){
  adj <- unlist(blocks(wgt,d),use.names=FALSE)
  d[,vx:=get(wgt)]
  for(g in c("tide1000","shore500","shore2000","site2","bath")){
   dd <- if(g=="bath")d[!is.na(bath)&bath_unknown_2124==FALSE] else d
   dd[, `:=`(t=get(g),dx=vx*get(g),dw=get(weights[wgt])*get(g),dn=nsite*get(g),ddist=ldist*get(g))]
   check <- function(key,z=dd,fe=fixed[7],out="log_price",extra=NULL,pc=FALSE){
     add <- if(pc)NULL else c(adj,"t","dw","dn","ddist",extra)
     f <- fit(z,m,7,out=out,rhs="vx+dx",add=add,fe=fe,v="iid")
     zz <- z[obs(f)]
     n <- nrow(zz)
     ix <- match(c("vx","dx"),names(coef(f)))
     sc <- f$scores%*%(f$cov.iid/f$sigma2)[,ix]*sqrt(n/(n-f$nparams))
     V <- spatial(zz)(sc)
     b <- unname(coef(f)[ix])
     h <- zz[,.(area)]
     h[,s:=sc[,2]]
     r <- h[,.(s=sum(s)),by=area]
     results[[paste(wgt,g,key)]] <<- data.table(market=m,weight=wgt,group=g,check=key,n=n,share=mean(zz$t),
             b0=b[1],b1=sum(b),delta=b[2],se0=sqrt(V[1,1]),se1=sqrt(sum(V)),se=sqrt(V[2,2]),
             seDistrict=sqrt(sum(r$s^2)),iqr=IQR(zz$vx),within_iqr=IQR(zz[t==1,vx]))
     r
   }
   r <- check("reference")
   if(g=="tide1000"){
     check("winsor",out="win")
     check("local_year",fe="cell+cq")
     check("site",fe="lsoa+dy+cq+near")
     within_sample <- dd[obs(fit(dd,m,7,rhs="vx+dx",fe="unit+dy+cq",v="iid"))]
     check("pc_common",within_sample)
     check("pc",within_sample,fe="unit+dy+cq",pc=TRUE)
     check("interacted",extra=c(paste0("t:",trimws(strsplit(controls(m),"[+]")[[1]])),"t:factor(year)","t:lriver","t:fh","t:lcoast"))
     check("minus_one",dd[area!=r[which.max(abs(s)),area]])
     check("minus_five",dd[!area%in%r[order(-abs(s))][1:5,area]])
     check("exclude_top",dd[vx<=quantile(vx,.99)])
   }
  }
 }
 fwrite(many(results),file.path(root,"cache",paste0("shore",m,".csv")))
}
for(m in c("Rentals","Sales"))follow(m)
