source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","design.R"))
inland <- as.data.table(read_parquet(here("docs","reports","2026-12-09-001-public-attention-updown-river","cache","signed_inland_pairs.parquet")))
stopifnot(!anyDuplicated(inland,by=c("site_id","easting","northing")),all(sign(inland$signed_dist_m)==inland$direction))
get_links <- function(m,rad,d){
 sale <- m=="Sales"
 k <- if(sale)"house_id" else "rental_id"
 f <- if(sale)"prior_to_sale_site_group_pairs" else "prior_to_rental_site_group_pairs"
 a <- as.data.table(as.data.frame(dplyr::collect(dplyr::select(open_dataset(input("analysis_datasets","cross_section",tolower(m),f,paste0("radius=",rad))),
         dplyr::all_of(c(k,"site_id","distance_m","spill_count_weekly_avg","spill_hrs_weekly_avg"))))))
 setkeyv(a,NULL)
 setnames(a,k,"id")
 a <- d[,.(id,easting,northing)][a,on="id",nomatch=0L]
 stopifnot(nrow(a)==sum(d$nsite),uniqueN(a$id)==nrow(d))
 a[inland,on=.(site_id,easting,northing),`:=`(flow=i.direction,path=i.dist_river_m,euclid=i.euclid_m)]
 print(a[!is.na(flow),.(links=.N,max_diff=max(abs(distance_m-euclid)),matched=mean(abs(distance_m-euclid)<1e-4))])
 stopifnot(all(abs(a$distance_m-a$euclid)<1e-4,na.rm=TRUE))
 a
}
run <- function(m,rad){
 d <- load_data(m,rad)
 prepare_controls(d)
 p <- get_links(m,rad,d)
 # Split joint exposure into flow directions and a residual component.
 p[, `:=`(u=as.numeric(!is.na(flow)&flow==-1),v=as.numeric(!is.na(flow)&flow==1),w=2^(-distance_m/100))]
 a <- p[,.(ux=sum(u*spill_count_weekly_avg),dx=sum(v*spill_count_weekly_avg),
         ue=sum(u*w*spill_count_weekly_avg),de=sum(v*w*spill_count_weekly_avg),nu=sum(u),nd=sum(v),
         wu=sum(w*u),wd=sum(w*v),hours=sum(spill_hrs_weekly_avg),eh=sum(w*spill_hrs_weekly_avg),
         ulen=sum(u*log1p(path/50),na.rm=TRUE),dlen=sum(v*log1p(path/50),na.rm=TRUE),
         direct=site_id[which.min(distance_m)]),by=id]
 d <- a[d,on="id"]
 stopifnot(!anyNA(d$nu),max(abs(d$hours-d$spill_hrs_weekly_avg))<1e-7)
 res <- list()
 for(wgt in c("x","expw")){
  a <- unlist(blocks(wgt,d),use.names=FALSE)
  if(wgt=="x")d[, `:=`(xup=ux,xdown=dx,alt=hours)] else d[, `:=`(xup=ue,xdown=de,alt=eh)]
  d[,unmapped:=get(wgt)-xdown-xup]
  df <- d[nu+nd>0]
  cat(m,rad,wgt,nrow(df),"\n")
  stopifnot(all(df$river<251))
  for(test in c("connected","single","both_sides","hours","outer")){
    if(test=="outer" && (rad==250 || wgt!="x"))next
    fe <- fixed[7]
    adj <- a
    if(test=="hours"){
      z <- d;vars <- "alt"
    }else if(test=="outer"){
      z <- d
      z[,inner:=x-r500]
      vars <- c("r500","inner")
      adj <- c(a,"n500")
    }else{
      z <- df
      adj <- c(a,"nu","nd","ulen","dlen",if(wgt!="x")c("wu","wd"))
      vars <- c("xdown","xup")
      if(test=="connected")adj <- c(adj,"unmapped") else{
        z <- z[nsite==1]
        if(test=="both_sides"){
         z <- z[,if(uniqueN(nd)==2).SD,by=direct]
         fe <- "lsoa+dy+cq+direct"
        }
      }
    }
    f <- fit(z,m,7,rhs=paste(vars,collapse="+"),add=adj,fe=fe,v="iid")
    zz <- z[obs(f)]
    ix <- match(vars,names(coef(f)))
    n <- nrow(zz)
    V <- spatial(zz)(f$scores%*%(f$cov.iid/f$sigma2)[,ix,drop=FALSE]*sqrt(n/(n-f$nparams)))
    se <- sqrt(diag(V))
    b <- unname(coef(f)[ix])
    res[[paste(wgt,test)]] <- data.table(market=m,radius=rad,weight=wgt,test=test,n=n,
       b1=b[1],se1=se[1],b2=b[2],se2=se[2],delta=b[1]-b[2],
       se=if(length(b)==2)sqrt(sum(diag(V))-2*V[1,2]) else NA_real_,iqr=IQR(zz[[vars[1]]]),
       down=sum(zz$nd>0),up=sum(zz$nu>0))
  }
 }
 fwrite(many(res),file.path(root,"cache",paste0("mechanism",m,rad,".csv")))
}
for(m in c("Rentals","Sales")) for(rad in c(250,500))run(m,rad)
