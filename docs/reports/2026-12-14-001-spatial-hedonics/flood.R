source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","design.R"))
dr <- as.data.table(read_parquet(file.path(root,"cache","drainage.parquet")))
stopifnot(!anyDuplicated(dr,by=c("easting","northing")))
compute <- function(m,rad){
 all <- load_data(m,rad,"all")
 all <- dr[all,on=.(easting,northing)]
 stopifnot(!anyNA(all$peak))
 prepare_controls(all)
 all[, `:=`(peak_log=log1p(peak), local_log=log1p(local),water_grid=as.numeric(!land),
            handlog=log1p(pmax(hand,0)),bottom=as.numeric(hand<=2),valley=as.numeric(hand<=5),
            wet=log1p(peak)/(slope_pct+1),to_sea=as.numeric(sea_out))]
 core <- all[country=="England"&!is.na(high)]
 sub <- core[is.finite(hand)]
 cov <- data.table(market=m,radius=rad,all=nrow(all),england=all[country=="England",.N],joined=nrow(core),drained=nrow(sub),
              high=mean(core$fh),prior_river=mean(core$past_r),prior_sea=mean(core$past_s),prior_drain=mean(core$past_d),
              prior_any=mean(core$past_r+core$past_s+core$past_d+core$past_o>0),lowhand=mean(sub$bottom),
              risk_low=mean(sub[bottom==1,fh]),risk_high=mean(sub[hand>5,fh]))
 fwrite(cov,file.path(root,"cache",paste0("coverage",m,rad,".csv")))
 print(cov)
 if(rad==1000)return(NULL)
 one <- function(w){
  adj <- unlist(blocks(w,core),use.names=FALSE)
  pl <- c("local_log","peak_log","water_grid","wet")
  rs <- c("handlog","bottom","valley","to_sea")
  fit1 <- function(step,z,add){
    f <- fit(z,m,7,rhs=w,add=add,v="iid")
    n <- nobs(f)
    i <- match(w,names(coef(f)))
    score <- f$scores%*%(f$cov.iid/f$sigma2)[,i]*sqrt(n/(n-f$nparams))
    data.table(market=m,radius=rad,weight=w,check=step,n=n,b=unname(coef(f)[i]),
               se=sqrt(spatial(z[obs(f)])(score)[1,1]),iqr=IQR(z[[w]][obs(f)]))
  }
  noea <- setdiff(adj,c(groups$flood,groups$history))
  many(list(fit1("all",all,NULL),fit1("all_noea",all,noea),fit1("core_noea",core,noea),
       fit1("runoff",core,c(adj,pl)),fit1("routed",sub,adj),fit1("hand",sub,c(adj,rs)),
       fit1("joint",sub,c(adj,rs,pl))))
 }
 fwrite(many(lapply(c("x","expw"),one)),file.path(root,"cache",paste0("flood",m,rad,".csv")))
}
for(m in c("Rentals","Sales")) for(rad in c(250,500,1000))compute(m,rad)
