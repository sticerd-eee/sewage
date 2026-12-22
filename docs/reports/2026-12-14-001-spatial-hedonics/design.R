source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","common.R"))
geo <- function(){
 a <- NULL
 for(k in c("hydro","size","terrain","history","land")){
  b <- as.data.table(read_parquet(file.path(root,"cache",paste0(k,".parquet"))))
  if(is.null(a)) a <- b else {
   stopifnot(all(a$easting==b$easting),all(a$northing==b$northing))
   a <- cbind(a,b[,!c("easting","northing")])
  }
 }
 stopifnot(!anyDuplicated(a,by=c("easting","northing")),!anyNA(a))
 a
}
load_data <- function(m,rad,pool="eligible"){
 d <- readRDS(cache(paste0(m,rad)))
 if(pool=="shared") for(h in setdiff(c(250,500,1000),rad)) d <- d[id%in%readRDS(cache(paste0(m,h)))$id]
 if(pool!="all") d <- d[country=="England"&!is.na(high)]
 d <- geo()[d,on=.(easting,northing)]
 stopifnot(!anyNA(d$river))
 d[, avg:=expw/sumexp]
 d
}
groups <- list(
  layout=c("ldist","c50","c100","c200","multi","several"),
  river=c("lriver","v50","v100","v250","v500","v1000"),
  size=c("lbasin10","lbasin100","lbasin1000","lbig_river","lwater","major250"),
  coast=c("lcoast","tide250","tide1000"),
  flood=c("fh","fm","fl","ground"),
  history=c("past_r","past_s","past_d","past_o"),
  terrain=c("height","slope_pct","relief","lowland","steep"),
  green=c("lpark","lwood","park150","wood150"),
  works=c("lplant","lworks","treat500"),
  transport=c("lroad","lrail","road100","rail100"),
  industry=c("lindustrial","ind200"))
prepare_controls <- function(d){
 for(k in c("dist","river","basin10","basin100","basin1000","big_river","water","coast","park","wood","plant","works","road","rail","industrial"))
  set(d,j=paste0("l",k),value=log1p(d[[k]]/50))
 d[, `:=`(c50=dist<=50,c100=dist<=100,c200=dist<=200,multi=nsite>=2,several=nsite>=3,
          v50=river<=50,v100=river<=100,v250=river<=250,v500=river<=500,v1000=river<=1000,
          major250=basin100<=250,tide250=coast<=250,tide1000=coast<=1000,
          fh=high>0,fm=high==0&med>0,fl=high+med==0&low>0,ground=gw=="Possible",
          past_r=fluvial>0,past_s=sea>0,past_d=drain>0,past_o=other>0,
          lowland=height<=10,steep=slope_pct>=5,park150=park<=150,wood150=wood<=150,
          treat500=pmin(plant,works)<=500,road100=road<=100,rail100=rail<=100,ind200=industrial<=200)]
 for(j in names(d)[sapply(d,is.logical)])set(d,j=j,value=as.numeric(d[[j]]))
 invisible(d)
}
weights <- c(x="nsite",expw="sumexp",idw="matched",floor10="sumfloor",avg="sumexp")
blocks <- function(w,current){
 a <- c(list(weight=unname(weights[w])),if(w!="x")list(count="nsite"),groups)
 if(w=="rings")a <- c(list(weight=grep("^n[0-9]",names(current),value=TRUE)),groups)
 a
}
# Scalar or joint FWL score covariance with the project's fixest Conley convention.
spatial <- function(d){
 id <- fixest::to_integer(lat_cell=d$latitude,lon_cell=d$longitude,sorted=TRUE,add_items=TRUE,items.list=TRUE,multi.df=TRUE)
 loc <- id$items
 lat <- loc[[1]]*pi/180;lon <- loc[[2]]*pi/180
 function(z,km=1){
  sc <- fixest:::cpp_tapply_sum(length(lat),as.matrix(z),id$x)
  fixest:::cpp_vcov_conley(sc,lon,lat,distance=2,cutoff=km,nthreads=1)
 }
}
