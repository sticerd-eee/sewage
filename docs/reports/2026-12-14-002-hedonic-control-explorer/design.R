source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","design.R"))
suppressPackageStartupMessages(library(dplyr))
base_dir <- here("docs","reports","2026-12-14-002-hedonic-control-explorer")
path <- function(...) file.path(base_dir,...)
source(path("definitions.R"))
dyn.load(path("cache","scores.so"))
stopifnot(packageVersion("fixest")=="0.14.1")
cells <- expand.grid(ti=seq_along(time_fe),li=seq_along(loc_fe))
cells <- cells[!mapply(skip,names(loc_fe)[cells$li],names(time_fe)[cells$ti]),]
stopifnot(nrow(cells)==52)
measures <- c("x","expw","idw")
radii <- c(250L,500L,1000L)
coverage <- fread(file.path(root,"results","coverage.csv"))[,.(market,radius,joined)]
checkpoint <- function(rad,...){
 stopifnot(length(rad)==1L,rad%in%radii)
 file.path(path("cache"),if(rad==250L)"." else as.character(rad),...)
}
fe <- function(i)fe_str(loc_for(names(loc_fe)[cells$li[i]],names(time_fe)[cells$ti[i]]),time_fe[[cells$ti[i]]])
trend <- function(i)cells$ti[i]%in%2:3
pc_names <- function(m)strsplit(controls(m)," + ",fixed=TRUE)[[1]]
block_list <- function(pc,w)list(pc,unique(c("nsite",unname(weights[w]))),groups$layout,
    groups$river,groups$size,groups$coast,c(groups$flood,groups$history,groups$terrain),
    c(groups$green,groups$works,groups$transport,groups$industry))
switches <- lapply(0:255,function(s)which(as.logical(intToBits(s)[1:8])))
formula_grid <- function(i,w,terms=character()){
 as.formula(paste("log_price ~",paste(c(w,if(trend(i))"trend",terms),collapse="+"),fe(i)))
}
# Retain the same observation IDs at every control setting before singleton removal.
load_market <- function(m,pool="eligible",rad=250L){
 stopifnot(rad%in%radii)
 d <- load_data(m,rad,pool)
 prepare_controls(d)
 id <- if(m=="Sales")"house_id" else "rental_id"
 setnames(d,"id",id)
 table <- if(m=="Sales") "transactions/sales.parquet" else "transactions/rentals.parquet"
 mo <- read_parquet(input(table),col_select=all_of(c(id,"month_id","qtr_id")))
 ix <- match(d[[id]],mo[[id]])
 stopifnot(!anyDuplicated(mo[[id]]),!anyNA(ix),all(mo$qtr_id[ix]==d$qtr_id))
 d[,ym:=mo$month_id[ix]]
 d[, `:=`(lad=sub(" [0-9]{3}[A-Z]$","",lsoa),cm=(ym-1L)%%12L+1L)]
 d[,property:=property_ids(d,id,tolower(m))]
 keep <- unique(c("log_price","lad","msoa","lsoa","year","ym","yq","cq","cm","latitude","longitude",
           "trend","property","spill_count_weekly_avg",measures,"matched","sumexp",unlist(block_list(pc_names(m),"x"))))
 d <- as.data.frame(d[,..keep])
 stopifnot(!anyDuplicated(names(d)),all(d$x==d$spill_count_weekly_avg),
   all((d$x>0)==(d$expw>0)),all((d$x>0)==(d$idw>0)))
 if(pool=="eligible")stopifnot(!anyNA(d),identical(nrow(d),coverage[market==m&radius==rad,joined]))
 d
}
graph <- function(d){
 key <- fixest::to_integer(lat_cell=d$latitude,lon_cell=d$longitude,sorted=TRUE,add_items=TRUE,items.list=TRUE,multi.df=TRUE)
 a <- key$items$lat_cell*pi/180
 b <- key$items$lon_cell*pi/180
 stopifnot(!is.unsorted(a),max(abs(a))<1.065)
 pairs <- .Call("neighbours",a,b)
 # Compare the precomputed pair list directly to fixest's own distance routine.
 for(x in list(rep(1,length(a)),sin(seq_along(a)*.67),cos(seq_along(a)*.29))){
    got <- sum(x*x)+2*sum(x[pairs[,1]+1]*x[pairs[,2]+1])
    target <- fixest:::cpp_vcov_conley(matrix(x),b,a,2,1,1)[1]
    if(abs(got-target)>1e-6)stop(sprintf("Conley graph %.10f vs %.10f",got,target))
 }
 list(index=key$x-1L,size=length(a),edges=pairs)
}
