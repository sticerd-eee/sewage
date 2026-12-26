# Re-extract 1 km rainfall from the four-year vintage, validate the original vintage.
suppressPackageStartupMessages({library(ncdf4);library(data.table);library(arrow);library(dplyr)})
data.table::setDTthreads(1); arrow::set_cpu_count(1)
root <- here::here("docs","reports","2026-12-13-002-hedonic-audit")
inp <- function(...) here::here("data","processed","rainfall",...)
grid <- as.data.table(read_parquet(inp("site_group_rainfall_grid_lookup.parquet")))[is_center==TRUE]
stopifnot(!anyDuplicated(grid$site_id))
extract_month <- function(ym, vintage = "_v1_3_2") {
  path <- here::here("data","raw","haduk_rainfall",paste0("haduk_rainfall_data",vintage),paste0("rainfall_",ym,".nc"))
  n <- nc_open(path)
  on.exit(nc_close(n))
  stopifnot(ncatt_get(n,"time","units")$value == "hours since 1800-01-01 00:00:00",
            ncatt_get(n,"rainfall","units")$value == "mm")
  ix <- function(which,coord){
    b <- ncvar_get(n,paste0("projection_",which,"_coordinate_bnds"))
    stopifnot(all(diff(b[1,])==1000))
    as.integer((coord-b[1,1])%/%1000+1)
  }
  x <- ix("x",grid$easting); y <- ix("y",grid$northing)
  stopifnot(all(x==grid$x_idx),all(y==grid$y_idx))
  t <- ncvar_get(n,"time")
  days <- as.Date(as.POSIXct(t*3600,origin="1800-01-01",tz="UTC"))
  b <- ncvar_get(n,"time_bnds")
  stopifnot(all(format(days,"%Y_%m")==ym),all(b[2,]-b[1,]==24),all(b[1,]%%24==9))
  slab <- ncvar_get(n,"rainfall",start=c(min(x),min(y),1),
                    count=c(diff(range(x))+1,diff(range(y))+1,-1))
  r <- rep(seq_len(nrow(grid)),length(days))
  day <- rep(seq_along(days),each=nrow(grid))
  data.table(site_id=grid$site_id[r],date=days[day],
             rain=slab[cbind(x[r]-min(x)+1L,y[r]-min(y)+1L,day)])
}
months <- format(seq(as.Date("2021-01-01"),as.Date("2024-12-01"),by="month"),"%Y_%m")
rain <- rbindlist(lapply(months,function(m){message(m);extract_month(m)}))
stopifnot(nrow(rain)==1461L*nrow(grid),!anyDuplicated(rain,by=c("site_id","date")))
cal <- unique(rain[,.(date)])
cal[,year:=as.integer(format(date,"%Y"))]
cal[,quarter:=(as.integer(format(date,"%m"))-1L)%/%3L+1L]
rain[cal,on="date",`:=`(year=i.year,quarter=i.quarter)]
q <- rain[,.(days=.N,valid=sum(!is.na(rain)),mm=mean(rain),wet=mean(rain>=5),heavy=mean(rain>=15)),by=.(site_id,year,quarter)]
saveRDS(q,file.path(root,"cache","reliability_rain.rds"))
fwrite(q[,.(sites=.N,complete=sum(valid==days),rain_mm=mean(mm,na.rm=TRUE),
           wet_share=mean(wet,na.rm=TRUE),heavy_share=mean(heavy,na.rm=TRUE)),by=.(year,quarter)],
       file.path(root,"results","reliability_rain.csv"))
verify <- function(ym){
  d <- extract_month(ym,"")
  days <- unique(d$date)
  base <- open_dataset(inp("grid_rainfall_daily.parquet")) |>
    filter(date %in% days) |> collect() |> as.data.frame() |> as.data.table()
  raw <- merge(d,grid[,.(site_id,x_idx,y_idx)],by="site_id")
  updated <- rain[date %in% days]
  raw[base,on=c("x_idx","y_idx","date"),orig:=i.rainfall]
  raw[updated,on=c("site_id","date"),new:=i.rain]
  stopifnot(!anyDuplicated(base,by=c("x_idx","y_idx","date")))
  raw[,.(month=ym,n=.N,complete=sum(!is.na(rain)),miss_difference=sum(is.na(orig)!=is.na(rain)),
           max_error=max(abs(orig-rain),na.rm=TRUE),revision_mae=mean(abs(new-rain),na.rm=TRUE))]
}
check <- rbindlist(lapply(c("2021_01","2022_07","2023_12"),verify))
print(check)
fwrite(check,file.path(root,"results","reliability_rain_checks.csv"))
stopifnot(all(check$miss_difference==0),all(check$max_error<1e-8))
