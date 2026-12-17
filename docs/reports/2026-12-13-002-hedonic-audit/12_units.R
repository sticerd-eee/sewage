source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
# Independently recheck rental counts at the complete post-cleaning grain.
# Exclude the save-file index, extra address lines and batch labels.
read_one <- function(f) {
 u <- fread(f,drop=c("zp.Address4","zp.Address5","zp.Address6","cdrc.File"),showProgress=FALSE)
 if("V1"%in%names(u))u[,V1:=NULL]
 u[,date:=fcoalesce(as.IDate(zp.Rented),as.IDate(zp.LatestToRent))]
 u <- u[date>=as.IDate("2021-01-01")&date<as.IDate("2024-01-01")&is.finite(zp.ListingPrice)]
 u[,zp.PropertyType:=toupper(trimws(zp.PropertyType))]
 u[!zp.PropertyType%in%c("TERRACED","FLAT","BUNGALOW","DETACHED","SEMI-DETACHED"),zp.PropertyType:=NA_character_]
 u[,zp.Postcode:=gsub(" ","",zp.Postcode)]
 u
}
u <- many(lapply(list.files(here("data","raw","zoopla"),"^rentals.*csv$",full.names=TRUE),read_one))
stopifnot(ncol(u)==17L)
u[,dup:=duplicated(u)]
u[,yr:=as.integer(format(date,"%Y"))]
w <- u[,.(raw=.N,removed=sum(dup),unique=sum(!dup)),by=yr]
processed <- as.data.table(read_parquet(input("zoopla/zoopla_rentals.parquet"),col_select="rented_est"))
w[,published:=processed[, .N,by=.(yr=as.integer(format(rented_est,"%Y")))][w,on="yr",N]]
output(w,"dedup")
print(w)
# Rounding conventions consistent with integer GBP weekly prices:
# compare the exact monthly-25 lattice to nearby integer shifts.
z <- read_market("Rentals")
grid <- many(lapply(-2:2,function(sh){
  z[,.(shift=sh,n=.N,share=mean(abs(price+sh-round(round((price+sh)*52/300)*300/52))<1e-6)),
    by=.(year,confirmed=!is.na(rented))]
}))
output(grid,"units")

