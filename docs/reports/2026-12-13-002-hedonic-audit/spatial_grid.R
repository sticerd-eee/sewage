# Verify provider location strings and decode British National Grid squares by hand.
source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
extract <- function(y) {
  path <- here("data","raw","edm","events_and_annual_returns",sprintf("%d_annual_return_edm.xlsx",y))
  z <- many(lapply(readxl::excel_sheets(path),function(sheet){
    h <- names(readxl::read_xlsx(path,sheet=sheet,skip=1,n_max=0,.name_repair="minimal"))
    k <- grep("^Water Company|^Outlet Discharge NGR",h)
    stopifnot(length(k)==2L)
    cols <- rep("skip",length(h)); cols[k] <- "text"
    u <- as.data.table(readxl::read_xlsx(path,sheet=sheet,range=readxl::cell_limits(c(2,1),c(NA,length(h))),
                          col_types=cols,.name_repair="minimal"))
    setnames(u,c("company","raw"))
    u[!is.na(company),.(raw)]
  }))
  z[, `:=`(year=y,row=.I)]
  z
}
g <- many(lapply(2021:2024,extract))
pub <- as.data.table(read_parquet(input("spills","annual_returns.parquet")))
pub[,row:=as.integer(get(paste0("site_id_",year[1]))),by=year]
g <- pub[,.(year,row,og=as.character(outlet_discharge_ngr_og),clean=outlet_discharge_ngr)][g,on=c("year","row")]
stopifnot(nrow(g)==nrow(pub), !anyDuplicated(g,by=c("year","row")))
normal <- function(s) toupper(gsub("[[:space:]]","",sub("[,&/(].*$","",s)))
g[,raw_clean:=normal(raw)]
g[,exact:=fcoalesce(raw,"")==fcoalesce(og,"")]
print(g[,.(total=.N,same=sum(exact)),by=year])
cw <- as.data.table(read_parquet(input("spills","matched_events","site_group_crosswalk.parquet")))
lookup <- as.data.table(read_parquet(input("sites","annual_return_lookup.parquet")))
mem <- cw[year==2021,.(canonical=as.integer(strsplit(site_id_canonical_members,";",fixed=TRUE)[[1]])),by=site_id]
lu <- melt(lookup,id.vars="site_id",measure.vars=paste0("site_id_",2021:2024),value.name="row",na.rm=TRUE)
setnames(lu,"site_id","canonical")
lu[,year:=as.integer(sub("site_id_","",variable))]
g <- mem[lu,on="canonical"][g,on=c("year","row")]
stopifnot(nrow(g)==nrow(pub),!anyNA(g$site_id))
# Each grid letter skips I. The first names a 500 km square, the second a 100 km square.
parse_grid <- function(loc){
  z <- copy(loc)[grepl("^[A-HJ-Z]{2}([0-9]{6}|[0-9]{8}|[0-9]{10})$",ngr)]
  letters25 <- LETTERS[LETTERS!="I"]
  a <- match(substr(z$ngr,1,1),letters25)-1L
  b <- match(substr(z$ngr,2,2),letters25)-1L
  k <- (nchar(z$ngr)-2)/2
  z[,E:=1e5*(5*(a%%5)-10+b%%5)+as.numeric(substr(ngr,3,2+k))*10^(5-k)]
  z[,N:=1e5*(19-5*(a%/%5)-b%/%5)+as.numeric(substr(ngr,3+k,2+2*k))*10^(5-k)]
  z
}
loc <- parse_grid(cw)
stopifnot(nrow(loc)==cw[is.finite(easting)&is.finite(northing),.N],all(loc$E==loc$easting&loc$N==loc$northing))
g <- loc[,.(site_id,year,ngr)][g,on=c("site_id","year")]
g[,direct:=!is.na(ngr)&raw_clean==ngr&!is.na(raw_clean)]
g[,any_year:=!is.na(ngr)&ngr%in%raw_clean,by=site_id]
v <- g[,.(source_rows=.N,as_recorded=sum(exact),same_year_match=sum(direct),
     any_year_match=sum(any_year),invalid_point=sum(is.na(ngr))),by=year]
print(v)
setorder(loc,site_id,year)
ends <- loc[,.(east=first(E),north=first(N),e=last(E),n=last(N),labels=uniqueN(ngr)),by=site_id]
ends[,travel:=sqrt((east-e)^2+(north-n)^2)]
print(ends[,.(total=.N,change=sum(labels>1),moved=sum(travel>0),gt50=sum(travel>50),gt250=sum(travel>250),maximum=max(travel))])
stopifnot(g[exact==FALSE,.N]==1L, g[exact==FALSE,raw=="N/A" & is.na(og)])
# Allow multiple grid references in a single cell, plus non-breaking spaces.
g[,text:=gsub("[[:space:]\u00a0]","",toupper(fcoalesce(raw,"")))]
tokens <- regmatches(g$text,gregexpr("[A-HJ-Z]{2}(?:[0-9]{10}|[0-9]{8}|[0-9]{6})(?![0-9])",g$text,perl=TRUE))
t <- g[rep(seq_len(.N),lengths(tokens)),.(site_id,year,row)]
t[,ngr:=unlist(tokens)]
refs <- parse_grid(t)
q <- unique(refs[,.(site_id,ngr)])
found <- q[loc,on=c("site_id","ngr"),which=TRUE]
print(loc[is.na(found),.(site_id,year,ngr)])
loc[,supported:=!is.na(found)]
refs <- loc[,.(site_id,year,cx=E,cy=N)][refs,on=c("site_id","year")]
refs[,offset:=sqrt((E-cx)^2+(N-cy)^2)]
v <- loc[,.(decoded=.N,unsupported=sum(!supported),wrong_metre=sum(E!=easting|N!=northing)),by=year][v,on="year"]
v <- refs[,.(member_years=uniqueN(row),far_rows=uniqueN(row[which(offset>250)]),far_groups=uniqueN(site_id[which(offset>250)])),by=year][v,on="year"]
output(v,"spatial_grid")
far <- unique(refs[offset>250,site_id])
ends[,spread:=site_id%in%far]
output(ends[,.(groups=.N,changes=sum(labels>1),moved=sum(travel>0),gt50=sum(travel>50),
   gt250=sum(travel>250),gt10000=sum(travel>10000),maximum=max(travel)),by=spread],"spatial_moves")
# Rebuild the full membership of every control-complete near transaction from coordinates.
links <- function(d,sites){
  cells <- unique(d[,.(easting,northing)])
  cells[,cell:=(easting%/%250)*10000+northing%/%250]
  sites[,cell:=(x%/%250)*10000+y%/%250]
  h <- many(lapply(c(-10001,-10000,-9999,-1,0,1,9999,10000,10001),function(k)
      cells[sites[,.(cell=cell+k,site_id,x,y)],on="cell",nomatch=0L,allow.cartesian=TRUE][
          (easting-x)^2+(northing-y)^2<=250^2,.(easting,northing,site_id)]))
  unique(h)[d[,.(id,easting,northing)],on=c("easting","northing"),nomatch=0L,allow.cartesian=TRUE][,.(id,site_id)]
}
out <- list()
for(m in markets){
  d <- readRDS(cache(m))
  p <- readRDS(cache(paste0("pairs",m)))[id%in%d$id,.(id,site_id)]
  now <- links(d,ends[,.(site_id,x=e,y=n)])
  first <- links(d,ends[,.(site_id,x=east,y=north)])
  stopifnot(nrow(p)==nrow(now),fsetequal(p,now))
  changed <- union(fsetdiff(now,first)$id,fsetdiff(first,now)$id)
  member <- links(d,unique(refs[site_id%in%far,.(site_id,x=E,y=N)]))
  risky <- union(now[site_id%in%far,id],member$id)
  wide <- ends[travel>250,site_id]
  danger <- union(now[site_id%in%wide,id],first[site_id%in%wide,id])
  z <- read_market(m)
  for(key in c("All","Unchanged set","No shifts over 250m","No dispersed groups","Both screens","No group 12871")){
    omit <- switch(key,All=integer(),"Unchanged set"=changed,"No shifts over 250m"=danger,
      "No dispersed groups"=risky,"Both screens"=union(risky,changed),"No group 12871"=now[site_id==12871,id])
    for(s in c(1,5,7)){
      selected <- z[!id%in%omit]
      f <- fit(selected,m,s)
      contrast <- IQR(selected$x[obs(f)])
      out[[length(out)+1L]] <- cbind(data.table(market=m,spec=s,screen=key,links=nrow(now),
         affected=sum(d$id%in%omit),known_affected=sum(z$id%in%omit),iqr=contrast),stat(f))
    }
  }
}
output(many(out),"spatial_stable")
print(v)
print(many(out)[spec==7])
