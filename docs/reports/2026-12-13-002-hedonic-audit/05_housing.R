source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
# Compare composite signatures in provider files, distinguishing multiplicity
# from identity. Nothing address-level or row-level leaves the private cache.
set.seed(38122)
raw <- function(...) here("data","raw",...)
read_sales <- function(year) {
 x <- fread(raw("land_registry",paste0("pp-",year,".csv")),header=FALSE,
            select=c(2:7,15,16),colClasses="character",showProgress=FALSE)
 setnames(x,c("price","date","postcode","property_type","old_new","duration","ppd_category","record_status"))
 x[, `:=`(postcode=gsub(" ","",postcode),date=as.IDate(substr(date,1,10)),price=as.numeric(price))]
 x
}
read_listings <- function(file){
 fields <- paste0("zp.",c("Postcode","PropertyType","Bedrooms","Bathrooms","ListingCreated","ListingPrice","LatestToRent","Rented"))
 u <- fread(raw("zoopla",file),select=fields,colClasses="character",na.strings=c("","NA"),showProgress=FALSE)
 setnames(u,fields,c("postcode","property_type","bedrooms","bathrooms","listing_created","price","latest_to_rent","rented"))
 u[, `:=`(postcode=gsub(" ","",postcode),price=as.numeric(price),date=as.IDate(fcoalesce(rented,latest_to_rent)))]
 u <- u[date>=as.IDate("2021-01-01")&date<as.IDate("2024-01-01")&is.finite(price)]
 codes <- c(DETACHED="D","SEMI-DETACHED"="S",TERRACED="T",FLAT="F",BUNGALOW="B")
 u[, `:=`(property_type=unname(codes[toupper(trimws(property_type))]),bedrooms=as.numeric(bedrooms),
      bathrooms=as.numeric(bathrooms),rented=as.IDate(rented),listing_created=as.IDate(listing_created),latest_to_rent=as.IDate(latest_to_rent))]
 u
}
ons <- fread(raw("geography","uk_postcodes","2602_uk_postcodes.csv"),select=c("pcds","east1m","north1m","gridind","lat","long"),showProgress=FALSE)
ons[,postcode:=gsub(" ","",pcds)]
loc <- as.data.table(read_parquet(input("spills","matched_events","site_group_crosswalk.parquet")))
loc <- loc[!is.na(ngr)&is.finite(easting)&is.finite(northing)][order(-year)][!duplicated(site_id)]
cases <- tally <- tails <- list()
distribution <- function(x,key,m) {
  probs <- c(0,.001,.005,.01,.05,.25,.5,.75,.95,.99,.995,.999,1)
  data.table(market=m,population=key,n=length(x),p=probs,value=as.numeric(quantile(x,probs,na.rm=TRUE)))
}
for(m in markets){
 sale <- m=="Sales"
 d <- readRDS(cache(m))
 d[,property_type:=as.character(property_type)]
 if(sale) d[, `:=`(old_new=as.character(old_new),duration=as.character(duration))]
 for(k in intersect(names(d),c("date","listing_created","latest_to_rent","rented")))set(d,j=k,value=as.IDate(d[[k]]))
 u <- if(sale)many(lapply(2021:2024,read_sales)) else many(lapply(c("rentals_safeguarded_2014-2022.csv","rentals_safeguarded_2023.csv"),read_listings))
 print(c(m,nrow(u)))
 fields <- names(u)
 d[,matches:=u[d,on=fields,.N,by=.EACHI]$N]
 z <- ons[d,on="postcode"]
 stopifnot(nrow(z)==nrow(d))
 d[,grid_ok:=z$east1m==easting&z$north1m==northing&z$gridind==quality&
        abs(z$lat-latitude)<1e-5&abs(z$long-longitude)<1e-5]
 a <- readRDS(cache(paste0("score",m,7)))
 d[,influence:=abs(a$rx*a$u)[match(id,a$id)]]
 d[,leverage:=a$rx[match(id,a$id)]^2]
 r <- readRDS(cache(paste0("rebuild",m)))
 d[,exposure_ok:= (is.na(x)&r$blocked[match(id,r$id)])|(!is.na(x)&abs(r$rebuilt[match(id,r$id)]-x)<1e-9)]
 known <- d[is.finite(x)]
 tails[[m]] <- many(list(distribution(u$price,"Raw dated",m),distribution(d$price,"Near + controls",m),
                         distribution(known$price,"Known",m)))
 # Flag values compatible with rounding a multiple of £25 per month to weekly GBP.
 round_rate <- function(y) mean(abs(y-round(round(y*52/300)*300/52))<1e-5)
 early <- d[yq==1&!is.na(x)]
 q <- rbindlist(list(
    ordinary=known[price>=quantile(price,.25)&price<=quantile(price,.75)][sample(.N,40)],
    high=head(known[order(-price)],25),low=head(known[order(price)],25),spills=head(known[order(-x)],25),
    unknown=d[is.na(x)][sample(.N,35)],early=early[sample(.N,35)],
    influence=head(known[order(-influence)],25),leverage=head(known[order(-leverage)],25),
    boundary=head(known[order(-min_distance)],20),zero=known[x==0][sample(.N,20)]),idcol="stratum")
 pairs <- readRDS(cache(paste0("pairs",m)))[id%in%q$id]
 ids <- split(pairs$site_id,pairs$id)
 q[,set_ok:=vapply(seq_len(.N),function(i){
    dis <- (loc$easting-easting[i])^2+(loc$northing-northing[i])^2
    setequal(ids[[id[i]]],loc$site_id[dis<=250^2])
 },logical(1))]
 saveRDS(q[,.(stratum,id,matches,grid_ok,exposure_ok,set_ok)],cache(paste0("cases",m)))
 cases[[m]] <- q[,.(market=m,n=.N,raw=sum(matches>0),unique_raw=sum(matches==1),coordinates=sum(grid_ok),
                    exact_set=sum(set_ok),exposure=sum(exposure_ok)),by=stratum]
 d[,class:=if(sale) paste(ppd_category,property_type) else ifelse(is.na(rented),"Fallback","Marked")]
 d[,tail:=fcase(price<=if(sale)10000 else 40,"Low",price>=if(sale)1e7 else 5000,"High",default="Other")]
 tally[[m]] <- d[,.(market=m,n=.N,raw_match=sum(matches>0),ambiguous=sum(matches>1),coordinates=sum(grid_ok),
      min_price=min(price),median_price=median(price),max_price=max(price),
      weekly_grid=if(sale) NA_real_ else round_rate(price)),by=.(known=is.finite(x),class,tail)]
 print(cases[[m]])
 # Raw-key exceptions and high values kept privately for investigation.
 saveRDS(d[matches==0|!grid_ok|tail!="Other",.(id,matches,grid_ok,price,class)],cache(paste0("exceptions",m)))
 rm(u);gc()
}
output(many(cases),"strata");output(many(tally),"housing");output(many(tails),"distribution")

