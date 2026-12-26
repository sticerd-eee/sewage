# Independent occupancy counter, using UTC seconds and half-open intervals.
source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
annual_source <- function(y) {
 f <- here("data","raw","edm","events_and_annual_returns",sprintf("%d_annual_return_edm.xlsx",y))
 sheets <- readxl::excel_sheets(f)
 stopifnot(length(sheets)==10L)
 rows <- many(lapply(sheets,function(sheet){
   h <- names(readxl::read_xlsx(f, sheet=sheet, skip=1, n_max=0,.name_repair="minimal"))
   col <- function(s) {
     z <- grep(s,h,ignore.case=TRUE)
     stopifnot(length(z)==1L)
     z
   }
   comp <- col("^Water Company")
   hrs <- col("^Total Duration")
   freq <- col("^Counted spills")
   fmt <- rep("skip",length(h))
   fmt[comp] <- "text"
   fmt[c(hrs,freq)] <- "numeric"
   stopifnot(comp<hrs,hrs<freq)
   # Numeric coercion deliberately recodes NA tokens, '-' and invalid cells as NA.
   a <- as.data.table(suppressWarnings(readxl::read_xlsx(f,sheet=sheet,
                                          range=readxl::cell_limits(c(2,1),c(NA,length(h))),
                                          col_types=fmt,.name_repair="minimal")))
   setnames(a,c("owner","raw_hours","raw_count"))
   if(grepl("hh:mm:ss",h[hrs],ignore.case=TRUE))a[,raw_hours:=24*raw_hours]
   a[!is.na(owner)]
 }))
 rows[,year:=y]
 rows[,annual_row:=.I]
 rows[owner=="Dwr Cymru Welsh Water",owner:="Welsh Water"]
 rows
}
different <- function(a,b,epsilon=1e-6) xor(is.na(a),is.na(b))|(!is.na(a)&!is.na(b)&abs(a-b)>epsilon)
a <- many(lapply(2021:2024,annual_source))
published <- as.data.table(read_parquet(input("spills","annual_returns.parquet")))
lookup <- as.data.table(read_parquet(input("sites","annual_return_lookup.parquet")))
published[,annual_row:=as.integer(get(paste0("site_id_",year[1]))),by=year]
a <- published[a,on=c("year","annual_row")]
stopifnot(nrow(a)==nrow(published),!anyNA(a$water_company),all(a$owner==a$water_company))
output(a[,.(rows=.N,raw_count_missing=sum(is.na(raw_count)),raw_hours_missing=sum(is.na(raw_hours)),
            raw_count_sum=sum(raw_count,na.rm=TRUE),raw_hours_sum=sum(raw_hours,na.rm=TRUE),
            count_mismatch=sum(different(raw_count,spill_count_ea)),
            hours_mismatch=sum(different(raw_hours,spill_hrs_ea))),
         by=.(year,water_company)],"events_workbooks")
cw <- as.data.table(read_parquet(input("spills","matched_events","site_group_crosswalk.parquet")))
stopifnot(!anyDuplicated(cw,by=c("site_id","year")))
members <- cw[year==2021,.(canonical=as.integer(strsplit(site_id_canonical_members,";",fixed=TRUE)[[1]])),by=site_id]
stopifnot(!anyDuplicated(members$canonical),setequal(members$canonical,lookup$site_id))
lu <- melt(lookup,id.vars="site_id",measure.vars=paste0("site_id_",2021:2024),
           value.name="annual_row",na.rm=TRUE)
setnames(lu,"site_id","canonical")
lu[,year:=as.integer(sub("site_id_","",variable))]
lu <- members[lu,on="canonical"]
a <- lu[a,on=c("year","annual_row")]
stopifnot(nrow(a)==nrow(published),!anyNA(a$site_id))
# Test the published event-to-group assignment using a direct annual ID join
# before relying on any fuzzy names. Only 2023–24 have IDs in these returns.
id <- a[year>=2023 & !is.na(unique_id),.(water_company,year,unique_id,direct=site_id)]
stopifnot(!anyDuplicated(id,by=c("water_company","year","unique_id")))
matched_id <- open_dataset(input("spills","matched_events","spill_events_matched.parquet")) |>
  dplyr::filter(year>=2023L) |>
  dplyr::select(water_company,year,unique_id,site_id) |>
  dplyr::collect() |> as.data.frame() |> as.data.table()
unmatched_id <- open_dataset(input("spills","matched_events","spill_events_unmatched.parquet")) |>
  dplyr::filter(year>=2023L) |>
  dplyr::select(water_company,year,unique_id) |>
  dplyr::collect() |> as.data.frame() |> as.data.table()
idt <- many(list(matched_id,unmatched_id))[,.(intervals=.N),by=.(water_company,year,unique_id,site_id)]
idt <- id[idt,on=c("water_company","year","unique_id")]
output(idt[,.(intervals=sum(intervals),direct=sum(intervals[!is.na(direct)]),
  direct_unmatched=sum(intervals[!is.na(direct)&is.na(site_id)]),
  disagree=sum(intervals[!is.na(direct)&!is.na(site_id)&site_id!=direct])),
  by=.(water_company,year)][order(year,water_company)],"events_id")
rm(matched_id,unmatched_id)
# A group can have an observed sum even when some reporting members lack values.
aggregate_ea <- function(x) if(all(is.na(x)))NA_real_ else sum(x,na.rm=TRUE)
g <- a[,.(reported=.N,raw_hours=aggregate_ea(raw_hours),raw_count=aggregate_ea(raw_count),
          incomplete=anyNA(raw_count)|anyNA(raw_hours)), by=.(site_id,year)]
cw <- g[cw,on=c("site_id","year")]
cw[,raw_status:=fcase(is.na(reported),"absent",is.na(raw_count)&is.na(raw_hours),"reported_na",
                      raw_hours>0|raw_count>0,"reported_positive",default="reported_zero")]
output(cw[,.(groups=.N,covered=sum(!is.na(reported)),
  count_mismatch=sum(different(raw_count,spill_count_ea)),hours_mismatch=sum(different(raw_hours,spill_hrs_ea)),
  status_mismatch=sum(raw_status!=annual_status),outlet_mismatch=sum(fcoalesce(reported,0L)!=n_outlets_reporting)),
  by=year],"events_crosswalk")
# Advance through occupied blocks one at a time. If an entire next day is
# empty, restart at the next observed discharge. Assumes sorted positive spans.
blocks <- function(s,e,stamp=FALSE) {
 n <- length(s)
 if(n==0L)return(if(stamp)numeric() else 0L)
 if(stamp)ticks <- numeric(1500L)
 j <- 1L
 k <- 0L
 last <- -Inf
 left <- s[1L]
 width <- 43200
 repeat {
   right <- left+width
   if(stamp)first <- if(last>left)left else s[j]
   while(j<=n && s[j]<right){
     if(e[j]>last)last <- e[j]
     j <- j+1L
   }
   if(last>left) {
     k <- k+1L
     if(stamp)ticks[k] <- first
     left <- right
     width <- 86400
   } else if(j>n)break else {
     left <- s[j]
     width <- 43200
   }
 }
 if(stamp)ticks[seq_len(k)] else k
}
checks <- list(c(0,12,1),c(0,12+1/3600,2),c(0,60,3),c(0,1,12,13,2),
               c(0,1,36,49,3),c(0,1,36-1/3600,49,3),c(0,1,36,47,2),c(0,1,36-1/3600,47,3),
               c(0,50,5,6,36,40,3),c(0,1,10,11,40,41,2))
for(k in checks) {
  h <- matrix(head(k,-1)*3600,nrow=2)
  stopifnot(blocks(h[1,],h[2,])==tail(k,1))
}
stopifnot(blocks(numeric(),numeric())==0)
ev <- as.data.table(read_parquet(input("spills","matched_events","spill_events_matched.parquet"),
                                 col_select=c("site_id","year","start_time","end_time")))
jan <- as.numeric(as.POSIXct(paste0(2021:2025,"-01-01"),tz="UTC"))
ev[,':='(s=pmax(as.numeric(start_time),jan[year-2020L]),e=pmin(as.numeric(end_time),jan[year-2019L]))]
stopifnot(all(ev$s<ev$e))
setorder(ev,site_id,year,s)
t <- ev[,{
 keep <- round(e-s,3)>=60
 .(intervals=.N,n=blocks(s,e),n_round=blocks(round(s),round(e)),
   n_min=blocks(s[keep],e[keep]),short=sum(!keep),hours=sum(e-s)/3600,
   overlap=sum(s<shift(cummax(e),fill=-Inf)))
},by=.(site_id,year)]
cw <- t[cw,on=c("site_id","year")]
stopifnot(all(is.na(cw$intervals)==(cw$matched_event_count==0)))
cw[is.na(intervals)&annual_status=="reported_zero",':='(n=0L,n_min=0L,n_round=0L,hours=0)]
agg <- as.data.table(read_parquet(input("spills","site_group_spills_yearly.parquet")))
cw <- agg[,.(site_id,year,spill_count_yr,spill_hrs_yr)][cw,on=c("site_id","year")]
cw[,usable:=annual_status=="reported_zero"|(annual_status=="reported_positive" & matched_event_count>0)]
cw[,clean:=usable & n_outlets==1 & !is.na(raw_count) & !is.na(raw_hours)]
cw[,conflict:=usable & (abs(raw_count-n)>1 | abs(raw_hours-hours)>1 |
               is.na(raw_count) | is.na(raw_hours) | n_outlets>1)]
cw[,partial:=usable & (n_outlets>n_outlets_reporting|incomplete)]
summarise_feed <- function(v) v[,.(groups=.N,intervals=sum(intervals,na.rm=TRUE),
    absent=sum(annual_status=="absent"),unknown=sum(annual_status=="reported_na"),
    missing_positive=sum(annual_status=="reported_positive"&is.na(intervals)),
    zero_with_events=sum(annual_status=="reported_zero"&!is.na(intervals)),
    eligible=sum(usable),multi=sum(usable&n_outlets>1),partial=sum(partial),
    rounded_second_changes=sum(n!=n_round,na.rm=TRUE),
    counter_mismatch=sum(different(n,spill_count_yr)&annual_status!="absent"),
    hours_mismatch=sum(different(hours,spill_hrs_yr)&annual_status!="absent"),
    hours_mismatch_after_fallback=sum(different(fcoalesce(hours,raw_hours),spill_hrs_yr)),
    usable_total=sum(n[usable]),return_total=sum(raw_count[usable],na.rm=TRUE)),
    by=.(year,water_company)]
out <- summarise_feed(cw)
un <- as.data.table(read_parquet(input("spills","matched_events","spill_events_unmatched.parquet"),
                                col_select=c("year","water_company","reason")))
un <- un[,.(unmatched=.N),by=.(year,water_company)]
out <- un[out,on=c("year","water_company")]
out[is.na(unmatched),unmatched:=0L]
output(out[order(year,water_company)],"events_feed")
compare <- function(x,keys) x[,.(groups=.N,exact=sum(raw_count==n),within_one=sum(abs(raw_count-n)<=1),
     hours_within_one=sum(abs(raw_hours-hours)<=1),large_count=sum(abs(raw_count-n)>5),
     count_mae=mean(abs(raw_count-n)),hour_mae=mean(abs(raw_hours-hours)),
     count_corr=if(.N>1)cor(raw_count,n) else NA_real_,
     events=sum(n),returns=sum(raw_count),hours=sum(hours),return_hours=sum(raw_hours)),by=keys]
cw[,population:=fifelse(n_outlets>1,"Multiple outlets","One outlet")]
sel <- cw[usable & !is.na(raw_hours) & !is.na(raw_count)]
output(compare(sel,c("population","year","water_company")),"events_companies")
output(sel[clean==TRUE,.(n_sites=.N,intervals=sum(intervals,na.rm=TRUE),short=sum(short,na.rm=TRUE),
       overlapping=sum(overlap,na.rm=TRUE),over_year=sum(hours>8784),events=sum(n),returns=sum(raw_count),
       numerator_gap=sum(abs(n-raw_count)),minute_gap=sum(abs(n_min-raw_count)),
       large=sum(abs(n-raw_count)>5),minute_large=sum(abs(n_min-raw_count)>5)),
       by=.(water_company,year)][order(year,water_company)],"events_short")
output(sel[clean==TRUE,.(site_id,year,water_company,match_methods,intervals,short,overlap,n,n_min,raw_count,hours,raw_hours)][order(-abs(n-raw_count))][1:40],"events_examples")
output(many(list(compare(sel,c("population","year")),compare(sel,"population")[,year:=0L],
       compare(sel[annual_status=="reported_positive"],"population")[,year:=-1L])),"events_agreement")
saveRDS(cw,cache("events_crosswalk"))
print(out[,lapply(.SD,sum),.SDcols=setdiff(names(out),c("year","water_company"))])
stopifnot(all(out$hours_mismatch_after_fallback==0),all(out$counter_mismatch==0),
          all(cw$raw_status==cw$annual_status),!any(different(cw$raw_hours,cw$spill_hrs_ea)),
          !any(different(cw$raw_count,cw$spill_count_ea)))
# Calculate two cumulative alternatives on the same recorded streams.
# Keep annual quality flags fixed. Only event intervals change.
ev[,':='(a=pmax(jan[1],as.numeric(start_time)),b=as.numeric(end_time))]
setorder(ev,site_id,a)
# The earlier report pools all years' files then clips to the window. Thus
# records carried into a neighbouring year can enter the previous-year check.
pooled <- many(lapply(2021:2023,function(y){
 l <- jan[y-2020L]
 r <- jan[y-2019L]
 ev[b>l & a<r,.(pooled=blocks(pmax(a,l),pmin(b,r)),cross_label=sum(year!=y)),
    by=site_id][,year:=y]
}))
pw <- pooled[cw[year<=2023 & usable==TRUE,.(site_id,year,n)],on=c("site_id","year")]
pw[is.na(pooled),':='(pooled=0L,cross_label=0L)]
output(pw[,.(groups=.N,other_file=sum(cross_label),changed=sum(pooled!=n),max_gap=max(abs(pooled-n))),
          by=year],"events_carry")
saveRDS(pw,cache("events_pooled"))
ticks <- ev[,{
  keep <- round(b-a,3)>=60
  list(full=list(blocks(a,b,TRUE)),minute=list(blocks(a[keep],b[keep],TRUE)))
},by=site_id]
saveRDS(ticks,cache("events_ticks"),compress=FALSE)
source(file.path(root,"events_thames.R"))
