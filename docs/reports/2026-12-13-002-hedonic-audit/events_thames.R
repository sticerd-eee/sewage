# Called by events.R, after loading the independently computed block counter.
# Screen entire 2021 Thames source and simulate two calendar conventions.
thames_check <- function() {
 raw <- as.data.table(readxl::read_xlsx(here("data","raw","edm","events_and_annual_returns","2021_thames_water_edm.xlsx")))
 setnames(raw,c("site","t0","t1"))
 decode <- function(t,fmt) {
   v <- as.numeric(as.POSIXct(strptime(t,fmt,tz="UTC")))
   serial <- grepl("^[0-9]{5}([.][0-9]+)?$",t)
   v[serial] <- (as.numeric(t[serial])-25569)*86400
   round(v)
 }
 for(k in c("t0","t1")) for(j in c("d","m"))
   raw[,(paste0(k,j)):=decode(get(k),if(j=="d")"%d-%m-%YT%H:%M:%SZ" else "%m-%d-%YT%H:%M:%SZ")]
 z <- raw[,.(raw_rows=.N,dual=all(is.finite(t0m)&is.finite(t1m)),
      mixed=any(!grepl("T",t0)|!grepl("T",t1)),inv_d=sum(diff(t0d)<0),inv_m=sum(diff(t0m)<0),
      rev_d=sum(t1d<=t0d),rev_m=sum(t1m<=t0m)),by=site]
 stopifnot(all(is.finite(raw$t0d)),all(is.finite(raw$t1d)))
 output(z[,.(labels=.N,intervals=sum(raw_rows),reversed=sum(rev_d),disordered=sum(inv_d>0)),
          by=.(dual,mixed)],"events_thames_screen")
 direct <- open_dataset(input("spills","matched_events","spill_events_matched.parquet")) |>
    dplyr::filter(year==2021L, water_company=="Thames Water") |>
    dplyr::select(site_id,site_name_ea) |> dplyr::collect() |> as.data.frame() |> as.data.table()
 key <- direct[site_name_ea%in%z[dual==TRUE,site],.(site=site_name_ea[1]),by=site_id]
 stopifnot(nrow(key)==sum(z$dual),!anyDuplicated(key$site),
           all(direct[site_id%in%key$site_id,uniqueN(site_name_ea),by=site_id]$V1==1))
 cases <- key[z[dual==TRUE],on="site"]
 cases <- cw[year==2021,.(site_id,raw_hours,raw_count,n,hours)][cases,on="site_id"]
 dates <- key[raw,on="site",nomatch=NULL]
 mdy <- dates[order(t0m),.(proposed_hours=sum(t1m-t0m)/3600,proposed_count=blocks(t0m,t1m),
                            overlaps=sum(t0m<shift(cummax(t1m),fill=-Inf))),by=site_id]
 cases <- mdy[cases,on="site_id"]
 stopifnot(all(cases$rev_m==0))
 # Never use price to choose the date convention. Only the mixed source with
 # a reversal, corrected time order and materially better EA fit has evidence
 # favoring month-first. A second stress test treats all still ambiguous labels
 # as month-first, provided chronology and annual totals remain plausible.
 cases[,favoured:=mixed & rev_d>0 & inv_m==0 & overlaps==0 &
                     abs(proposed_hours-raw_hours)<1 & abs(proposed_hours-raw_hours)<abs(hours-raw_hours)]
 cases[,plausible:=inv_m==0 & overlaps==0 & abs(proposed_hours-raw_hours)<1 & abs(proposed_count-raw_count)<=1]
 output(cases[,!"site"],"events_thames_cases")
 candidates <- cases$site_id
 replacement <- many(list(dates[,.(site_id,start=t0m,end=t1m)],
                     ev[site_id%in%candidates & year>2021,.(site_id,start=a,end=b)]))
 setorder(replacement,site_id,start)
 new_ticks <- replacement[,.(alt=list(blocks(start,end,TRUE))),by=site_id]
 results <- list()
 for(m in markets) {
    d <- read_market(m)
    pairs <- readRDS(cache(paste0("pairs",m)))[site_id%in%candidates]
    pairs[,delta:=findInterval(jan[1]+86400*n_days_in_window,
          new_ticks$alt[[match(.BY$site_id,new_ticks$site_id)]],left.open=TRUE)-spill_count,by=site_id]
    for(test in c("favoured","plausible","all_dual")){
       ids <- if(test=="all_dual") candidates else cases[get(test)==TRUE,site_id]
       q <- pairs[site_id%in%ids]
       offsets <- q[,.(gap=sum(delta)),by=id]
       w <- copy(d)
       w[offsets,on="id",x:=x+gap*7/n_days_in_window]
       for(s in c(1L,5L,7L)){
          fit_new <- fit(w,m,s)
          b0 <- ref("baseline")[market==m & spec==s,b]
          results[[paste(m,test,s)]] <- cbind(data.table(market=m,spec=s,test=test,
             groups=length(ids),pairs=nrow(q),changed=sum(abs(w$x-d$x)>1e-10),
             original=b0,change=unname(coef(fit_new)["x"])-b0),stat(fit_new))
       }
    }
 }
 output(many(results),"events_thames_effect")
}
thames_check()
