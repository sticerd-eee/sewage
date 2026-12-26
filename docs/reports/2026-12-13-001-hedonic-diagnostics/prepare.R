source(here::here("docs","reports","2026-12-13-001-hedonic-diagnostics","common.R"))
prepare <- function(market){
  sales <- market=="Sales"
  key <- if(sales) "house_id" else "rental_id"
  f <- if(sales) "transactions/sales.parquet" else "transactions/rentals.parquet"
  pc <- if(sales) c("old_new","duration") else c("bedrooms","bathrooms")
  extra <- if(sales) c("date_of_transfer","ppd_category") else "rented_est"
  select_cols <- c(key,pc,extra,"qtr_id","month_id","lsoa","msoa","property_type",
                   "latitude","longitude","easting","northing","region","country","quality")
  p <- read_parquet(here("data","processed",f),col_select=all_of(select_cols)) |>
    mutate(across(where(is.character) & all_of(c("property_type",pc)),forcats::as_factor))
  path <- here("data","processed","analysis_datasets","cross_section",tolower(market),
               if(sales) "prior_to_sale" else "prior_to_rental")
  for(rad in c(250L,500L,1000L)){
    d <- open_dataset(path) |> filter(radius==rad,n_spill_sites>0) |> collect() |>
      inner_join(p,by=key,relationship="one-to-one") |>
      filter(if_all(all_of(c("lsoa","property_type",pc,"qtr_id")),~!is.na(.x))) |>
      mutate(id=.data[[key]], date=as.Date(.data[[extra[1]]]),
             price=as.numeric(.data[[if(sales) "price" else "listing_price"]]),
             log_price=log(price), x=spill_count_weekly_avg,hours=spill_hrs_weekly_avg,
             lad=sub(" [0-9]{3}[A-Z]$","",lsoa),year=2021L+(qtr_id-1L)%/%4L,
             trend=(qtr_id-1L)/4,yq=qtr_id,ym=month_id,cq=(qtr_id-1L)%%4L+1L,
             cm=(month_id-1L)%%12L+1L) |> as.data.frame()
    print(list(market,rad,nrow(d),sum(!is.na(d$x)),summary(d$price),sum(!is.finite(d$log_price))))
    stopifnot(!anyDuplicated(d$id), all(format(d$date,"%Y")==d$year))
    d <- d[is.finite(d$log_price),]
    saveRDS(d,cache_path(market,rad),compress=FALSE)
  }
}
for(market in markets) prepare(market)
