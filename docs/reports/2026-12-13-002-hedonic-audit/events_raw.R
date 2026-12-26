# Independent import audit. No production reader, identity assignment or date parser.
source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
raw <- here("data","raw","edm","events_and_annual_returns")
files <- list.files(raw, "^202[1-4]_.*_edm[.](csv|xlsx|xlsb)$",full.names=TRUE)
files <- files[!grepl("annual",files)]
stopifnot(length(files)==40L)
# The binary workbooks can be run separately from the other 38 files.
mode <- commandArgs(trailingOnly=TRUE)
if(!length(mode)) mode <- "both"
binaries <- grepl("xlsb$", files)
if(mode=="other")files <- files[!binaries]
if(mode=="binary")files <- files[binaries]
read_discharge <- function(f) {
 if(grepl("csv$",f)) return(fread(f,header=TRUE,colClasses="character",encoding="UTF-8"))
 if(grepl("xlsb$",f)) {
   # Read the original binary cells and shared strings directly with the
   # project's pinned parser, avoiding row-wise type guessing.
   binary <- function(path) {
     s <- unz(f,path,open="rb")
     on.exit(close(s))
     members <- unzip(f,list=TRUE)
     readBin(s,"raw",members$Length[match(path,members$Name)])
   }
   return(rbindlist(lapply(1:3,function(n) {
     b <- new.env()
     b$stream <- binary(sprintf("xl/worksheets/sheet%d.bin",n))
     readxlsb:::ParseWorksheet(b,1L,NA_integer_,1L,3L)
     b$stream <- binary("xl/sharedStrings.bin")
     readxlsb:::ParseSharedStrings(b)
     x <- as.data.table(b$content)
     stopifnot(grepl("site",x$str.value[1],ignore.case=TRUE))
     z <- x[row>1 & column==1 & !is.na(str.value),.(row,site_name=str.value)]
     z[,start:=x[column==2,double.value[match(z$row,row)]]]
     z[,stop:=x[column==3,double.value[match(z$row,row)]]]
     z[,row:=NULL]
     z
   })))
 }
 as.data.table(readxl::read_xlsx(f, sheet=if(grepl("2021_south_west",f))2 else 1))
}
parse_utc <- function(t) {
 if(inherits(t,"POSIXt"))return(as.numeric(t))
 if(is.numeric(t)) return((t-25569)*86400)
 t <- trimws(t)
 v <- rep(NA_real_,length(t))
 # Decide date order from the syntax of each record, including SWW's mixed file.
 iso <- grepl("^[0-9]{4}[-/]",t)
 uk <- grepl("^[0-9]{2}-[0-9]{2}-[0-9]{4}",t)
 slash <- grepl("^[0-9]{2}/[0-9]{2}/[0-9]{4}",t)
 us <- slash & grepl(":[0-9]{2}:[0-9]{2}",t)
 parse <- function(z,fmt) as.numeric(as.POSIXct(strptime(z,fmt,tz="UTC")))
 v[iso] <- parse(chartr("/","-",t[iso]),"%Y-%m-%dT%H:%M:%OS")
 zero_offset <- iso & grepl(" [+]*[0-9]{2}:[0-9]{2}:[0-9]{2}[+]00:00$",t)
 v[zero_offset] <- parse(t[zero_offset],"%Y-%m-%d %H:%M:%OS")
 v[uk] <- parse(t[uk],"%d-%m-%YT%H:%M:%OS")
 v[slash & !us] <- parse(t[slash & !us],"%d/%m/%Y %H:%M")
 v[us] <- parse(t[us],"%m/%d/%Y %H:%M:%OS")
 serial <- grepl("^[0-9]{5}([.][0-9]+)?$", t)
 v[serial] <- (as.numeric(t[serial])-25569)*86400
 v
}
verify <- function(f,z) {
 message(Sys.time()," ",basename(f))
 y <- as.integer(substr(basename(f),1,4))
 company <- tools::toTitleCase(gsub("_"," ",sub("^202._(.*)_edm.*$","\\1",basename(f))))
 w <- z[water_company==company & year==y,.(site=trimws(fcoalesce(site_name_ea,site_name_wa_sc)),
                                        s=round(as.numeric(start_time)),e=round(as.numeric(end_time)))]
 stopifnot(nrow(w)>0)
 d <- read_discharge(f)
 n <- nrow(d)
 d <- unique(d)
 pick <- function(rx) d[[grep(rx,names(d),ignore.case=TRUE)[1]]]
 u <- data.table(site=trimws(as.character(pick("site[ _]?name"))),
                 s=parse_utc(pick("start|strat|begin")),
                 e=parse_utc(pick("end|stop|finish")))
 original <- nrow(u)
 u <- u[is.finite(s) & is.finite(e)]
 parseable <- nrow(u)
 jan <- as.numeric(as.POSIXct(paste0(y+0:1,"-01-01"),tz="UTC"))
 u <- u[e>jan[1] & s<jan[2] & !(s<jan[1] & e>=jan[2])]
 adjust <- u[s>e & s-e<86400 & e%%86400==0,.N]
 u[s>e & s-e<86400 & e%%86400==0,e:=e+86400]
 u <- u[e>s]
 u[,':='(s=round(s),e=round(e))]
 # Compare multisets at 1-second resolution. Non-ASCII names may change across readers.
 common <- function(by) {
   a <- u[,.(a=.N),by=by]
   b <- w[,.(b=.N),by=by]
   merge(a,b,by=by)[,sum(pmin(a,b))]
 }
 r <- data.table(year=y,water_company=company,raw=n,distinct_rows=original,
                 dated=parseable,midnight_repair=adjust,usable=nrow(u),combined=nrow(w),
                 same_seconds=common(c("s","e")),same_seconds_site=common(c("site","s","e")))
 print(r)
 saveRDS(r,cache(paste0("events_",basename(f))))
 r
}
z <- as.data.table(read_parquet(input("spills","spill_events.parquet"),
             col_select=c("water_company","year","site_name_ea","site_name_wa_sc","start_time","end_time")))
out <- lapply(files,verify,z=z)
stopifnot(all(many(out)[,usable==combined & same_seconds_site==combined]))
if(mode!="both")output(many(out),paste0("events_import_",mode)) else {
 output(many(out)[!grepl("United Utilities",water_company)|year>2022],"events_import_other")
 output(many(out)[water_company=="United Utilities" & year<2023],"events_import_binary")
}
