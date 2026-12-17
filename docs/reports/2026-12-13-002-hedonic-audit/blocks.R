# Independent clock in seconds. Stamp each occupied bin at its first
# discharge. The left limit of cumulative stamps gives any prior count.
stamps <- function(start,end) {
  stopifnot(all(end>start),!is.unsorted(start))
  ticks <- numeric(length(start)+sum(ceiling((end-start)/86400)))
  lim <- -Inf; k <- 0L
  for(i in seq_along(start)){
    if(start[i]>=lim+86400) {
      k <- k+1L; ticks[k] <- start[i]; lim <- start[i]+43200
    }
    while(end[i]>lim){
      k <- k+1L; ticks[k] <- max(lim,start[i]); lim <- lim+86400
    }
  }
  ticks[seq_len(k)]
}
fixture <- function(a,b,expect) stopifnot(isTRUE(all.equal(stamps(a*3600,b*3600)/3600,expect)))
fixture(0,12,0);fixture(0,37,c(0,12,36));fixture(c(0,11,36),c(1,12,50),c(0,36,48))
fixture(c(0,35,36),c(1,36,37),c(0,35,36));fixture(c(0,1),c(60,3),c(0,12,36))
