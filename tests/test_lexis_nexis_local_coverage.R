# End-of-quarter stocks enter the next quarter, including across a year boundary.
local({
  source(here::here("scripts", "R", "09_analysis", "05_news",
                    "did_attention_repeat_local_coverage.R"), local = TRUE)
  CONFIG$panel <- tempfile(fileext = ".parquet")
  on.exit(unlink(CONFIG$panel), add = TRUE)
  months <- as.Date(c("2000-12-01", "2001-01-01", "2001-02-01", "2001-03-01"))
  arrow::write_parquet(data.frame(LAD25CD = "A", month = months, own = log1p(1:4),
                                  elsewhere = log1p(5:8)), CONFIG$panel)
  exposure <- load_exposure()
  transactions <- data.table::data.table(
    LAD25CD = "A", year_quarter = attention_repeat_panel_env$date_year_quarter(
      as.Date(c("2001-01-01", "2001-03-31", "2001-04-01"))
    )
  )
  matched <- exposure[transactions, on = .(LAD25CD, year_quarter)]
  stopifnot(nrow(exposure) == 2L, identical(matched$own, log1p(c(1, 1, 4))),
            identical(matched$elsewhere, log1p(c(5, 5, 8))))
})
cat("Prior-quarter coverage checks passed.\n")
