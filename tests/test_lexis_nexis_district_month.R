# An article located in two districts counts once in each, an unlocated covered
# article counts only elsewhere, an uncovered article counts nowhere, and a month
# without articles is a zero. Every district and article here is synthetic.
source(here::here("scripts", "R", "06_analysis_datasets", "build_lexis_nexis_district_month.R"))
suppressPackageStartupMessages(library(dplyr))

labels <- tibble(
  article_id = c("two_districts", "unlocated", "not_covered", "later"),
  year = 2000L, month = c(3L, 3L, 3L, 5L),
  sewage_pollution_coverage = c(1L, 1L, 0L, 1L)
)
assignments <- tibble(
  article_id = c("two_districts", "two_districts", "later"), LAD25CD = c("A", "B", "A")
)
panel <- district_month_panel(labels, assignments, c("B", "A"))
district_a <- filter(panel, LAD25CD == "A")
district_b <- filter(panel, LAD25CD == "B")
stopifnot(
  identical(panel$LAD25CD, rep(c("A", "B"), each = 3L)),
  identical(district_a$month, as.Date(c("2000-03-01", "2000-04-01", "2000-05-01"))),
  identical(district_a$own_count, c(1L, 0L, 1L)),
  identical(district_a$national_count, c(2L, 0L, 1L)),
  identical(district_a$own, log1p(c(1, 1, 2))),
  identical(district_a$elsewhere, log1p(c(1, 1, 1))),
  identical(district_b$own, log1p(c(1, 1, 1))),
  identical(district_b$elsewhere, log1p(c(1, 1, 2)))
)

orphan <- tibble(article_id = "not_covered", LAD25CD = "A")
error <- tryCatch(district_month_panel(labels, orphan, c("A", "B")), error = identity)
stopifnot(inherits(error, "error"))
# Negative classifications at the edges are observed months. Stocks carry
# through the quarter-end even when the last covered article was in May.
endpoints <- tibble(article_id = c("first", "last"), year = 2000L, month = c(2L, 6L),
                    sewage_pollution_coverage = 0L)
extended <- district_month_panel(bind_rows(endpoints, labels), assignments, c("A", "B")) |>
  filter(LAD25CD == "A")
june <- filter(extended, month == as.Date("2000-06-01"))
zero <- district_month_panel(endpoints, assignments[0, ], "A")
stopifnot(
  identical(extended$month, seq(as.Date("2000-02-01"), as.Date("2000-06-01"), by = "month")),
  identical(june$own, log1p(2)), identical(june$elsewhere, log1p(1)),
  identical(zero$month, extended$month), all(zero$own == 0), all(zero$elsewhere == 0)
)
cat("District-month coverage checks passed.\n")
