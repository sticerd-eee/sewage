# ==============================================================================
# Validate the SAS notification rules on hand-worked examples
# ==============================================================================
# Checks the flag_* helpers in clean_sas_alerts.R. No data inputs.

if (!requireNamespace("here", quietly = TRUE)) {
  stop(
    "Package `here` is required to run this validation. ",
    "Install project dependencies first with `rv sync`.",
    call. = FALSE
  )
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c("here")

check_required_packages(REQUIRED_PACKAGES)

source(
  here::here("scripts", "R", "02_data_cleaning", "clean_sas_alerts.R"),
  local = TRUE
)

# Times in hours, window of the end-based rule in hours
end_based <- function(start, end, window = CONFIG$alert_live_hours) {
  flag_notifications_end_based(start * 3600, end * 3600, window)
}

# 1. Time since the last notification (Southern Water) -------------------------
hours <- c(0, 30, 50, 60, 100, 147.9, 148)
stopifnot(
  # 48h: 148 sends exactly 48h after 100
  identical(
    flag_notifications(hours * 3600, 48),
    c(TRUE, FALSE, TRUE, FALSE, TRUE, FALSE, TRUE)
  ),
  # 24h: 50 suppressed (20h after 30), 148 suppressed (0.1h after 147.9)
  identical(
    flag_notifications(hours * 3600, 24),
    c(TRUE, TRUE, FALSE, TRUE, TRUE, TRUE, FALSE)
  )
)

# 2. End-based rule (all other companies) --------------------------------------
stopifnot(
  # Spills that do not notify still extend the alert: 60 starts 60h after the
  # last notification but is suppressed (live to 79 after 30-31)
  identical(
    end_based(c(0, 30, 60, 100, 150), c(1, 31, 62, 100, 151)),
    c(TRUE, FALSE, FALSE, FALSE, TRUE)
  ),
  # The window runs from the end of a spill (live to 88)
  identical(end_based(c(0, 70), c(40, 70)), c(TRUE, FALSE)),
  # Unknown end (end = start): live 48h from the start
  identical(end_based(c(0, 48), c(0, 48)), c(TRUE, TRUE)),
  # A later short spill does not shorten the alert (live to 148)
  identical(end_based(c(0, 30, 140), c(100, 31, 140)), c(TRUE, FALSE, FALSE))
)

# 3. Ineligible spills neither notify nor extend -------------------------------
spill_times <- as.POSIXct("2024-01-01", tz = "UTC") + c(0, 30, 60) * 3600
stopifnot(
  identical(
    flag_end_based_within_location(spill_times, spill_times, c(TRUE, FALSE, TRUE)),
    c(TRUE, FALSE, TRUE)
  ),
  # Same spills, all eligible: 30 extends the alert to 78 and suppresses 60
  identical(
    flag_end_based_within_location(spill_times, spill_times, rep(TRUE, 3)),
    c(TRUE, FALSE, FALSE)
  )
)

cat("SAS notification rule checks passed.\n")
