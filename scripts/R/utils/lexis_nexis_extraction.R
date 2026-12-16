############################################################
# LexisNexis Extraction Prompt and Schema Utilities
# Project: Sewage
############################################################

# Shared by extract_lexis_nexis_events.R and adjudicate_lexis_nexis_extractions.R:
# extraction prompt assembly, per-article semantic checks, and fail-fast JSON Schema validation.

# Append locally stored worked examples (kept private because they quote licensed news text) to public rules.
assemble_extraction_prompt <- function(rules_path, examples_path) {
  if (!file.exists(examples_path)) {
    stop("Missing private extraction examples: ", examples_path, call. = FALSE)
  }
  c(readLines(rules_path, warn = FALSE), readLines(examples_path, warn = FALSE))
}

# Check non-empty reasons/quotes and forbid mixing "unspecified" with specific
# pathways in an event; returns character(0) when valid.
extraction_problems <- function(record) {
  problems <- character()
  if (!nzchar(record$reason)) problems <- "missing reason"

  for (i in seq_along(record$events)) {
    event <- record$events[[i]]
    pathways <- unlist(event$pathway, use.names = FALSE)
    if (!length(pathways) || anyDuplicated(pathways) ||
        ("unspecified" %in% pathways && length(pathways) > 1L)) {
      problems <- c(problems, paste("event", i, "has invalid pathway combination"))
    }
    if (!nzchar(event$evidence_quote)) problems <- c(problems, paste("event", i, "has empty evidence"))
    for (j in seq_along(event$mentions)) {
      mention <- event$mentions[[j]]
      if (!nzchar(mention$name) || !nzchar(mention$quote)) {
        problems <- c(problems, paste("event", i, "mention", j, "has empty name or quote"))
      }
    }
  }
  if (length(problems)) paste(record$article_id, problems) else character()
}

# Strict fail-fast JSON Schema subset (stops on first violation, unlike
# location_schema_errors() in lexis_nexis_location_resolution.R).
validate_schema <- function(x, schema, path = "output") {
  fail <- function(msg) stop(path, ": ", msg, call. = FALSE)
  types <- unlist(schema$type)
  valid <- vapply(types, function(t) switch(t,
    object = is.list(x) && !is.null(names(x)), array = is.list(x) && is.null(names(x)),
    string = is.character(x) && length(x) == 1L && !is.na(x),
    integer = is.numeric(x) && length(x) == 1L && !is.na(x) && is.finite(x) && x == floor(x),
    `null` = is.null(x), FALSE), logical(1))
  if (!any(valid)) fail(paste("expected", paste(types, collapse = "/")))
  if (is.null(x)) return(invisible(TRUE))
  if (!is.null(schema$enum) && !x %in% unlist(schema$enum)) fail("invalid enum")
  if (!is.null(schema$minimum) && x < schema$minimum) fail("below minimum")
  if ("object" %in% types) {
    if (anyDuplicated(names(x))) fail("duplicate object keys")
    if (!all(unlist(schema$required) %in% names(x))) fail("missing required keys")
    if (identical(schema$additionalProperties, FALSE) && !all(names(x) %in% names(schema$properties))) fail("unexpected keys")
    for (key in names(x)) validate_schema(x[[key]], schema$properties[[key]], paste0(path, ".", key))
  }
  if ("array" %in% types) for (i in seq_along(x)) validate_schema(x[[i]], schema$items, paste0(path, "[", i, "]"))
  invisible(TRUE)
}
