############################################################
# LexisNexis LLM Location Resolution Rules and Validation
# Project: Sewage
############################################################

# Shared rules for LLM-assisted place matching, used by
# resolve_lexis_nexis_place_mentions.R, lexis_nexis_location_worker.R and
# build_lexis_nexis_location_data.R. Checks that model responses follow the
# schema, cite only supplied candidates or opened web pages, and separate
# whether a place is identified from whether the event happened there.
# Source lexis_nexis_runs.R first (uses json_key, read_batch_response, file_sha256).
#
# Contract:
#   - Validation findings carry severity (`error` vs `pending`), scope
#     (`article`, `event`, `mention`) and component (`structure`, `identity`,
#     `eligibility`, `evidence`, `provenance`).
#   - Each unresolved mention gets two separate dispositions:
#     `identity_acceptance` and `event_location_acceptance`.
#   - Terminal article states are `quarantined`, `completed_partial`, or `validated`.

# Response schema
############################################################

# validate_schema() in lexis_nexis_extraction.R stops at the first error. The location
# schema also uses anyOf, allOf, if/then, const and length keywords, and a repair
# request needs every error with its path.
location_json_type <- function(x, type) {
  switch(type,
    object = is.list(x) && !is.null(names(x)),
    array = is.list(x) && is.null(names(x)),
    string = is.character(x) && length(x) == 1L && !is.na(x),
    integer = is.numeric(x) && length(x) == 1L && !is.na(x) &&
      is.finite(x) && x == floor(x),
    number = is.numeric(x) && length(x) == 1L && !is.na(x) && is.finite(x),
    boolean = is.logical(x) && length(x) == 1L && !is.na(x),
    `null` = is.null(x),
    FALSE
  )
}

# Two strings are compared directly, which is most of a response. Other values are
# compared as JSON, so that 1 equals 1L.
json_equal <- function(x, y) {
  if (is.character(x) && is.character(y) && length(x) == 1L && length(y) == 1L) {
    return(identical(x, y))
  }
  identical(json_key(x), json_key(y))
}

# Recursively collect all deduplicated "<path>: <message>" schema violations.
location_schema_errors <- function(x, schema, path = "output") {
  errors <- character()

  if (!is.null(schema$anyOf)) {
    branches <- lapply(schema$anyOf, function(branch) {
      location_schema_errors(x, branch, path)
    })
    if (!any(lengths(branches) == 0L)) {
      errors <- c(errors, paste0(path, ": no anyOf branch matched"))
    }
  }

  types <- unlist(schema$type %||% list(), use.names = FALSE)
  if (length(types) && !any(vapply(types, function(type) {
    location_json_type(x, type)
  }, logical(1)))) {
    return(c(errors, paste0(path, ": expected ", paste(types, collapse = "/"))))
  }

  if (!is.null(schema$const) && !json_equal(x, schema$const)) {
    errors <- c(errors, paste0(path, ": value does not equal const"))
  }
  if (!is.null(schema$enum)) {
    enum <- if (is.list(schema$enum)) schema$enum else as.list(schema$enum)
    if (!any(vapply(enum, function(value) json_equal(x, value), logical(1)))) {
      errors <- c(errors, paste0(path, ": invalid enum value"))
    }
  }
  if (is.character(x) && length(x) == 1L && !is.null(schema$minLength) &&
    nchar(x, type = "chars") < schema$minLength) {
    errors <- c(errors, paste0(path, ": shorter than minLength"))
  }
  if (is.numeric(x) && length(x) == 1L && !is.null(schema$minimum) && x < schema$minimum) {
    errors <- c(errors, paste0(path, ": below minimum"))
  }

  is_object <- is.list(x) && !is.null(names(x))
  is_array <- is.list(x) && is.null(names(x))
  if (is_object) {
    if (anyDuplicated(names(x))) errors <- c(errors, paste0(path, ": duplicate object keys"))
    required <- unlist(schema$required %||% list(), use.names = FALSE)
    missing <- setdiff(required, names(x))
    if (length(missing)) {
      errors <- c(
        errors, paste0(path, ": missing required keys: ", paste(missing, collapse = ", "))
      )
    }
    properties <- schema$properties %||% list()
    if (identical(schema$additionalProperties, FALSE)) {
      extra <- setdiff(names(x), names(properties))
      if (length(extra)) {
        errors <- c(errors, paste0(path, ": unexpected keys: ", paste(extra, collapse = ", ")))
      }
    }
    for (key in intersect(names(x), names(properties))) {
      errors <- c(
        errors, location_schema_errors(x[[key]], properties[[key]], paste0(path, ".", key))
      )
    }
  }
  if (is_array) {
    if (!is.null(schema$minItems) && length(x) < schema$minItems) {
      errors <- c(errors, paste0(path, ": fewer than minItems"))
    }
    if (isTRUE(schema$uniqueItems) && anyDuplicated(vapply(x, json_key, character(1)))) {
      errors <- c(errors, paste0(path, ": duplicate array items"))
    }
    if (!is.null(schema$items)) {
      for (i in seq_along(x)) {
        errors <- c(errors, location_schema_errors(x[[i]], schema$items, paste0(path, "[", i, "]")))
      }
    }
  }

  if (!is.null(schema$allOf)) {
    for (branch in schema$allOf) {
      errors <- c(errors, location_schema_errors(x, branch, path))
    }
  }
  if (!is.null(schema$`if`)) {
    condition_matches <- length(location_schema_errors(x, schema$`if`, path)) == 0L
    branch <- if (condition_matches) schema$then else schema$`else`
    if (!is.null(branch)) errors <- c(errors, location_schema_errors(x, branch, path))
  }
  unique(errors)
}

# The schema sent to the model. Strict structured output accepts no conditionals and
# no length or range keywords, which the full schema keeps for the local check.
codex_transport_schema <- function(schema) {
  unsupported <- c(
    "$schema", "allOf", "if", "then", "else", "const", "minimum",
    "minLength", "minItems", "uniqueItems"
  )
  visit <- function(value) {
    if (!is.list(value)) return(value)
    if (!is.null(names(value))) value <- value[setdiff(names(value), unsupported)]
    lapply(value, visit)
  }
  visit(schema)
}

# Article inputs and web receipts
############################################################

# The mentions the model reviews. A place matched directly to one register identity
# is reviewed too, because the match does not say whether the event happened there.
# Already-resolved countries and places outside the study area need no further review.
review_targets <- function(resolutions) {
  resolutions$status != "out_of_scope" &
    !(resolutions$status == "resolved" & resolutions$type == "country")
}

# Enforce pre-call payload invariants: nonblank body and article_id, unique
# positive event_index, unique mention/target IDs, 1:1 candidate_bundles and
# unique nonblank candidate IDs within each bundle.
preflight_location_input <- function(input) {
  lookup <- location_target_lookup(input)
  targets <- unlist(input$target_mention_ids, use.names = FALSE)
  events <- vapply(input$events, function(e) e$event_index %||% NA_integer_, integer(1))
  if (!location_nonempty_string(input$body)) stop("Missing full article body.")
  if (!location_nonempty_string(input$article_id) || !length(events) ||
      anyNA(events) || any(events < 1L) || anyDuplicated(events) ||
      anyDuplicated(names(lookup)) || anyDuplicated(targets) || !length(targets) ||
      !all(targets %in% names(lookup)) || !setequal(targets, names(input$candidate_bundles))) {
    stop("Invalid article, event_index or target_mention_ids in location input.")
  }
  for (bundle in input$candidate_bundles) {
    ids <- vapply(bundle$candidates, `[[`, character(1), "candidate_id")
    if (anyNA(ids) || any(!nzchar(ids)) || anyDuplicated(ids)) stop("Invalid candidate IDs.")
  }
  invisible(TRUE)
}

# Flatten nested event mentions into a mention_id-keyed list carrying event_index.
location_target_lookup <- function(input) {
  mentions <- unlist(lapply(input$events, function(event) {
    lapply(event$mentions %||% list(), function(mention) {
      mention$event_index <- event$event_index
      mention
    })
  }), recursive = FALSE)
  setNames(mentions, vapply(mentions, `[[`, character(1), "mention_id"))
}

# Canonicalise a URL (RFC 3986 subset: strip fragment, lowercase scheme/host,
# drop default :80/:443 ports, resolve dot segments and unreserved escapes) for
# matching model citations against opened web receipts.
normalise_source_url <- function(url) {
  if (!is.character(url) || length(url) != 1L || is.na(url)) return(NA_character_)
  value <- trimws(url)
  value <- sub("#.*$", "", value)
  pattern <- "^([A-Za-z][A-Za-z0-9+.-]*)://([^/?#]+)([^?#]*)(\\?[^#]*)?$"
  match <- regmatches(value, regexec(pattern, value))[[1]]
  if (length(match) != 5L) return(value)
  scheme <- tolower(match[2])
  authority <- match[3]
  userinfo <- if (grepl("@", authority, fixed = TRUE)) sub("@[^@]*$", "@", authority) else ""
  host_port <- sub("^.*@", "", authority)
  host <- tolower(sub(":([0-9]+)$", "", host_port))
  port <- if (grepl(":([0-9]+)$", host_port)) sub("^.*:", "", host_port) else ""
  if ((scheme == "http" && port == "80") || (scheme == "https" && port == "443")) port <- ""
  decode_unreserved <- function(text) {
    hits <- gregexpr("%[0-9A-Fa-f]{2}", text, perl = TRUE)[[1]]
    if (hits[1] < 0L) return(text)
    tokens <- regmatches(text, list(hits))[[1]]
    replacements <- vapply(tokens, function(token) {
      code <- strtoi(sub("%", "", token, fixed = TRUE), 16L)
      unreserved <- code %in% c(45L, 46L, 95L, 126L) ||
        code >= 48L && code <= 57L || code >= 65L && code <= 90L ||
        code >= 97L && code <= 122L
      if (unreserved) rawToChar(as.raw(code)) else toupper(token)
    }, character(1))
    for (i in rev(seq_along(hits))) {
      start <- hits[i]
      text <- paste0(
        substr(text, 1L, start - 1L), replacements[i], substr(text, start + 3L, nchar(text))
      )
    }
    text
  }
  path <- if (nzchar(match[4])) match[4] else "/"
  segments <- strsplit(path, "/", fixed = TRUE)[[1]]
  clean <- character()
  for (segment in segments) {
    if (segment == ".") next
    if (segment == "..") {
      if (length(clean) > 1L) clean <- head(clean, -1L)
    } else {
      clean <- c(clean, segment)
    }
  }
  # strsplit drops a terminal empty segment. A final dot segment also denotes a directory.
  if (grepl("/(\\.{1,2})?$", path)) clean <- c(clean, "")
  path <- decode_unreserved(paste(clean, collapse = "/"))
  paste0(
    scheme, "://", userinfo, host, if (nzchar(port)) paste0(":", port) else "", path,
    decode_unreserved(match[5])
  )
}

# Normalised URLs of pages opened with status "completed" (open_page or
# find_in_page; search snippets alone do not qualify).
opened_source_urls <- function(receipts) {
  opened <- Filter(function(receipt) {
    identical(receipt$status, "completed") &&
      isTRUE(receipt$operation %in% c("open_page", "find_in_page"))
  }, receipts)
  urls <- unlist(lapply(opened, function(receipt) {
    c(receipt$requested_url, receipt$final_url, unlist(receipt$redirects),
      unlist(receipt$source_urls))
  }), use.names = FALSE)
  unique(vapply(urls, normalise_source_url, character(1), USE.NAMES = FALSE))
}

# Validation findings and helpers
############################################################

# Construct a structured finding: "error" triggers repair (or invalid/quarantined
# if unresolved); "pending" routes the mention to review without blocking siblings.
location_validation_finding <- function(rule_id, message, severity = "error",
                                        scope = "article", component = "structure",
                                        article_id = NULL, event_index = NULL,
                                        mention_id = NULL) {
  list(
    rule_id = rule_id, severity = severity, scope = scope, component = component,
    article_id = article_id, event_index = event_index, mention_id = mention_id,
    message = message
  )
}

location_error_findings <- function(evaluation) {
  Filter(function(finding) identical(finding$severity, "error"), evaluation$findings %||% list())
}

location_repair_errors <- function(evaluation) {
  unique(vapply(location_error_findings(evaluation), `[[`, character(1), "message"))
}

# Collect both mention-scoped findings and event-scoped findings for one target.
location_findings_for_target <- function(evaluation, mention_id, event_index) {
  Filter(function(finding) {
    (identical(finding$scope, "mention") && identical(finding$mention_id, mention_id)) ||
      (identical(finding$scope, "event") &&
        identical(as.integer(finding$event_index), as.integer(event_index)))
  }, evaluation$findings %||% list())
}

location_nonempty_string <- function(value) {
  is.character(value) && length(value) == 1L && !is.na(value) && nzchar(trimws(value))
}

location_object_field <- function(value, field, default = NULL) {
  if (!is.list(value) || is.null(names(value)) || !field %in% names(value)) return(default)
  value[[field]]
}

# Key a web proposal by (origin, source_native_id) when present so two pages
# for the same record match; otherwise fall back to lowercased canonical name.
location_web_identity_signature <- function(proposal, canonical_name = NULL) {
  native_id <- proposal$source_native_id %||% NULL
  if (location_nonempty_string(native_id)) {
    url <- normalise_source_url(proposal$source_url)
    source_namespace <- sub("^([A-Za-z][A-Za-z0-9+.-]*://[^/]+).*$", "\\1", url)
    return(paste("native", source_namespace, trimws(native_id), sep = "|"))
  }
  name <- canonical_name %||% proposal$canonical_name %||% ""
  paste("described", tolower(trimws(name)), sep = "|")
}

# Return TRUE when two web proposals are demonstrably distinct by native ID
# (when both carry one) or by canonical name.
location_web_identities_distinct <- function(left, right, left_name = NULL, right_name = NULL) {
  left_native <- left$source_native_id %||% NULL
  right_native <- right$source_native_id %||% NULL
  if (location_nonempty_string(left_native) && location_nonempty_string(right_native)) {
    return(!identical(
      location_web_identity_signature(left, left_name),
      location_web_identity_signature(right, right_name)
    ))
  }
  left_label <- tolower(trimws(left_name %||% left$canonical_name %||% ""))
  right_label <- tolower(trimws(right_name %||% right$canonical_name %||% ""))
  nzchar(left_label) && nzchar(right_label) && !identical(left_label, right_label)
}

# Incomplete review awaiting only historical applicability: keeps identity
# eligible for acceptance while holding event-location at pending_historical.
location_historical_only_incomplete <- function(decision) {
  identical(decision$review_completeness, "incomplete") &&
    identical(decision$stop_reason, "awaiting_evidence") &&
    decision$historical_applicability %in% c("unverified", "conflicting")
}

# Deduplicate findings and summarise article-blocking errors (which quarantine
# the whole article) and pending counts.
finalise_location_evaluation <- function(findings) {
  if (length(findings)) {
    keys <- vapply(findings, json_key, character(1))
    findings <- findings[!duplicated(keys)]
  }
  errors <- Filter(function(finding) identical(finding$severity, "error"), findings)
  list(
    findings = findings,
    article_blocking = any(vapply(errors, function(finding) {
      identical(finding$scope, "article")
    }, logical(1))),
    error_count = length(errors),
    pending_count = sum(vapply(findings, function(finding) {
      identical(finding$severity, "pending")
    }, logical(1)))
  )
}

# Response evaluation
############################################################

# Validate a model response against the full JSON Schema, article input,
# candidate bundles and opened web receipts; return the finalised summary.
evaluate_location_response <- function(response, input, receipts, schema) {
  findings <- list()
  add <- function(rule_id, message, severity = "error", scope = "article",
                  component = "structure", event_index = NULL, mention_id = NULL) {
    findings[[length(findings) + 1L]] <<- location_validation_finding(
      rule_id, message, severity, scope, component, input$article_id %||% NULL,
      event_index, mention_id
    )
  }

  opened <- opened_source_urls(receipts)
  url_opened <- function(url) {
    cited <- normalise_source_url(url)
    !is.na(cited) && cited %in% opened
  }
  targets <- unlist(input$target_mention_ids, use.names = FALSE)
  target_lookup <- location_target_lookup(input)
  schema_errors <- location_schema_errors(response, schema)
  response_is_object <- is.list(response) && !is.null(names(response))
  decisions <- if (response_is_object && is.list(response$decisions)) response$decisions else list()
  flags <- if (response_is_object && is.list(response$review_flags)) {
    response$review_flags
  } else {
    list()
  }
  decision_ids <- vapply(decisions, function(decision) {
    id <- location_object_field(decision, "mention_id", NA_character_)
    if (is.character(id) && length(id) == 1L) id else NA_character_
  }, character(1))
  duplicate_ids <- unique(decision_ids[!is.na(decision_ids) & duplicated(decision_ids)])
  schema_invalid_indexes <- integer()

  # 1. Attribute JSON Schema violations to mention scope when the path names a
  # unique valid target; keep structural and duplicate errors article-scoped.
  for (schema_error in schema_errors) {
    matched <- regmatches(
      schema_error, regexec("^output\\.decisions\\[([0-9]+)\\]", schema_error)
    )[[1]]
    if (length(matched) == 2L) {
      index <- as.integer(matched[2])
      schema_invalid_indexes <- c(schema_invalid_indexes, index)
      id <- decision_ids[index] %||% NA_character_
      if (!is.na(id) && id %in% targets && !id %in% duplicate_ids) {
        event_index <- target_lookup[[id]]$event_index
        add("schema_contract", schema_error, scope = "mention", mention_id = id,
          event_index = event_index)
      } else {
        add("schema_contract", schema_error)
      }
      next
    }
    flag_match <- regmatches(
      schema_error, regexec("^output\\.review_flags\\[([0-9]+)\\]", schema_error)
    )[[1]]
    if (length(flag_match) == 2L && length(flags)) {
      flag <- flags[[as.integer(flag_match[2])]]
      id <- location_object_field(flag, "mention_id")
      if (location_nonempty_string(id) && id %in% targets) {
        add("schema_contract", schema_error, scope = "mention", mention_id = id,
          event_index = target_lookup[[id]]$event_index)
      } else {
        add("schema_contract", schema_error)
      }
      next
    }
    add("schema_contract", schema_error)
  }

  # 2. Check top-level response envelope, article_id match and target coverage.
  if (!response_is_object) {
    add("response_envelope_invalid", "response must be a JSON object")
    return(finalise_location_evaluation(findings))
  }
  if (!identical(response$article_id, input$article_id)) {
    add("article_id_mismatch", "article_id mismatch")
  }
  if (!is.list(response$decisions)) {
    add("response_envelope_invalid", "response decisions must be an array")
    return(finalise_location_evaluation(findings))
  }

  unknown_ids <- unique(decision_ids[is.na(decision_ids) | !decision_ids %in% targets])
  if (length(unknown_ids)) {
    add(
      "unknown_decision_target",
      "response contains a decision that cannot be associated with a target"
    )
  }
  for (id in duplicate_ids[duplicate_ids %in% targets]) {
    add("duplicate_decision", paste0(id, ": response contains duplicate decisions"),
      scope = "mention", mention_id = id, event_index = target_lookup[[id]]$event_index)
  }
  for (id in setdiff(targets, decision_ids)) {
    add("missing_decision", paste0(id, ": response is missing a target decision"),
      scope = "mention", mention_id = id, event_index = target_lookup[[id]]$event_index)
  }

  # 3. Ensure review_flags reference only target mention IDs.
  if (length(flags)) {
    flag_ids <- vapply(flags, function(flag) {
      id <- location_object_field(flag, "mention_id", NA_character_)
      if (is.character(id) && length(id) == 1L) id else NA_character_
    }, character(1))
    if (any(!is.na(flag_ids) & !flag_ids %in% targets)) {
      add("review_flag_target_invalid", "review_flags contain a non-target mention_id")
    }
  }

  event_scopes <- list()
  valid_decisions <- list()

  # 4. Per-mention semantic, candidate, provenance and truncation checks
  # (skipping schema-invalid or duplicate decisions to avoid cascading errors).
  for (index in seq_along(decisions)) {
    decision <- decisions[[index]]
    id <- decision_ids[index]
    if (is.na(id) || !id %in% targets || id %in% duplicate_ids ||
        index %in% schema_invalid_indexes) {
      next
    }
    mention <- target_lookup[[id]]
    event_index <- mention$event_index
    valid_decisions[[length(valid_decisions) + 1L]] <- decision
    if (!identical(as.integer(decision$event_index), as.integer(event_index))) {
      add("event_index_mismatch", paste0(id, ": event_index mismatch"),
        scope = "mention", mention_id = id, event_index = event_index)
      next
    }
    bundle <- input$candidate_bundles[[id]]
    supported <- identical(decision$identity_status, "supported")
    if (supported) {
      if (!location_nonempty_string(decision$canonical_name) ||
          !location_nonempty_string(decision$place_level)) {
        add("supported_identity_contract",
          paste0(id, ": supported identity needs a nonblank name and place level"),
          scope = "mention", component = "identity", mention_id = id, event_index = event_index)
      }
      level <- decision_location_level(decision$place_level)
      excluded_or_unclear <- decision$event_role %in% c(
        "nearby_landmark", "background_reference", "operator_service_area", "unclear"
      )
      allowed_levels <- eligible_location_levels[[decision$event_role]]
      incompatible <- is.null(level) || !level %in% LOCATION_LEVELS ||
        (!excluded_or_unclear && (is.null(allowed_levels) || !level %in% allowed_levels))
      if (incompatible) {
        add("role_level_incompatible",
          paste0(id, ": event role/place level requires eligibility review"),
          severity = "pending", scope = "mention", component = "eligibility",
          mention_id = id, event_index = event_index)
      }
    }
    if (identical(decision$selection, "supplied_candidate") &&
        !location_nonempty_string(decision$selected_candidate_id)) {
      add("supplied_selection_contract", paste0(id, ": supplied selection is incomplete"),
        scope = "mention", component = "identity", mention_id = id, event_index = event_index)
    }
    if (identical(decision$review_completeness, "incomplete")) {
      if (!location_nonempty_string(decision$remaining_issue)) {
        add("review_completeness_contract",
          paste0(id, ": incomplete review needs a nonblank remaining issue"),
          scope = "mention", component = "evidence", mention_id = id, event_index = event_index)
      }
      component <- if (location_historical_only_incomplete(decision)) "eligibility" else "identity"
      add("review_incomplete", paste0(id, ": required review remains incomplete"),
        severity = "pending", scope = "mention", component = component,
        mention_id = id, event_index = event_index)
    }
    if (decision$historical_applicability %in% c("supported", "conflicting") &&
      (!location_nonempty_string(decision$incident_period) ||
        !location_nonempty_string(decision$historical_basis))) {
      add("historical_basis_missing", paste0(id, ": historical judgement lacks period or basis"),
        scope = "mention", component = "eligibility", mention_id = id, event_index = event_index)
    }
    # Check candidate-bundle membership, set disjointness and verbatim body excerpts.
    allowed <- vapply(bundle$candidates %||% list(), `[[`, character(1), "candidate_id")
    selected <- decision$selected_candidate_id %||% character()
    alternatives <- unlist(decision$alternative_candidate_ids, use.names = FALSE)
    rejected <- vapply(decision$rejected_candidates, `[[`, character(1), "candidate_id")
    supplied <- c(selected, alternatives, rejected)
    if (length(supplied) && !all(supplied %in% allowed)) {
      add("candidate_unavailable", paste0(id, ": candidate ID not in available bundle"),
        scope = "mention", component = "identity", mention_id = id, event_index = event_index)
    }
    if (anyDuplicated(alternatives) || anyDuplicated(rejected) ||
      length(intersect(selected, alternatives)) || length(intersect(selected, rejected)) ||
      length(intersect(alternatives, rejected))) {
      add("candidate_sets_overlap",
        paste0(id, ": selected, alternative and rejected candidate IDs must be disjoint"),
        scope = "mention", component = "identity", mention_id = id, event_index = event_index)
    }
    if (!all(vapply(decision$article_evidence, function(excerpt) {
      location_nonempty_string(excerpt) && grepl(excerpt, input$body, fixed = TRUE)
    }, logical(1)))) {
      add("article_excerpt_unmatched",
        paste0(id, ": article evidence must be a nonblank, exact body excerpt"),
        scope = "mention", component = "provenance", mention_id = id, event_index = event_index)
    }

    # Ambiguous mentions and web proposals must establish distinct alternatives.
    external_alternatives <- decision$external_alternatives
    external_distinct <- FALSE
    if (length(external_alternatives) > 1L) {
      pairs <- utils::combn(seq_along(external_alternatives), 2L)
      external_distinct <- any(apply(pairs, 2L, function(pair) {
        location_web_identities_distinct(
          external_alternatives[[pair[1]]], external_alternatives[[pair[2]]]
        )
      }))
    }
    distinct_alternatives <- length(unique(alternatives)) > 1L ||
      (length(alternatives) > 0L && length(external_alternatives) > 0L) || external_distinct
    if (identical(decision$identity_status, "ambiguous") && !distinct_alternatives) {
      add("identity_distinctness_unresolved",
        paste0(id, ": distinct alternative identities are not established"),
        severity = "pending", scope = "mention", component = "identity",
        mention_id = id, event_index = event_index)
    }
    if (identical(decision$selection, "web_proposal") && !is.null(decision$web_proposal)) {
      unresolved_alternative <- any(vapply(external_alternatives, function(alternative) {
        !location_web_identities_distinct(
          decision$web_proposal, alternative, decision$canonical_name,
          alternative$canonical_name %||% NULL
        )
      }, logical(1)))
      if (unresolved_alternative) {
        add("identity_distinctness_unresolved",
          paste0(id, ": selected and alternative web identities are not demonstrably distinct"),
          severity = "pending", scope = "mention", component = "identity",
          mention_id = id, event_index = event_index)
      }
    }
    # Provenance: supplied IDs must be in bundle; cited web URLs must be opened.
    for (evidence in decision$source_evidence) {
      if (identical(evidence$kind, "supplied_candidate")) {
        if (!location_nonempty_string(evidence$candidate_id) || !is.null(evidence$url) ||
          !evidence$candidate_id %in% allowed) {
          add("supplied_evidence_unavailable",
            paste0(id, ": supplied evidence candidate is unavailable"),
            scope = "mention", component = "provenance", mention_id = id, event_index = event_index)
        }
      } else if (!is.null(evidence$candidate_id) || !location_nonempty_string(evidence$url) ||
        !url_opened(evidence$url)) {
        add("web_evidence_unopened", paste0(id, ": web evidence URL was not successfully opened"),
          scope = "mention", component = "provenance", mention_id = id, event_index = event_index)
      }
    }
    web_objects <- c(
      decision$external_alternatives,
      if (!is.null(decision$web_proposal)) list(decision$web_proposal) else list()
    )
    for (proposal in web_objects) {
      if (!url_opened(proposal$source_url)) {
        add("web_proposal_unopened", paste0(id, ": web proposal URL was not successfully opened"),
          scope = "mention", component = "provenance", mention_id = id, event_index = event_index)
      }
    }
    # Count-only bundle truncation: require materiality basis or incomplete flag.
    omitted <- as.integer(bundle$omitted_count %||% 0L) > 0L && !isTRUE(bundle$overflow_available)
    narrow_immaterial <- supported ||
      identical(decision$identity_status, "insufficient_description")
    if (omitted && !isTRUE(decision$candidate_truncation_material) &&
      (!narrow_immaterial || !location_nonempty_string(decision$candidate_truncation_basis))) {
      add("candidate_truncation_unresolved",
        paste0(
          id, ": omitted candidates require material truncation or a narrow materiality basis"
        ),
        scope = "mention", component = "evidence", mention_id = id, event_index = event_index)
    }
    if (omitted && isTRUE(decision$candidate_truncation_material)) {
      has_flag <- any(vapply(flags, function(flag) {
        identical(location_object_field(flag, "kind"), "candidate_truncation") &&
          (is.null(location_object_field(flag, "mention_id")) ||
            identical(location_object_field(flag, "mention_id"), id))
      }, logical(1)))
      if (!identical(decision$review_completeness, "incomplete") ||
        !identical(decision$stop_reason, "candidate_truncation") || !has_flag) {
        add("candidate_truncation_flag_missing",
          paste0(id, ": count-only shortened bundles require incomplete candidate_truncation"),
          scope = "mention", component = "evidence", mention_id = id, event_index = event_index)
      }
    }
    if (!omitted && isTRUE(decision$candidate_truncation_material)) {
      add("candidate_truncation_without_omissions",
        paste0(id, ": candidate_truncation_material requires omitted candidates"),
        scope = "mention", component = "evidence", mention_id = id, event_index = event_index)
    }
    event_key <- as.character(decision$event_index)
    event_scopes[[event_key]] <- c(
      event_scopes[[event_key]] %||% character(), decision$event_locality_scope
    )
  }

  # 5. Event-level consistency: conflicting non-unknown locality scopes require review.
  for (event_key in names(event_scopes)) {
    known <- setdiff(unique(event_scopes[[event_key]]), "unknown")
    if (length(known) > 1L) {
      add("event_scope_conflict",
        paste0("event ", event_key, ": conflicting event locality scopes require review"),
        severity = "pending", scope = "event", component = "eligibility",
        event_index = as.integer(event_key))
    }
  }

  # 6. Cross-mention web quotation budget: cap verbatim excerpts at 25 words per URL.
  web_evidence_rows <- unlist(lapply(valid_decisions, function(decision) {
    pages <- Filter(
      function(evidence) identical(evidence$kind, "web_page"), decision$source_evidence
    )
    lapply(pages, function(evidence) {
      list(
        mention_id = decision$mention_id, event_index = decision$event_index,
        evidence = evidence
      )
    })
  }), recursive = FALSE)
  if (length(web_evidence_rows)) {
    urls <- vapply(web_evidence_rows, function(row) {
      normalise_source_url(row$evidence$url)
    }, character(1))
    by_url <- split(web_evidence_rows, urls)
    for (url in names(by_url)) {
      words <- sum(vapply(by_url[[url]], function(row) {
        excerpt <- trimws(row$evidence$verbatim_excerpt %||% "")
        if (!nzchar(excerpt)) 0L else length(strsplit(excerpt, "[[:space:]]+")[[1]])
      }, integer(1)))
      if (words > 25L) {
        for (row in by_url[[url]]) {
          add("web_quote_limit", paste0(row$mention_id, ": web quotation limit exceeded for ", url),
            scope = "mention", component = "provenance", mention_id = row$mention_id,
            event_index = row$event_index)
        }
      }
    }
  }
  finalise_location_evaluation(findings)
}

# Identity and event-location dispositions
############################################################

# Allowed normalised place_level values for each event-location-eligible role
# (nearby_landmark, background_reference and operator_service_area are excluded).
eligible_location_levels <- list(
  source_asset = "asset",
  affected_water_feature = "water_body",
  affected_place = c("landmark", "street", "beach", "settlement", "informal_area"),
  aggregate_area = c(
    "beach", "water_body", "settlement", "informal_area", "local_authority", "region", "country"
  )
)

LOCATION_LEVELS <- c(
  "asset", "landmark", "street", "beach", "water_body", "settlement",
  "informal_area", "local_authority", "region", "country", "company_area"
)

# The model words a place level freely, such as "sewage treatment works" or
# "ceremonial county". A level that is not one of the names above takes the first
# level here whose pattern it contains.
LOCATION_LEVEL_PATTERNS <- c(
  # In compounds the named place can be next to a river without being the river.
  settlement = "\\blocality$",
  informal_area = "\\bvalley$",
  region = "\\bcatchment$",
  landmark = "\\b(bridge|building|promenade)$",
  street = "\\b(footpath|walkway)$",
  company_area = "(sewerage|operator|wastewater|water|company|supply) services? area",
  asset = paste0(
    "treatment (works|plant)|water recycling|pumping station|overflow|outfall|discharge|",
    "sewer|sewage works|rising main|\\btank|pipe|\\bcso\\b|facility|\\bdrain"
  ),
  local_authority = paste0(
    "borough|unitary|council|local authority|local government|civil parish|municipality|",
    "(metropolitan|urban|authority) district|^district$"
  ),
  region = "county|region|constituency|national park|province",
  beach = "beach|\\bsands\\b|foreshore",
  water_body = paste0(
    "\\b(river|stream|brook|beck|burn|canal|lake|harbour|estuary|bay)\\b|",
    "\\bsea\\b|reservoir|pond|creek|watercourse|waterway|water body|bathing water|marina|",
    "\\bdock|channel|\\bloch\\b|lagoon|strait|tidal|confluence|wetland|inlet|ditch"
  ),
  settlement = paste0(
    "town|city|village|hamlet|suburb|settlement|locality|neighbourhood|residential|housing"
  ),
  landmark = paste0(
    "bridge|airport|\\bpark\\b|reserve|station|school|hotel|premises|playground|play area|",
    "building|farm|memorial|house|pier|quay|stadium|club|nursery|garden|airfield|promenade|",
    "monument|prison|church|hospital|boatyard|industrial estate|\\bsite\\b|centre|venue|",
    "complex|resort|trail|open space|grounds|cave"
  ),
  street = "road|street|\\blane\\b|avenue|motorway|footpath|roundabout|junction|highway",
  informal_area = paste0(
    "\\barea\\b|coast|island|valley|peninsula|headland|archipelago|\\bfen\\b|\\bmoor\\b|estate"
  )
)

# Map common free-text place-level aliases to canonical LOCATION_LEVELS names.
normalise_location_level <- function(level) {
  if (is.null(level)) {
    return(NULL)
  }
  value <- tolower(trimws(gsub("[- ]", "_", level)))
  aliases <- c(
    facility = "asset", river = "water_body", stream = "water_body",
    estuary = "water_body", bay = "water_body", watercourse = "water_body",
    town = "settlement", city = "settlement", village = "settlement",
    school = "landmark", park = "landmark", recreation_ground = "landmark",
    unitary_authority_area = "local_authority", council_area = "local_authority",
    local_authority_area = "local_authority", administrative_area = "local_authority",
    state = "region"
  )
  if (value %in% names(aliases)) aliases[[value]] else value
}

# Resolve a model place_level to a canonical level via exact alias or first match in LOCATION_LEVEL_PATTERNS.
decision_location_level <- function(level) {
  value <- normalise_location_level(level)
  if (is.null(value) || value %in% LOCATION_LEVELS) return(value)
  words <- gsub("[_/]+", " ", value)
  hit <- which(vapply(LOCATION_LEVEL_PATTERNS, grepl, logical(1), x = words, perl = TRUE))
  if (length(hit)) names(hit)[1] else value
}

# Three-valued provisional eligibility for unsupported identities: FALSE if role
# is excluded, TRUE if mention type or any candidate class fits the role, else NA.
provisional_location_eligible <- function(decision, input) {
  excluded <- c("nearby_landmark", "background_reference", "operator_service_area")
  if (decision$event_role %in% excluded) return(FALSE)
  if (identical(decision$event_role, "unclear")) {
    return(NA)
  }
  allowed <- eligible_location_levels[[decision$event_role]]
  if (is.null(allowed)) {
    return(NA)
  }
  mention <- location_target_lookup(input)[[decision$mention_id]]
  original <- normalise_location_level(mention$type %||% NULL)
  bundle <- input$candidate_bundles[[decision$mention_id]]
  candidate_levels <- unique(vapply(bundle$candidates %||% list(), function(candidate) {
    normalise_location_level(candidate$feature_class %||% "") %||% ""
  }, character(1)))
  evidence_levels <- unique(
    c(original %||% character(), candidate_levels[nzchar(candidate_levels)])
  )
  if (length(intersect(evidence_levels, allowed))) TRUE else NA
}

# Derive independent identity_acceptance and event_location_acceptance tracks
# from a decision and its target findings. Any error invalidates both tracks;
# supported identities can still be accepted while event-location waits on
# eligibility or historical applicability.
acceptance_dispositions <- function(decision, input, findings = list()) {
  has_pending <- function(component) {
    any(vapply(findings, function(finding) {
      identical(finding$severity, "pending") && identical(finding$component, component)
    }, logical(1)))
  }
  has_nonhistorical_eligibility_pending <- any(vapply(findings, function(finding) {
    identical(finding$severity, "pending") && identical(finding$component, "eligibility") &&
      !identical(finding$rule_id, "review_incomplete")
  }, logical(1)))
  if (any(vapply(findings, function(finding) identical(finding$severity, "error"), logical(1)))) {
    return(list(identity_acceptance = "invalid", event_location_acceptance = "invalid"))
  }
  if (!identical(decision$identity_status, "supported")) {
    pending <- identical(decision$review_completeness, "incomplete") ||
      identical(decision$identity_status, "ambiguous")
    identity <- if (pending || has_pending("identity")) "pending_evidence" else "not_supported"
    provisional <- provisional_location_eligible(decision, input)
    event <- if (identical(provisional, FALSE)) {
      "ineligible"
    } else if (pending || is.na(provisional)) {
      "pending_eligibility"
    } else {
      "not_supported"
    }
    return(list(identity_acceptance = identity, event_location_acceptance = event))
  }

  incomplete_identity <- identical(decision$review_completeness, "incomplete") &&
    !location_historical_only_incomplete(decision)
  identity <- if (has_pending("identity") || incomplete_identity) {
    "pending_evidence"
  } else if (identical(decision$selection, "web_proposal")) {
    "pending_registry_import"
  } else if (identical(decision$stop_reason, "candidate_truncation")) {
    "pending_evidence"
  } else {
    "accepted"
  }
  level <- decision_location_level(decision$place_level)
  allowed <- eligible_location_levels[[decision$event_role]]
  excluded <- decision$event_role %in% c(
    "nearby_landmark", "background_reference", "operator_service_area"
  )
  event <- if (excluded) {
    "ineligible"
  } else if (!identical(identity, "accepted") || has_nonhistorical_eligibility_pending ||
    identical(decision$event_role, "unclear") || is.null(allowed) ||
    is.null(level) || !level %in% allowed) {
    "pending_eligibility"
  } else if (decision$historical_applicability %in% c("unverified", "conflicting")) {
    "pending_historical"
  } else {
    "accepted"
  }
  list(identity_acceptance = identity, event_location_acceptance = event)
}

# Assign terminal article state ("quarantined", "completed_partial" or
# "validated") and assemble per-target acceptance disposition records.
publish_location_response <- function(response, input, evaluation) {
  if (isTRUE(evaluation$article_blocking)) {
    return(list(state = "quarantined", acceptance_dispositions = list()))
  }
  targets <- unlist(input$target_mention_ids, use.names = FALSE)
  lookup <- location_target_lookup(input)
  decisions <- response$decisions %||% list()
  decision_ids <- vapply(decisions, function(decision) {
    id <- if (is.list(decision)) decision$mention_id else NULL
    if (is.character(id) && length(id) == 1L) id else NA_character_
  }, character(1))
  rows <- setNames(lapply(targets, function(id) {
    event_index <- lookup[[id]]$event_index
    matching <- which(!is.na(decision_ids) & decision_ids == id)
    findings <- location_findings_for_target(evaluation, id, event_index)
    issue_ids <- unique(vapply(findings, `[[`, character(1), "rule_id"))
    hard <- any(vapply(findings, function(finding) {
      identical(finding$severity, "error")
    }, logical(1)))
    if (length(matching) != 1L || hard) {
      return(list(
        event_index = event_index,
        validation_status = "invalid",
        issue_ids = as.list(issue_ids),
        identity_acceptance = "invalid",
        event_location_acceptance = "invalid",
        raw_place_level = NULL,
        normalized_place_level = NULL,
        review_completeness = NULL
      ))
    }
    decision <- decisions[[matching]]
    dispositions <- acceptance_dispositions(decision, input, findings)
    pending <- any(vapply(findings, function(finding) {
      identical(finding$severity, "pending")
    }, logical(1)))
    c(list(
      event_index = event_index,
      validation_status = if (pending) "pending" else "valid",
      issue_ids = as.list(issue_ids),
      raw_place_level = decision$place_level %||% NULL,
      normalized_place_level = decision_location_level(decision$place_level),
      review_completeness = decision$review_completeness %||% NULL
    ), dispositions)
  }), targets)
  has_invalid <- any(vapply(rows, function(row) {
    identical(row$validation_status, "invalid")
  }, logical(1)))
  list(
    state = if (has_invalid) "completed_partial" else "validated",
    acceptance_dispositions = rows
  )
}

# Saved decisions
############################################################

# The run directory that holds each article's decision. A saved run may keep some
# articles' decisions in a sibling run named by a receipt. Those count only when the
# sibling used the same prompt, schema, settings and article input.
decision_sources <- function(directory, info) {
  ids <- as.character(unlist(info$article_ids, use.names = FALSE))
  sources <- setNames(rep(directory, length(ids)), ids)
  receipts <- file.path(directory, c("reuse_receipt.json", "trial_reuse_receipt.json"))
  for (receipt_path in receipts[file.exists(receipts)]) {
    receipt <- read_batch_response(receipt_path)
    members <- names(receipt$articles)
    sibling <- file.path(dirname(directory), receipt$source_run_id)
    owner <- read_batch_response(file.path(sibling, "run_info.json"))
    stopifnot(all(sources[members] == directory))
    for (field in c("prompt_sha256", "schema_sha256", "scientific_settings")) {
      stopifnot(identical(json_key(info[[field]]), json_key(owner[[field]])))
    }
    for (id in members) {
      decision <- file.path(sibling, "articles", id, "lifecycle.json")
      stopifnot(
        !is.null(info$input_sha256[[id]]),
        identical(info$input_sha256[[id]], owner$input_sha256[[id]]),
        identical(file_sha256(decision), receipt$articles[[id]]$lifecycle_sha256)
      )
    }
    sources[members] <- sibling
  }
  sources
}
