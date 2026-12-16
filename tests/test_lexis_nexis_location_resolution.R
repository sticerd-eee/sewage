# Run from the project root with Rscript tests/test_lexis_nexis_location_resolution.R.
# Every article, response and web receipt here is synthetic, and no model is called.
source(
  here::here("scripts", "R", "03_data_enrichment", "resolve_lexis_nexis_place_mentions.R"),
  local = TRUE
)
source(here::here("scripts", "R", "utils", "lexis_nexis_location_worker.R"), local = TRUE)

expect_error <- function(expr, pattern) {
  error <- tryCatch(force(expr), error = identity)
  stopifnot(inherits(error, "error"), grepl(pattern, conditionMessage(error)))
}

schema <- jsonlite::read_json(here::here(
  "scripts", "prompts", "lexis_nexis", "location_resolution_schema.json"
))
validate_json_schema <- function(x, schema) {
  errors <- location_schema_errors(x, schema)
  if (length(errors)) stop(paste(errors, collapse = "; "), call. = FALSE)
}
validate_location_response <- function(response, input, receipts, schema) {
  errors <- location_repair_errors(evaluate_location_response(response, input, receipts, schema))
  if (length(errors)) stop(paste(errors, collapse = "; "), call. = FALSE)
}

# Response schema and source addresses
############################################################

# The schema sent to the model has none of the keywords that strict output rejects.
transport_schema <- codex_transport_schema(schema)
stopifnot(
  !grepl(
    '"allOf"|"if"|"then"|"else"|"minLength"|"minimum"|"minItems"|"uniqueItems"|"const"',
    json_key(transport_schema)
  ),
  identical(transport_schema$type, "object"),
  identical(transport_schema$additionalProperties, FALSE)
)
stopifnot(
  !identical(
    normalise_source_url("https://example.gov/a//b"),
    normalise_source_url("https://example.gov/a/b")
  ),
  !identical(
    normalise_source_url("https://example.gov/a/%2E/b"),
    normalise_source_url("https://example.gov/a/./b")
  ),
  identical(
    normalise_source_url("https://example.gov"), normalise_source_url("https://example.gov/")
  ),
  identical(normalise_source_url("https://example.gov/a/."), "https://example.gov/a/"),
  identical(normalise_source_url("https://example.gov/%c3%ad"), "https://example.gov/%C3%AD")
)

# Fixtures
############################################################

candidate <- list(
  candidate_id = "ipn:river-lea",
  source = "ipn",
  name = "River Lea",
  aliases = list("Lea"),
  feature_class = "water_body",
  locality = "London",
  country = "England",
  geometry_meaning = "representative line geometry; not incident geometry",
  vintage = "2023-12",
  effective_date = NULL,
  revocation_date = NULL,
  provenance = "baseline"
)

fixture_input <- function(omitted_count = 0L, role = "affected_place", type = "water_body") {
  list(
    article_id = "001",
    title = "River pollution",
    publication_date = "2024-01-01",
    body = "The River Lea received sewage from a burst sewer in 2020.",
    events = list(list(
      event_index = 1L,
      event_kind = "incident",
      period_text = "2020",
      evidence_quote = "The River Lea received sewage from a burst sewer in 2020.",
      mentions = list(list(
        mention_id = "001:1:1", name = "River Lea", type = type,
        original_role = role,
        quote = "The River Lea received sewage"
      ))
    )),
    target_mention_ids = list("001:1:1"),
    candidate_bundles = list(`001:1:1` = list(
      completeness = if (omitted_count) "truncated_count_only" else "complete",
      visible_candidate_count = 1L,
      omitted_count = omitted_count,
      overflow_available = FALSE,
      candidates = list(candidate)
    ))
  )
}

supported_decision <- function(selection = "supplied_candidate") {
  list(
    mention_id = "001:1:1",
    event_index = 1L,
    identity_status = "supported",
    selection = selection,
    selected_candidate_id = if (selection == "supplied_candidate") "ipn:river-lea" else NULL,
    canonical_name = "River Lea",
    place_level = "water_body",
    web_proposal = if (selection == "web_proposal") {
      list(
        source_url = "https://example.gov/river-lea",
        source_native_id = "river-lea",
        feature_type = "water_body",
        locality = "London",
        country = "England"
      )
    } else {
      NULL
    },
    alternative_candidate_ids = list(),
    rejected_candidates = list(),
    event_role = "affected_water_feature",
    article_evidence = list("The River Lea received sewage"),
    source_evidence = if (selection == "supplied_candidate") {
      list(list(
        kind = "supplied_candidate",
        candidate_id = "ipn:river-lea",
        url = NULL,
        publisher = "Ordnance Survey",
        supporting_fact = "The record identifies the named river.",
        verbatim_excerpt = NULL
      ))
    } else {
      list(list(
        kind = "web_page",
        candidate_id = NULL,
        url = "https://example.gov/river-lea",
        publisher = "Example authority",
        supporting_fact = "The page identifies the named river.",
        verbatim_excerpt = "River Lea"
      ))
    },
    rationale = "Article and source evidence identify the river.",
    remaining_issue = NULL,
    geometry_limitation = "No incident reach or point is assigned.",
    incident_geometry_status = "not_assigned",
    requires_review = TRUE,
    entity_scope = "england",
    event_locality_scope = "england",
    historical_applicability = "supported",
    incident_period = "2020",
    historical_basis = "The article dates the incident to 2020.",
    review_completeness = "complete",
    candidate_truncation_material = FALSE,
    candidate_truncation_basis = NULL,
    stop_reason = "sufficient_evidence",
    external_alternatives = list()
  )
}

response <- function(decision = supported_decision()) {
  list(
    article_id = "001",
    decisions = list(decision),
    review_flags = list()
  )
}

# Response checks
############################################################

input <- fixture_input()
validate_location_response(response(), input, list(), schema)
for (excerpt in c("", " ")) {
  decision <- supported_decision()
  decision$article_evidence <- list(excerpt)
  expect_error(validate_location_response(response(decision), input, list(), schema), "exact body")
}
blank_name <- supported_decision()
blank_name$canonical_name <- " "
expect_error(
  validate_location_response(response(blank_name), input, list(), schema), "nonblank name"
)

# An input whose target has no event index is refused before any model call.
bad_input <- input
bad_input$events[[1]]$event_index <- NULL
expect_error(preflight_location_input(bad_input), "event_index")

# A directly matched place is reviewed unless it is a country, and a place outside
# the study area never is.
matched <- data.frame(
  status = c("ambiguous", "resolved", "resolved", "out_of_scope", "no_reference_match"),
  type = c("settlement", "settlement", "country", "settlement", "country")
)
stopifnot(identical(review_targets(matched), c(TRUE, TRUE, FALSE, FALSE, TRUE)))

# The schema lets a field be null only under the conditions it states.
unresolved <- supported_decision()
unresolved$identity_status <- "no_supported_candidate"
unresolved$selection <- "none"
unresolved["selected_candidate_id"] <- list(NULL)
unresolved["canonical_name"] <- list(NULL)
unresolved["web_proposal"] <- list(NULL)
unresolved$source_evidence <- list()
unresolved$review_completeness <- "complete"
unresolved$stop_reason <- "reviewed_no_support"
unresolved$place_level <- "water_body"
expect_error(validate_json_schema(response(unresolved), schema), "place_level")
unresolved["place_level"] <- list(NULL)
validate_json_schema(response(unresolved), schema)

# Supplied IDs cannot be both selected and rejected.
overlap <- supported_decision()
overlap$rejected_candidates <- list(list(
  candidate_id = "ipn:river-lea", reason = "Wrong locality."
))
expect_error(validate_location_response(response(overlap), input, list(), schema), "disjoint")

# Web evidence needs a receipt for a page that was opened, not only searched for.
web <- supported_decision("web_proposal")
trace <- list(list(
  receipt_id = "ws_open_1", operation = "open_page", status = "completed",
  requested_url = "https://example.gov/river-lea",
  final_url = "https://example.gov/river-lea"
))
validate_location_response(response(web), input, trace, schema)
equivalent_trace <- trace
equivalent_trace[[1]]$requested_url <- "HTTPS://EXAMPLE.GOV:443/a/../river%2Dlea#details"
equivalent_trace[[1]]$final_url <- equivalent_trace[[1]]$requested_url
validate_location_response(response(web), input, equivalent_trace, schema)
other_path <- paste0(trace[[1]]$final_url, "/")
other_path_trace <- list(utils::modifyList(trace[[1]], list(
  requested_url = other_path, final_url = other_path
)))
expect_error(
  validate_location_response(response(web), input, other_path_trace, schema), "successfully opened"
)
redirect_trace <- trace
redirect_trace[[1]]$requested_url <- "https://example.gov/start"
redirect_trace[[1]]$final_url <- "https://example.gov/final"
redirect_trace[[1]]$redirects <- list("https://example.gov/river-lea")
validate_location_response(response(web), input, redirect_trace, schema)
expect_error(
  validate_location_response(response(web), input, list(), schema),
  "successfully opened"
)
search_trace <- trace
search_trace[[1]]$operation <- "search"
expect_error(
  validate_location_response(response(web), input, search_trace, schema),
  "successfully opened"
)

bad_flag <- response()
bad_flag$review_flags <- list(list(
  mention_id = "001:9:9", kind = "extraction_issue", detail = "Invented target."
))
expect_error(validate_location_response(bad_flag, input, list(), schema), "non-target mention_id")

# A proposal and an alternative that may be the same place are reported, not refused.
unresolved_identity <- function(decision, receipts = trace) {
  findings <- evaluate_location_response(response(decision), input, receipts, schema)$findings
  "identity_distinctness_unresolved" %in% vapply(findings, `[[`, character(1), "rule_id")
}
duplicate_web <- web
duplicate_web$external_alternatives <- list(list(
  canonical_name = "River Lea",
  source_url = "https://example.gov/river-lea",
  source_native_id = "river-lea",
  reason = "Duplicate of the selected proposal."
))
without_native_ids <- duplicate_web
without_native_ids$web_proposal["source_native_id"] <- list(NULL)
without_native_ids$external_alternatives[[1]]["source_native_id"] <- list(NULL)
mixed_native_ids <- without_native_ids
mixed_native_ids$web_proposal$source_native_id <- "river-lea"
other_page <- duplicate_web
other_page$external_alternatives[[1]]$source_url <- "https://example.gov/another-page"
other_page_trace <- c(trace, list(utils::modifyList(trace[[1]], list(
  receipt_id = "ws_open_2",
  requested_url = "https://example.gov/another-page",
  final_url = "https://example.gov/another-page"
))))
shared_source <- duplicate_web
shared_source$external_alternatives[[1]]$canonical_name <- "Lea navigation channel"
shared_source$external_alternatives[[1]]$source_native_id <- NULL
shared_source$web_proposal$source_native_id <- NULL
validate_location_response(response(duplicate_web), input, trace, schema)
stopifnot(
  unresolved_identity(duplicate_web),
  unresolved_identity(without_native_ids),
  unresolved_identity(mixed_native_ids),
  unresolved_identity(other_page, other_page_trace),
  !unresolved_identity(shared_source)
)

long_quote <- web
long_quote$source_evidence[[1]]$verbatim_excerpt <- paste(rep("word", 26L), collapse = " ")
expect_error(
  validate_location_response(response(long_quote), input, trace, schema),
  "quotation limit"
)
excerpts <- web
first <- excerpts$source_evidence[[1]]
first$verbatim_excerpt <- paste(rep("word", 14L), collapse = " ")
second <- first
second$url <- paste0(first$url, "#history")
excerpts$source_evidence <- list(first, second)
expect_error(
  validate_location_response(response(excerpts), input, trace, schema), "quotation limit"
)
second$url <- other_path
excerpts$source_evidence <- list(first, second)
validate_location_response(response(excerpts), input, c(trace, other_path_trace), schema)

# A decision on a truncated candidate list must say whether the omission matters.
expect_error(
  validate_location_response(response(utils::modifyList(supported_decision(), list(
    candidate_truncation_material = TRUE
  ))), fixture_input(omitted_count = 2L), list(), schema),
  "candidate_truncation"
)
truncated <- supported_decision()
truncated$review_completeness <- "incomplete"
truncated$candidate_truncation_material <- TRUE
truncated$stop_reason <- "candidate_truncation"
truncated$remaining_issue <- "Two candidates were omitted from the visible bundle."
truncated_response <- response(truncated)
truncated_response$review_flags <- list(list(
  mention_id = "001:1:1",
  kind = "candidate_truncation",
  detail = "Two candidates were omitted."
))
validate_location_response(
  truncated_response, fixture_input(omitted_count = 2L), list(), schema
)
immaterial <- supported_decision()
immaterial$candidate_truncation_material <- FALSE
immaterial$candidate_truncation_basis <- paste(
  "Authoritative article and source evidence uniquely identify the named river."
)
validate_location_response(
  response(immaterial), fixture_input(omitted_count = 2L), list(), schema
)

no_match_omitted <- unresolved
no_match_omitted$candidate_truncation_material <- FALSE
no_match_omitted$candidate_truncation_basis <- "Claimed immaterial."
expect_error(
  validate_location_response(
    response(no_match_omitted), fixture_input(omitted_count = 2L), list(), schema
  ),
  "narrow materiality basis"
)

incompatible <- supported_decision()
incompatible$event_role <- "source_asset"
incompatible_evaluation <- evaluate_location_response(
  response(incompatible), input, list(), schema
)
validate_location_response(response(incompatible), input, list(), schema)
stopifnot(
  !length(location_error_findings(incompatible_evaluation)),
  any(vapply(incompatible_evaluation$findings, function(finding) {
    identical(finding$rule_id, "role_level_incompatible") &&
      identical(finding$severity, "pending")
  }, logical(1)))
)
unknown_level <- supported_decision()
unknown_level$place_level <- "mystery_level"
validate_location_response(response(unknown_level), input, list(), schema)
unknown_evaluation <- evaluate_location_response(response(unknown_level), input, list(), schema)
stopifnot(any(vapply(unknown_evaluation$findings, function(finding) {
  identical(finding$rule_id, "role_level_incompatible") && identical(finding$severity, "pending")
}, logical(1))))

# Identity and event-location dispositions
############################################################

# Accepting an identity and accepting it as the event location are separate verdicts.
accepted <- acceptance_dispositions(supported_decision(), input)
stopifnot(
  identical(accepted$identity_acceptance, "accepted"),
  identical(accepted$event_location_acceptance, "accepted")
)
incompatible_acceptance <- acceptance_dispositions(
  incompatible, input, incompatible_evaluation$findings
)
stopifnot(
  identical(incompatible_acceptance$identity_acceptance, "accepted"),
  identical(incompatible_acceptance$event_location_acceptance, "pending_eligibility")
)
web_acceptance <- acceptance_dispositions(web, input)
stopifnot(
  identical(web_acceptance$identity_acceptance, "pending_registry_import"),
  identical(web_acceptance$event_location_acceptance, "pending_eligibility")
)
historical <- supported_decision()
historical$historical_applicability <- "unverified"
historical["incident_period"] <- list(NULL)
historical["historical_basis"] <- list(NULL)
historical$review_completeness <- "incomplete"
historical$stop_reason <- "awaiting_evidence"
historical$remaining_issue <- "Incident-era mapping is not verified."
historical_acceptance <- acceptance_dispositions(historical, input)
stopifnot(
  identical(historical_acceptance$identity_acceptance, "accepted"),
  identical(historical_acceptance$event_location_acceptance, "pending_historical")
)
historical_evaluation <- evaluate_location_response(response(historical), input, list(), schema)
historical_publication <- publish_location_response(
  response(historical), input, historical_evaluation
)
stopifnot(
  identical(
    historical_publication$acceptance_dispositions[["001:1:1"]]$identity_acceptance,
    "accepted"
  ),
  identical(
    historical_publication$acceptance_dispositions[["001:1:1"]]$event_location_acceptance,
    "pending_historical"
  )
)
incomplete_identity <- supported_decision()
incomplete_identity$review_completeness <- "incomplete"
incomplete_identity$stop_reason <- "tool_failure"
incomplete_identity$remaining_issue <- "Required identity evidence could not be opened."
incomplete_identity_acceptance <- acceptance_dispositions(incomplete_identity, input)
stopifnot(
  identical(incomplete_identity_acceptance$identity_acceptance, "pending_evidence"),
  identical(incomplete_identity_acceptance$event_location_acceptance, "pending_eligibility")
)
landmark <- supported_decision()
landmark$event_role <- "nearby_landmark"
landmark$place_level <- "landmark"
validate_location_response(response(landmark), input, list(), schema)
landmark_acceptance <- acceptance_dispositions(landmark, input)
stopifnot(
  identical(landmark_acceptance$identity_acceptance, "accepted"),
  identical(landmark_acceptance$event_location_acceptance, "ineligible")
)
background <- landmark
background$event_role <- "background_reference"
validate_location_response(response(background), input, list(), schema)
unclear_supported <- landmark
unclear_supported$event_role <- "unclear"
validate_location_response(response(unclear_supported), input, list(), schema)
stopifnot(
  identical(normalise_location_level("stream"), "water_body"),
  identical(normalise_location_level("site"), "site"),
  identical(normalise_location_level("recreation ground"), "landmark"),
  identical(normalise_location_level("unitary authority area"), "local_authority")
)

# A freely worded level of a decision counts as the level its words name, so a
# treatment works named as the source of a spill is an event location.
worded <- c(
  "Sewage treatment works" = "asset", "sewerage service area" = "company_area",
  "ceremonial county" = "region", "designated_bathing_water" = "water_body",
  "named bathing beach" = "beach", "suburban area" = "settlement", "road bridge" = "landmark",
  "named road" = "street", "informal coastal area" = "informal_area", "village" = "settlement",
  "postcode district" = "postcode_district", "riverside locality" = "settlement",
  "river valley" = "informal_area", "printing works" = "printing_works",
  "residential building" = "landmark", "riverside promenade" = "landmark"
)
stopifnot(identical(vapply(names(worded), decision_location_level, ""), worded))
works <- supported_decision()
works$event_role <- "source_asset"
works$place_level <- "sewage treatment works"
validate_location_response(response(works), input, list(), schema)
stopifnot(
  identical(acceptance_dispositions(works, input)$event_location_acceptance, "accepted"),
  !"role_level_incompatible" %in% vapply(
    evaluate_location_response(response(works), input, list(), schema)$findings,
    `[[`, "", "rule_id"
  )
)
works$place_level <- "ceremonial county"
stopifnot(
  identical(acceptance_dispositions(works, input)$event_location_acceptance, "pending_eligibility")
)

# A missing decision invalidates its own mention only, and every target gets a disposition.
partial_input <- input
partial_input$events[[1]]$mentions[[2]] <- utils::modifyList(
  partial_input$events[[1]]$mentions[[1]],
  list(mention_id = "001:1:2", name = "Lea channel")
)
partial_input$target_mention_ids <- list("001:1:1", "001:1:2")
partial_input$candidate_bundles[["001:1:2"]] <- partial_input$candidate_bundles[["001:1:1"]]
partial_evaluation <- evaluate_location_response(response(), partial_input, list(), schema)
partial_publication <- publish_location_response(response(), partial_input, partial_evaluation)
partial <- partial_publication$acceptance_dispositions
stopifnot(
  !isTRUE(partial_evaluation$article_blocking),
  identical(partial_publication$state, "completed_partial"),
  identical(sort(names(partial)), sort(unlist(partial_input$target_mention_ids))),
  identical(partial[["001:1:1"]]$identity_acceptance, "accepted"),
  identical(partial[["001:1:2"]]$identity_acceptance, "invalid"),
  identical(partial[["001:1:2"]]$event_location_acceptance, "invalid")
)

wrong_article <- response()
wrong_article$article_id <- "other"
wrong_article_evaluation <- evaluate_location_response(wrong_article, input, list(), schema)
stopifnot(isTRUE(wrong_article_evaluation$article_blocking))

malformed_decision <- response()
malformed_decision$decisions <- list(42)
malformed_decision_evaluation <- evaluate_location_response(
  malformed_decision, input, list(), schema
)
stopifnot(
  isTRUE(malformed_decision_evaluation$article_blocking),
  length(location_error_findings(malformed_decision_evaluation)) > 0L
)

malformed_flag <- response()
malformed_flag$review_flags <- list(FALSE)
malformed_flag_evaluation <- evaluate_location_response(malformed_flag, input, list(), schema)
stopifnot(
  isTRUE(malformed_flag_evaluation$article_blocking),
  length(location_error_findings(malformed_flag_evaluation)) > 0L
)

scope_decision_one <- supported_decision()
scope_decision_two <- supported_decision()
scope_decision_two$mention_id <- "001:1:2"
scope_decision_two$event_locality_scope <- "outside_england"
scope_response <- response()
scope_response$decisions <- list(scope_decision_one, scope_decision_two)
scope_evaluation <- evaluate_location_response(scope_response, partial_input, list(), schema)
scope_publication <- publish_location_response(scope_response, partial_input, scope_evaluation)
stopifnot(
  identical(scope_publication$state, "validated"),
  all(vapply(scope_publication$acceptance_dispositions, function(row) {
    identical(row$identity_acceptance, "accepted") &&
      identical(row$event_location_acceptance, "pending_eligibility")
  }, logical(1))),
  any(vapply(scope_evaluation$findings, function(finding) {
    identical(finding$rule_id, "event_scope_conflict") &&
      identical(finding$scope, "event")
  }, logical(1)))
)

# An unresolved mention can stay eligible as an event location without a place level.
unresolved$event_role <- "affected_water_feature"
pending <- acceptance_dispositions(unresolved, input)
stopifnot(
  identical(pending$identity_acceptance, "not_supported"),
  identical(pending$event_location_acceptance, "not_supported")
)
unresolved$review_completeness <- "incomplete"
unresolved$stop_reason <- "awaiting_evidence"
unresolved$remaining_issue <- "A plausible river identity remains unverified."
unresolved$alternative_candidate_ids <- list("ipn:river-lea")
pending <- acceptance_dispositions(unresolved, input)
stopifnot(
  identical(pending$identity_acceptance, "pending_evidence"),
  identical(pending$event_location_acceptance, "pending_eligibility"),
  is.null(unresolved$place_level)
)

# Web receipts
############################################################

# One receipt per search and per opened page.
events <- list(
  list(type = "item.completed", item = list(
    id = "ws_search_1", type = "web_search_call", status = "completed",
    action = list(type = "search", queries = list("River Lea official"))
  )),
  list(type = "item.completed", item = list(
    id = "ws_open_1", type = "web_search_call", status = "completed",
    action = list(type = "open_page", url = "https://example.gov/river-lea")
  )),
  list(type = "turn.completed", usage = list(
    input_tokens = 120L, cached_input_tokens = 20L, output_tokens = 45L
  ))
)
receipts <- extract_web_receipts(events, run_id = "fixture", attempt = 1L)
stopifnot(
  identical(vapply(receipts, `[[`, character(1), "receipt_id"), c("ws_search_1", "ws_open_1")),
  identical(vapply(receipts, `[[`, character(1), "operation"), c("search", "open_page"))
)

# Codex reports an opened page as a result reference under an item whose `id` key
# appears twice. The receipt takes the reference, which is what a response cites.
cli_shape <- list(list(
  type = "item.completed",
  item = structure(list(
    "item_2", "web_search", "call_2", "", list(type = "other"),
    list(list(ref_id = "turn1view0", url = "https://example.gov/opened"))
  ), names = c("id", "type", "id", "query", "action", "results"))
))
cli_receipts <- extract_web_receipts(cli_shape, run_id = "fixture", attempt = 1L)
stopifnot(
  length(cli_receipts) == 1L,
  identical(cli_receipts[[1]]$receipt_id, "turn1view0"),
  identical(cli_receipts[[1]]$operation, "open_page"),
  identical(cli_receipts[[1]]$final_url, "https://example.gov/opened")
)
failed_open_shape <- list(list(
  type = "item.completed",
  item = list(
    id = "call_failed", type = "web_search",
    action = list(type = "open_page", url = "https://example.gov/fails"),
    results = list(list(ref_id = "turn2view0", url = NULL, title = "Internal Error"))
  )
))
failed_receipt <- extract_web_receipts(failed_open_shape, run_id = "fixture", attempt = 1L)[[1]]
stopifnot(
  identical(failed_receipt$receipt_id, "turn2view0"),
  identical(failed_receipt$requested_url, "https://example.gov/fails"),
  is.null(failed_receipt$final_url),
  identical(failed_receipt$status, "failed")
)
redirect_shape <- list(list(
  type = "item.completed",
  item = list(
    id = "call_redirect", type = "web_search", status = "completed",
    action = list(
      type = "open_page", url = "https://example.gov/start",
      redirects = list("https://example.gov/middle")
    ),
    results = list(list(
      ref_id = "turn3view0", url = "https://example.gov/final",
      redirects = list("https://example.gov/middle")
    ))
  )
))
redirect_receipt <- extract_web_receipts(redirect_shape, run_id = "fixture", attempt = 1L)[[1]]
stopifnot(
  identical(redirect_receipt$requested_url, "https://example.gov/start"),
  identical(redirect_receipt$final_url, "https://example.gov/final"),
  identical(unlist(redirect_receipt$redirects), "https://example.gov/middle")
)

# Model calls
############################################################

# A repair request carries the redirects and sources of the pages already opened.
repair_request <- location_attempt_request(input, 2L, response(), "fixture", list(list(
  operation = "open_page", status = "completed",
  requested_url = "https://example.gov/start", final_url = "https://example.gov/final",
  redirects = list("https://example.gov/middle"), source_urls = list("https://example.gov/source")
)))
stopifnot(
  identical(unlist(repair_request$retained_web_trace[[1]]$redirects), "https://example.gov/middle"),
  identical(
    unlist(repair_request$retained_web_trace[[1]]$source_urls), "https://example.gov/source"
  )
)

# Only a call with web search starts Codex with search and the code-mode host.
config <- list(
  model = "gpt-6.1-sol", effort = "medium", prompt_path = "/prompt.md",
  schema_path = "/schema.json"
)
args <- codex_args(config, "/isolated", "/last.json", web_search = TRUE)
repair_args <- codex_args(config, "/isolated", "/last.json")
stopifnot(
  args[1] == "--search",
  args[which(args == "-m") + 1L] == "gpt-6.1-sol",
  any(grepl('model_reasoning_effort="medium"', args, fixed = TRUE)),
  !any(grepl('web_search="disabled"', args, fixed = TRUE)),
  !"code_mode_host" %in% args,
  "--output-schema" %in% args,
  !"--search" %in% repair_args,
  repair_args[match("code_mode_host", repair_args) - 1L] == "--disable"
)

# A missing alias is dropped from a candidate, not written as null or "NA".
candidate_row <- list(
  entity_id = "test:1", source = "test", name = "Test", component = NA_character_,
  raw_alias = "Alias", entity_class = "settlement", qualifiers = NA_character_,
  country = "England", geometry_meaning = "representative", vintage = NA_character_,
  retrieval_method = "fixture"
)
stopifnot(identical(baseline_candidate(candidate_row)$aliases, list("Alias")))

# A directly matched place gets a visible slot even when its name ranked below the cap.
direct <- as.data.frame(candidate_row)[rep(1L, 3L), ]
direct$entity_id <- paste0("test:", 1:3)
direct$accepted <- c(FALSE, FALSE, TRUE)
capped <- build_candidate_bundle(direct, NULL, NULL, 2L)
stopifnot(
  identical(unname(vapply(capped$candidates, `[[`, character(1), "candidate_id")), direct$entity_id[c(1, 3)]),
  capped$visible_candidate_count == 2L, capped$omitted_count == 1L
)

# An interrupted repair resumes from the saved first response.
directory <- tempfile()
dir.create(directory)
calls <- integer()
submit <- function(input, config, attempt, previous, errors, receipts) {
  calls <<- c(calls, attempt)
  if (attempt == 1L) return(list(response = response(overlap), receipts = list()))
  if (length(calls) == 2L) stop("fixture interruption")
  stopifnot(length(errors) > 0L)
  list(response = response(), receipts = list())
}
config <- list(max_attempts = 2L)
expect_error(
  resolve_fresh_article(input, directory, config, schema, submit), "fixture interruption"
)
result <- resolve_fresh_article(input, directory, config, schema, submit)
stopifnot(identical(calls, c(1L, 2L, 2L)), result$state == "validated")

# Replay of saved decisions
############################################################

# A changed sibling needs a contextual review tied to the decision and both inputs.
path <- file.path(directory, "lifecycle.json")
key <- input$target_mention_ids[[1]]
replay <- function(new, saved = input, source_run = "source", review = NULL) {
  reuse_article(
    input$article_id, new, article_manifest(saved), article_manifest(new), path, source_run,
    schema, review
  )
}
sibling <- input
sibling$events[[1]]$mentions[[2]] <- utils::modifyList(
  input$events[[1]]$mentions[[1]], list(mention_id = "other")
)
fewer_candidates <- sibling
fewer_candidates$candidate_bundles[[key]]$candidates <- list()
review_record <- function(current) {
  data.frame(article_id = input$article_id, mention_id = key, source_run = "source",
             source_decision_sha256 = file_sha256(path), independent = "yes",
             previous_input_sha256 = article_signature(article_manifest(input)),
             current_input_sha256 = article_signature(article_manifest(current)))
}
review <- review_record(sibling)
stopifnot(
  replay(input)$decision_basis[[key]] == "article_replay",
  replay(sibling)$decision_basis[[key]] == "pending_review",
  replay(sibling, review = review)$decision_basis[[key]] == "mention_reuse",
  replay(fewer_candidates, review = review_record(fewer_candidates))$decision_basis[[key]] ==
    "pending_review"
)
for (field in c("source_run", "source_decision_sha256", "current_input_sha256",
                "previous_input_sha256", "mention_id", "article_id", "independent")) {
  other <- review
  other[[field]] <- "different"
  stopifnot(replay(sibling, review = other)$decision_basis[[key]] == "pending_review")
}

# An unchanged article takes its dispositions from the current rules, not the saved ones.
saved_bytes <- readBin(path, "raw", file.size(path))
stale <- read_batch_response(path)
current <- stale$acceptance_dispositions[[key]]$event_location_acceptance
stale$acceptance_dispositions[[key]]$event_location_acceptance <- "stale"
write_json_file(stale, path)
stopifnot(
  identical(replay(input)$acceptance_dispositions[[key]]$event_location_acceptance, current)
)
writeBin(saved_bytes, path)

# A mention-level reuse keeps its label when the run that made it is replayed.
write_json_file(replay(sibling, review = review), path)
stopifnot(replay(sibling, sibling, "later")$decision_basis[[key]] == "mention_reuse")

# A truncated lifecycle must rebuild from the previously saved attempt.
resume_dir <- tempfile()
dir.create(resume_dir)
resume_calls <- 0L
submit_once <- function(...) {
  resume_calls <<- resume_calls + 1L
  list(response = response(), receipts = list())
}
resume_input <- fixture_input()
resume_ids <- unlist(resume_input$target_mention_ids, use.names = FALSE)
attempt_path <- file.path(resume_dir, "attempt_01.json")
state_path <- file.path(resume_dir, "lifecycle.json")
writeLines("{", attempt_path)
resolve_fresh_article(resume_input, resume_dir, list(max_attempts = 1L), schema, submit_once)
first_attempt <- file_sha256(attempt_path)
stopifnot(resume_calls == 1L, fresh_article_complete(state_path, resume_input$article_id, resume_ids))
writeLines("{", state_path)
stopifnot(!fresh_article_complete(state_path, resume_input$article_id, resume_ids))
resolve_fresh_article(resume_input, resume_dir, list(max_attempts = 1L), schema, submit_once)
stopifnot(resume_calls == 1L, identical(file_sha256(attempt_path), first_attempt),
          fresh_article_complete(state_path, resume_input$article_id, resume_ids))

# An article-wide failure stays quarantined on an exact replay. Changed evidence
# needs a new review and cannot inherit the failed model response.
quarantine_dir <- tempfile()
dir.create(quarantine_dir)
wrong_article <- function(...) {
  list(response = utils::modifyList(response(), list(article_id = "different")), receipts = list())
}
failed <- resolve_fresh_article(resume_input, quarantine_dir, list(max_attempts = 1L), schema,
                                wrong_article)
manifest <- article_manifest(resume_input)
failed_path <- file.path(quarantine_dir, "lifecycle.json")
quarantined <- reuse_article(resume_input$article_id, resume_input, manifest, manifest,
                             failed_path, "source", schema)
stopifnot(failed$state == "quarantined", quarantined$state == "quarantined",
          identical(quarantined$origin_run_id, "source"),
          identical(quarantined$model_response, failed$model_response))

match_dir <- tempfile()
search_dir <- tempfile()
dir.create(match_dir)
dir.create(search_dir)
write_json_file(list(run_id = "match", adjudication_run = "new"),
                file.path(match_dir, "run_info.json"))
write_json_file(list(match_run = "match", adjudication_run = "old"),
                file.path(search_dir, "run_info.json"))
expect_error(location_paths(list(search_dir = search_dir, match_dir = match_dir)), "match run")

cat("Location response rules, web receipts, model calls and replay of saved decisions passed.\n")
