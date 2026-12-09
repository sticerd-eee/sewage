############################################################
# LexisNexis Extraction Adjudication Utilities
# Project: Sewage
############################################################

# Shared helpers for adjudicate_lexis_nexis_extractions.R: compare three
# extraction runs per article, route unanimous vs disputed articles, build
# blinded A/B/C candidate payloads, validate provenance/overrides, and run
# token-budgeted Codex batches.
# Source lexis_nexis_runs.R and lexis_nexis_extraction.R first.

# Canonical comparison, votes and routing
############################################################

# Extraction-schema place types ordered from finest (1) to coarsest (11) for finest_place_type.
TYPE_RANK <- c(asset = 1, landmark = 2, street = 3, beach = 4, water_body = 5,
               settlement = 6, informal_area = 7, local_authority = 8,
               region = 9, company_area = 10, country = 11)

# Light case/whitespace/leading-"the" normaliser (keeps punctuation so substantive name changes still adjudicate).
light_name <- function(x) sub("^the ", "", tolower(trimws(gsub("\\s+", " ", x, perl = TRUE))))

# Compare event fields and place names, types and roles regardless of order.
# Quotes and article reasons are excluded from this comparison.
mention_key <- function(m) json_key(list(name = light_name(m$name), type = m$type, role = m$role))
event_key <- function(e) json_key(list(
  event_kind = e$event_kind, pathway = sort(unlist(e$pathway)), operator = e$operator,
  polluter_type = e$polluter_type, period_text = e$period_text, non_uk = e$non_uk,
  mentions = sort(vapply(e$mentions, mention_key, character(1)))
))
extraction_key <- function(r) sort(vapply(r$events, event_key, character(1)))

# Derive the four headline article-level outcomes tracked for 2-of-3 majority voting and override auditing.
article_outcomes <- function(r) {
  types <- unlist(lapply(r$events, function(e) vapply(e$mentions, `[[`, character(1), "type")))
  list(any_event = as.integer(length(r$events) > 0),
       any_storm_overflow = as.integer(any(vapply(r$events, function(e) "storm_overflow" %in% unlist(e$pathway), logical(1)))),
       event_count = length(r$events),
       finest_place_type = if (length(types)) names(which.min(TYPE_RANK[unique(types)])) else "none")
}

# Tally 3-run majorities, unanimity, and three-way splits across the four headline outcomes.
article_votes <- function(records) {
  stopifnot(length(records) == 3L)
  outcomes <- lapply(records, article_outcomes)
  lapply(setNames(names(outcomes[[1]]), names(outcomes[[1]])), function(field) {
    values <- vapply(outcomes, function(o) as.character(o[[field]]), character(1))
    counts <- table(values)
    list(majority = if (max(counts) >= 2) names(counts)[which.max(counts)] else NULL,
         counts = as.list(as.integer(counts)) |> setNames(names(counts)),
         unanimous = length(counts) == 1L, three_way_split = length(counts) == 3L)
  })
}

# Exact verbatim substring checks (intentionally stricter than normalise_text() so altered quotes adjudicate).
quote_valid <- function(q, text) is.character(q) && length(q) == 1L && nzchar(trimws(q)) && grepl(q, text, fixed = TRUE)
quotes_valid <- function(r, text) all(vapply(r$events, function(e) {
  quote_valid(e$evidence_quote, text) && all(vapply(e$mentions, function(m) {
    quote_valid(m$quote, text) && quote_valid(m$name, m$quote)
  }, logical(1)))
}, logical(1)))

# Route an article to "unanimous" if all three extractions match substantively
# and at least one passes exact quote checks; otherwise "adjudicate".
route_article <- function(records, text) {
  keys <- lapply(records, extraction_key)
  unanimous <- identical(keys[[1]], keys[[2]]) && identical(keys[[1]], keys[[3]])
  valid <- vapply(records, quotes_valid, logical(1), text = text)
  # If all three extractions agree, take the first whose quotes pass the exact-match
  # checks. Otherwise, or if none passes, send the article for adjudication.
  list(route = if (unanimous && any(valid)) "unanimous" else "adjudicate",
       chosen = if (unanimous && any(valid)) which(valid)[1] else NA_integer_,
       substantive_unanimity = unanimous, all_quotes_valid = all(valid))
}

# Blinding and job assembly
############################################################

# Permute the three source runs into blinded labels A/B/C with local event and
# mention IDs under an article-specific seed to avoid run-order bias.
blind_candidates <- function(records, source_runs, seed) {
  set.seed(seed)
  order <- sample.int(3L)
  candidates <- lapply(seq_along(order), function(i) {
    r <- records[[order[i]]][c("article_id", "reason", "events")]
    label <- LETTERS[i]
    list(candidate_id = label, extraction = r,
         event_ids = as.list(paste0(label, ":E", seq_along(r$events)))[seq_along(r$events)],
         mention_ids = unlist(lapply(seq_along(r$events), function(e) {
           as.list(paste0(label, ":E", e, ":M", seq_along(r$events[[e]]$mentions)))[seq_along(r$events[[e]]$mentions)]
         }), recursive = FALSE) %||% list())
  })
  list(candidates = candidates, mapping = setNames(source_runs[order], LETTERS[1:3]))
}

# Build one article's adjudication job: verify three distinct underlying extraction
# sources, compute majority votes, blind candidates deterministically, and set route.
build_adjudication_job <- function(article, records, source_runs, seed) {
  id <- article$article_id
  text <- paste(article$heading, article$body, sep = "\n")
  lineage <- setNames(lapply(records, attr, "source_lineage"), source_runs)
  origins <- vapply(source_runs, function(run) {
    row <- lineage[[run]]$articles
    row[["source_run"]] %||% row[["run_id"]] %||% run
  }, character(1))
  if (anyDuplicated(tolower(origins))) {
    stop("Three distinct extraction sources required for article ", id, call. = FALSE)
  }
  votes <- article_votes(records)
  # Use an article-specific seed to reproduce the candidate order on replay.
  seed <- strtoi(substr(digest::digest(paste(seed, id), algo = "sha256"), 1, 7), 16L)
  blinded <- blind_candidates(records, source_runs, seed)
  fields <- intersect(c("article_id", "source", "date", "heading", "body"), names(article))
  article <- lapply(article[fields], as.character)
  majority <- lapply(names(votes), function(field) {
    value <- votes[[field]]$majority
    if (!is.null(value) && field != "finest_place_type") as.integer(value) else value
  }) |> setNames(names(votes))
  list(id = id, text = text, votes = votes, route = route_article(records, text),
       source_lineage = lineage,
       mapping = blinded$mapping, candidates = blinded$candidates,
       payload = list(article = article, majority = majority, candidates = blinded$candidates))
}

# Provenance validation and auto-adjudication
############################################################

# Index all blinded candidate events (A:E1) and mentions (A:E1:M1) for provenance lookup.
candidate_registry <- function(candidates) {
  events <- mentions <- list()
  for (candidate in candidates) {
    label <- candidate$candidate_id
    for (i in seq_along(candidate$extraction$events)) {
      e <- candidate$extraction$events[[i]]
      events[[paste0(label, ":E", i)]] <- e
      for (j in seq_along(e$mentions)) {
        mentions[[paste0(label, ":E", i, ":M", j)]] <- e$mentions[[j]]
      }
    }
  }
  list(events = events, mentions = mentions)
}

# Return headline outcome fields where the adjudicated result differs from a 2+ run majority.
majority_overrides <- function(out, votes) {
  final <- article_outcomes(out)
  overridden <- vapply(names(votes), function(k) {
    !is.null(votes[[k]]$majority) && as.character(final[[k]]) != votes[[k]]$majority
  }, logical(1))
  names(votes)[overridden]
}

# Validate an adjudication against schema, exact quotes, and provenance rules:
# every final event/mention must cite blinded candidate IDs, mention names must
# light_name()-match a cited candidate (new places require review_flags), and
# every departure from a 2-of-3 majority outcome must supply an override_reason.
validate_adjudication <- function(out, candidates, text, votes, schema) {
  validate_schema(out, schema)
  if (out$article_id != candidates[[1]]$extraction$article_id) stop("Wrong article_id")
  problems <- extraction_problems(out)
  if (length(problems)) stop(paste(problems, collapse = "; "))
  if (!quotes_valid(out, text)) stop("Invalid exact quote")
  if (!nzchar(trimws(out$reason))) stop("Missing decision reason")
  registry <- candidate_registry(candidates)
  # Every final event and place mention must cite at least one candidate ID.
  check_refs <- function(rows, field, allowed, expected, key) {
    keys <- vapply(rows, key, character(1))
    if (anyDuplicated(keys) || !setequal(keys, expected)) stop("Incomplete or duplicate provenance indexes")
    for (row in rows) {
      refs <- unlist(row[[field]])
      if (!length(refs) || anyDuplicated(refs) || !all(refs %in% allowed)) stop("Invalid candidate provenance refs")
    }
  }
  check_refs(out$event_provenance, "candidate_event_ids", names(registry$events),
             as.character(seq_along(out$events)), function(r) as.character(r$event_index))
  expected <- unlist(lapply(seq_along(out$events), function(i) {
    paste(i, seq_along(out$events[[i]]$mentions), sep = ":", recycle0 = TRUE)
  }))
  check_refs(out$mention_provenance, "candidate_mention_ids", names(registry$mentions), expected,
             function(r) paste(r$event_index, r$mention_index, sep = ":"))
  for (row in out$mention_provenance) {
    mention <- out$events[[row$event_index]]$mentions[[row$mention_index]]
    source_names <- vapply(
      registry$mentions[unlist(row$candidate_mention_ids)], `[[`, character(1), "name"
    )
    if (!light_name(mention$name) %in% light_name(source_names)) {
      stop("Place name does not match its cited candidates; flag missed places for review")
    }
  }
  fields <- vapply(out$override_reasons, `[[`, character(1), "field")
  if (anyDuplicated(fields) || !setequal(majority_overrides(out, votes), fields)) {
    stop("Missing or duplicate majority override reason")
  }
  for (row in c(out$override_reasons, out$review_flags)) if (!nzchar(trimws(row$reason))) stop("Empty reason")
  for (row in out$review_flags) {
    if (!nzchar(trimws(row$proposed_extraction))) stop("Missing review proposal")
    if (!quote_valid(row$evidence_quote, text)) stop("Invalid review evidence quote")
  }
  invisible(TRUE)
}

# Synthesise a schema-valid adjudication directly from the chosen unanimous candidate with 1:1 provenance.
auto_adjudication <- function(candidate) {
  r <- candidate$extraction
  label <- candidate$candidate_id
  c(r, list(base_candidate = label,
    event_provenance = lapply(seq_along(r$events), function(i) {
      list(event_index = i, candidate_event_ids = list(paste0(label, ":E", i)))
    }),
    mention_provenance = unlist(lapply(seq_along(r$events), function(i) {
      lapply(seq_along(r$events[[i]]$mentions), function(j) {
        list(event_index = i, mention_index = j, candidate_mention_ids = list(paste0(label, ":E", i, ":M", j)))
      })
    }), recursive = FALSE) %||% list(),
    override_reasons = list(), review_flags = list()))
}

# Source extraction loading and diagnostics
############################################################

# Load one extraction run's Parquet tables into nested per-article records, checking
# key uniqueness, consecutive 1..N indexes, parent-child run/batch lineage, and schema.
read_extraction_run <- function(run_dir, schema) {
  read <- function(name) as.data.frame(arrow::read_parquet(file.path(run_dir, paste0(name, ".parquet"))))
  articles <- read("extractions")
  events <- read("events")
  mentions <- read("mentions")
  require_columns <- function(d, cols) {
    if (!all(cols %in% names(d))) {
      stop("Missing source columns in ", run_dir, ": ", toString(setdiff(cols, names(d))),
           call. = FALSE)
    }
  }
  require_columns(articles, c("article_id", "reason", "n_events"))
  require_columns(events, c("article_id", "event_index", "event_kind", "pathway", "operator",
                            "polluter_type", "period_text", "non_uk", "evidence_quote", "n_mentions"))
  require_columns(mentions, c("article_id", "event_index", "mention_index", "name", "type", "role", "quote"))
  if (anyNA(articles$article_id) || anyDuplicated(articles$article_id) ||
      any(!nzchar(articles$article_id))) {
    stop("Invalid source article IDs", call. = FALSE)
  }
  event_keys <- paste(events$article_id, events$event_index, sep = ":")
  mention_keys <- paste(mentions$article_id, mentions$event_index, mentions$mention_index, sep = ":")
  if (anyDuplicated(event_keys) || anyDuplicated(mention_keys)) {
    stop("Duplicate source event/mention keys", call. = FALSE)
  }
  if (!all(events$article_id %in% articles$article_id) ||
      !all(paste(mentions$article_id, mentions$event_index, sep = ":") %in% event_keys)) {
    stop("Orphan source event/mention", call. = FALSE)
  }
  # A merged export names the original reading in source_run. An article and
  # its events and mentions must come from the same reading and batch.
  run <- basename(run_dir)
  for (child in list(events, mentions)) {
    if (!nrow(child)) next
    parent <- match(child$article_id, articles$article_id)
    for (field in c("run_id", "source_run", "batch")) {
      if (!identical(child[[field]], articles[[field]][parent])) {
        stop("Extraction ", field, " differs between article and child rows in ", run,
             call. = FALSE)
      }
    }
  }
  consecutive <- function(index) isTRUE(all(index == seq_along(index)))
  nullable <- function(x) if (is.na(x)) NULL else as.character(x)
  rows <- lapply(seq_len(nrow(articles)), function(a) {
    id <- articles$article_id[a]
    evs <- events[events$article_id == id, , drop = FALSE]
    evs <- evs[order(evs$event_index), , drop = FALSE]
    if (is.na(articles$n_events[a]) || nrow(evs) != articles$n_events[a] ||
        !consecutive(evs$event_index)) {
      stop("Source event count/index mismatch: ", id, call. = FALSE)
    }
    list(article_id = id, reason = articles$reason[a], events = lapply(seq_len(nrow(evs)), function(i) {
      e <- evs[i, , drop = FALSE]
      ms <- mentions[mentions$article_id == id & mentions$event_index == i, , drop = FALSE]
      ms <- ms[order(ms$mention_index), , drop = FALSE]
      if (is.na(e$n_mentions) || nrow(ms) != e$n_mentions ||
          !consecutive(ms$mention_index)) {
        stop("Source mention count/index mismatch: ", id, call. = FALSE)
      }
      list(event_kind = e$event_kind, pathway = as.list(strsplit(e$pathway, ";", fixed = TRUE)[[1]]),
           operator = nullable(e$operator), polluter_type = e$polluter_type,
           period_text = nullable(e$period_text), non_uk = as.integer(e$non_uk),
           evidence_quote = e$evidence_quote,
           mentions = lapply(seq_len(nrow(ms)), function(j) as.list(ms[j, c("name", "type", "role", "quote"), drop = FALSE])))
    }))
  })
  for (row in rows) {
    validate_schema(row, schema)
    errors <- extraction_problems(row)
    if (length(errors)) stop(paste(errors, collapse = "; "), call. = FALSE)
  }
  # Lineage is kept as an attribute so it stays out of the candidate payloads sent to the model.
  for (i in seq_along(rows)) {
    id <- articles$article_id[i]
    lineage <- function(d) {
      cols <- intersect(c("article_id", "event_index", "mention_index", "source_run", "run_id", "batch"), names(d))
      d[d$article_id == id, cols, drop = FALSE]
    }
    attr(rows[[i]], "source_lineage") <- list(articles = lineage(articles), events = lineage(events), mentions = lineage(mentions))
  }
  setNames(rows, articles$article_id)
}

# A split occurs when two or more final events cite the same candidate event.
split_diagnostics <- function(results) {
  refs <- tibble::tibble(article_id = character(), candidate_event_id = character(), final_event_index = integer())
  for (r in results) {
    for (p in r$event_provenance) {
      refs <- dplyr::bind_rows(refs, tibble::tibble(article_id = r$article_id,
        candidate_event_id = as.character(unlist(p$candidate_event_ids)),
        final_event_index = as.integer(p$event_index)))
    }
  }
  refs |>
    dplyr::distinct() |>
    dplyr::group_by(article_id, candidate_event_id) |>
    dplyr::summarise(n_final_events = dplyr::n(),
      final_event_indexes = paste(sort(final_event_index), collapse = ";"), .groups = "drop") |>
    dplyr::filter(n_final_events > 1L)
}

# Batched requests under a common prompt and schema
############################################################

# Wrap the per-article adjudication schema in an {adjudications: [...]} batch envelope.
adjudication_batch_schema <- function(article_schema) {
  list(type = "object", additionalProperties = FALSE, required = list("adjudications"),
       properties = list(adjudications = list(type = "array", items = article_schema)))
}

# Budget three UTF-8 bytes per input token when allocating articles to batches.
estimate_adjudication_tokens <- function(x) ceiling(nchar(enc2utf8(x), type = "bytes") / 3)

# Greedy bin-pack articles within batch_size and max_input_tokens; isolate articles
# exceeding the token ceiling alone as oversized.
pack_adjudication_batches <- function(sizes, batch_size, max_input_tokens, shared_tokens) {
  batches <- list()
  current <- integer()
  used <- shared_tokens
  oversized <- integer()
  for (i in seq_along(sizes)) {
    size <- sizes[[i]]
    if (shared_tokens + size > max_input_tokens) {
      oversized <- c(oversized, i)
      next
    }
    if (length(current) && (length(current) >= batch_size || used + size > max_input_tokens)) {
      batches[[length(batches) + 1L]] <- current
      current <- integer()
      used <- shared_tokens
    }
    current <- c(current, i)
    used <- used + size
  }
  if (length(current)) batches[[length(batches) + 1L]] <- current
  list(batches = batches, oversized = oversized)
}

# Match returned records by article ID. A missing or repeated requested ID
# fails that article. An invalid envelope or unknown ID fails the whole request.
split_adjudication_batch <- function(value, expected_ids) {
  failure <- function(message) setNames(rep(list(simpleError(message)), length(expected_ids)), expected_ids)
  if (!is.list(value) || !identical(names(value), "adjudications") ||
      !is.list(value$adjudications) || !is.null(names(value$adjudications))) {
    return(failure("Invalid batch response envelope"))
  }
  rows <- value$adjudications
  ids <- vapply(rows, function(row) {
    if (is.list(row) && is.character(row$article_id) && length(row$article_id) == 1L &&
        !is.na(row$article_id)) row$article_id else NA_character_
  }, character(1))
  if (anyNA(ids) || any(!ids %in% expected_ids)) return(failure("Invalid or unexpected article ID in batch"))
  setNames(lapply(expected_ids, function(id) {
    positions <- which(ids == id)
    if (length(positions) != 1L) return(simpleError(paste("Missing or duplicate batch article", id)))
    rows[[positions]]
  }), expected_ids)
}

# Spawn one isolated Codex process for a packed adjudication batch.
start_adjudication_batch <- function(request, input_path, raw_path) {
  iso <- setup_codex_isolation()
  response <- paste0(raw_path, ".last_response")
  proc <- processx::process$new("codex", codex_args(request, iso$home, response),
    stdin = input_path, stdout = paste0(raw_path, ".stdout"), stderr = paste0(raw_path, ".stderr"),
    env = c("current", HOME = iso$home, CODEX_HOME = iso$codex_home), cleanup = TRUE)
  list(proc = proc, response = response)
}

stop_adjudication_process <- function(proc) {
  # Stop the child directly if the sandbox blocks process-tree enumeration.
  tryCatch(proc$kill_tree(), error = function(e) NULL)
  if (proc$is_alive()) proc$kill()
  proc$wait(1000)
}

# Each request keeps its input and logs under batches/. The parent process
# receives the outcomes and records decisions by article.
run_adjudication_batches <- function(batches, jobs, request, out_dir, workers, timeout_min,
                                     on_result, start_request = start_adjudication_batch) {
  active <- list()
  next_batch <- 1L
  on.exit({
    for (job in active) if (job$proc$is_alive()) stop_adjudication_process(job$proc)
  }, add = TRUE)
  while (next_batch <= length(batches) || length(active)) {
    while (next_batch <= length(batches) && length(active) < workers) {
      indexes <- batches[[next_batch]]
      next_batch <- next_batch + 1L
      prefix <- tempfile("request-", tmpdir = file.path(out_dir, "batches"))
      write_json_file(list(articles = unname(lapply(jobs[indexes], `[[`, "payload"))),
                      paste0(prefix, ".input.json"), pretty = FALSE)
      started <- tryCatch(
        start_request(request, paste0(prefix, ".input.json"), prefix),
        error = identity
      )
      if (inherits(started, "error")) {
        on_result(indexes, started)
      } else {
        started$indexes <- indexes
        started$started <- Sys.time()
        active[[length(active) + 1L]] <- started
      }
    }
    finished <- integer()
    for (i in seq_along(active)) {
      job <- active[[i]]
      alive <- job$proc$is_alive()
      timed_out <- alive && as.numeric(difftime(Sys.time(), job$started, units = "mins")) >= timeout_min
      if (alive && !timed_out) next
      value <- tryCatch({
        if (timed_out) {
          stop_adjudication_process(job$proc)
          stop("Adjudication request timed out")
        }
        if (!identical(job$proc$get_exit_status(), 0L)) stop("Adjudication process failed")
        if (!file.exists(job$response)) stop("Codex returned no final response")
        jsonlite::read_json(job$response)
      }, error = identity)
      on_result(job$indexes, value)
      finished <- c(finished, i)
    }
    if (length(finished)) active <- active[-finished]
    if (length(active)) Sys.sleep(0.05)
  }
  invisible(NULL)
}
