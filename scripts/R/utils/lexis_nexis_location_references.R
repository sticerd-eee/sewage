############################################################
# LexisNexis Geographic Reference Registry Utilities
# Project: Sewage
############################################################

# Geographic registers behind match_lexis_nexis_place_mentions.R and
# find_lexis_nexis_location_candidates.R: source catalogue, name normalisation,
# unified registry of reference identities with lookup keys, and on-demand geometry.

# Catalogue and names
############################################################

WATER_NAME_CLASSES <- c(
  "Inland Water", "Tidal Water", "Estuary", "Sea", "Bay", "Channel", "Waterfall", "Harbour"
)
ROAD_CLASSES <- c(
  "Named Road", "Numbered Road", "Section Of Named Road", "Section Of Numbered Road"
)

# One row per source file. `path` is relative to the project and `file` is its
# location under `root`.
reference_spec <- function(root = here::here()) {
  spec <- utils::read.csv(
    here::here("scripts", "config", "lexis_nexis_geographic_sources.csv"),
    colClasses = "character", check.names = FALSE
  )
  spec$file <- file.path(normalizePath(root, mustWork = TRUE), spec$path)
  missing <- spec$file[!file.exists(spec$file)]
  if (length(missing)) stop("Missing geographic source: ", toString(missing), call. = FALSE)
  spec
}

# Shared lookup-key canonicaliser: Unicode NFC, en_GB lowercase, punctuation/whitespace collapsed to single spaces.
normalize_location <- function(x) {
  x <- stringi::stri_trans_nfc(x)
  x <- stringi::stri_trans_tolower(x, locale = "en_GB")
  x <- stringi::stri_replace_all_regex(x, "[\\p{P}\\p{Z}\\s]+", " ")
  stringi::stri_trim_both(x)
}

# Every identity has the same fields, whichever register it comes from.
registry_rows <- function(entity_id, name, source, entity_class, country = "unknown",
                          qualifiers = "", vintage = "unknown", geometry_kind = "none",
                          geometry_meaning = "none", historical = FALSE, split = FALSE) {
  tibble::tibble(
    entity_id, name, source, entity_class, country, qualifiers,
    vintage = as.character(vintage), geometry_kind, geometry_meaning, historical, split
  )
}

# Registers read whole
############################################################

# The Index of Place Names is Latin-1 with a few names stored as UTF-8 bytes, which
# are repaired for lookup. A place code can cover several districts or grid points,
# so each combination is a separate identity.
read_ipn <- function(path) {
  ipn <- utils::read.csv(
    path, fileEncoding = "latin1", colClasses = "character", check.names = FALSE
  )
  # Repair UTF-8 byte sequences that were mis-stored in the Latin-1 CSV.
  mixed <- grepl("Ã[\u0080-¿]|Â[\u0080-¿]", ipn$place23nm)
  ipn$lookup_name <- ipn$place23nm
  ipn$lookup_name[mixed] <- iconv(
    iconv(ipn$place23nm[mixed], from = "UTF-8", to = "latin1"),
    from = "UTF-8", to = "UTF-8", sub = NA
  )

  variants <- paste(
    ipn$descnm, ipn$lad23cd, ipn$gridgb1e, ipn$gridgb1n, ipn$ctry23nm, sep = "|"
  )
  hashes <- vapply(
    unique(variants), digest::digest, character(1), algo = "sha256", serialize = FALSE
  )
  ipn$entity_id <- paste0(
    "ipn:", ipn$place23cd, ":", substr(hashes[match(variants, unique(variants))], 1, 12)
  )
  ipn
}

# The region field is left out of the qualifiers: the local file assigns some places
# to the wrong region. Few identities span several rows, and only those are merged.
ipn_registry <- function(ipn) {
  rows <- registry_rows(
    ipn$entity_id, ipn$lookup_name, "ipn", ipn$descnm, ipn$ctry23nm,
    paste(ipn$cty23nm, ipn$lad23nm, ipn$ctyhistnm, sep = "|"),
    vintage = "2023-12",
    geometry_kind = ifelse(nzchar(ipn$gridgb1e) & nzchar(ipn$gridgb1n), "point", "none"),
    geometry_meaning =
      "representative grid point where present; no place boundary or incident geometry",
    historical = ipn$descnm %in% c("CTYHIST", "CTYLT"),
    split = ipn$splitind == "1"
  )

  repeated <- rows$entity_id %in% rows$entity_id[duplicated(rows$entity_id)]
  rows[repeated, ] |>
    dplyr::group_by(entity_id) |>
    dplyr::summarise(
      dplyr::across(-c(name, qualifiers, split), dplyr::first),
      split = any(split),
      name = paste(sort(unique(name)), collapse = " / "),
      qualifiers = paste(sort(unique(qualifiers)), collapse = "|"),
      .groups = "drop"
    ) |>
    dplyr::bind_rows(rows[!repeated, ]) |>
    dplyr::arrange(entity_id)
}

# One identity per Annual-Return Site year: maps year-specific site IDs via
# annual_return_lookup to Canonical Spill Sites, joins Site Group membership,
# and attaches representative coordinates.
read_outlet_years <- function(annual_path, lookup_path, sites_path, groups_path) {
  annual <- arrow::read_parquet(annual_path)
  lookup <- arrow::read_parquet(lookup_path)
  sites <- arrow::read_parquet(sites_path)
  membership <- arrow::read_parquet(groups_path) |>
    dplyr::select(site_id, year, site_id_canonical_members, n_outlets) |>
    dplyr::mutate(site_id_canonical_members = as.character(site_id_canonical_members)) |>
    tidyr::separate_longer_delim(site_id_canonical_members, delim = ";") |>
    dplyr::mutate(site_id_canonical = as.integer(trimws(site_id_canonical_members))) |>
    dplyr::select(-site_id_canonical_members)

  lapply(sort(unique(annual$year)), \(return_year) {
    key <- paste0("site_id_", return_year)
    mapping <- lookup |>
      dplyr::filter(!is.na(.data[[key]])) |>
      dplyr::select(site_id, dplyr::all_of(key))
    annual |>
      dplyr::filter(year == return_year) |>
      dplyr::left_join(mapping, by = key, relationship = "one-to-one") |>
      dplyr::mutate(entity_id = paste0("outlet:", site_id, ":", return_year))
  }) |>
    dplyr::bind_rows() |>
    dplyr::rename(site_id_canonical = site_id) |>
    dplyr::left_join(
      membership, by = c("site_id_canonical", "year"), relationship = "one-to-one"
    ) |>
    dplyr::left_join(
      dplyr::select(sites, site_id_canonical, easting, northing),
      by = "site_id_canonical", relationship = "many-to-one"
    )
}

# Registers read through an index
############################################################

# OS Open Names, the Water Framework Directive water bodies and the designated
# bathing waters are large, so only their names and classes are indexed. Geometry
# is read later for the identities a run retrieves.

sql_identifier <- function(x) paste0('"', gsub('"', '""', x, fixed = TRUE), '"')

# Query selected attributes (and optionally geometry) from a vector layer via SQL.
read_layer_fields <- function(asset, fields, where = NULL, geometry = FALSE) {
  if (geometry) {
    # Probe LIMIT 0 to find the layer's geometry column name.
    probe <- sf::st_read(
      asset$file, query = paste("SELECT * FROM", sql_identifier(asset$layer), "LIMIT 0"),
      quiet = TRUE
    )
    fields <- c(fields, attr(probe, "sf_column"))
  }
  query <- paste(
    "SELECT", paste(sql_identifier(fields), collapse = ","),
    "FROM", sql_identifier(asset$layer)
  )
  if (!is.null(where)) query <- paste(query, "WHERE", where)
  x <- sf::st_read(asset$file, query = query, quiet = TRUE, stringsAsFactors = FALSE)
  if (geometry) x else sf::st_drop_geometry(x)
}

# Build standardised registry rows for indexed reference registers.
indexed_records <- function(asset, ids, names, classes, countries = "unknown",
                            qualifiers = "", kind = "point", native_field = asset$native_id) {
  ids <- as.character(ids)
  registry_rows(
    paste(asset$source_id, asset$version, asset$layer, ids, sep = ":"),
    as.character(names), asset$source_id, classes, countries, qualifiers,
    asset$version, kind, asset$geometry_meaning
  ) |>
    dplyr::mutate(
      source_record_id = entity_id, asset_path = asset$path, layer = asset$layer,
      native_id = ids, native_field = native_field, coverage = asset$coverage,
      source_crs = asset$crs
    )
}

# Build normalized lookup-alias rows linked back to indexed registry records.
indexed_aliases <- function(records, names = records$name, language = NA_character_,
                            kind = "official_name") {
  tibble::tibble(
    entity_id = records$entity_id, source_record_id = records$source_record_id,
    key = normalize_location(names), raw_alias = as.character(names), language = language,
    alias_kind = kind, retrieval_method = paste0("declared_", kind)
  ) |>
    dplyr::filter(!is.na(key), nzchar(key))
}

# Index OS Open Names features (excluding Postcodes) with official name1 and alternate name2 aliases.
index_open_names <- function(asset) {
  fields <- c(
    "id", "name1", "name2", "name1_lang", "name2_lang", "local_type",
    "populated_place", "district_borough", "county_unitary", "country"
  )
  x <- read_layer_fields(asset, fields, "\"local_type\" <> 'Postcode'")
  records <- indexed_records(
    asset, x$id, x$name1, x$local_type, x$country,
    paste(x$populated_place, x$district_borough, x$county_unitary, sep = "|")
  )
  aliases <- dplyr::bind_rows(
    indexed_aliases(records, x$name1, x$name1_lang),
    indexed_aliases(records, x$name2, x$name2_lang, "official_alternate_name")
  )
  list(records = records, aliases = aliases)
}

# A water body named after a reach ("Test Brook - upper reach") is also found by its
# base name. That alias retrieves candidates and never identifies the reach.
index_water_bodies <- function(asset) {
  x <- read_layer_fields(asset, c("WB_ID", "WB_NAME", "WB_CAT", "RBD_NAME", "OPCAT_NAME"))
  records <- indexed_records(
    asset, x$WB_ID, x$WB_NAME, paste0("wfd_", x$WB_CAT),
    qualifiers = paste(x$RBD_NAME, x$OPCAT_NAME, sep = "|"),
    kind = if (grepl("line", asset$geometry_meaning, fixed = TRUE)) "line" else "area"
  )
  base_name <- sub(" ([-(].*|from .*|From .*)$", "", x$WB_NAME)
  aliases <- dplyr::bind_rows(
    indexed_aliases(records),
    indexed_aliases(records, base_name, kind = "reach_base_retrieval_only")
  )
  list(records = records, aliases = aliases)
}

# EA Linked Data JSON-LD stores URIs under `_about` and labels under `_value`.
linked_uri <- function(x) if (is.list(x)) as.character(x[["_about"]]) else x

linked_label <- function(x) {
  if (is.null(x)) return("")
  if (is.character(x)) return(if (grepl("^https?://", x[1])) "" else x[1])
  if (!is.null(x[["_value"]])) return(as.character(x[["_value"]]))
  if (!is.null(x$name)) return(linked_label(x$name))
  if (!is.null(x$label)) return(paste(vapply(x$label, linked_label, character(1)), collapse = "|"))
  if (is.null(names(x))) return(paste(vapply(x, linked_label, character(1)), collapse = "|"))
  ""
}

# Each bathing water takes its county and local authority from its profile.
index_bathing_waters <- function(asset, profile_file) {
  sites <- jsonlite::read_json(asset$file)$result$items
  profiles <- jsonlite::read_json(profile_file)$result$items
  ids <- vapply(sites, linked_uri, character(1))
  profile_sites <- vapply(profiles, \(p) linked_uri(p$bathingWater), character(1))
  stopifnot(!anyDuplicated(profile_sites), setequal(ids, profile_sites))
  profiles <- profiles[match(ids, profile_sites)]

  qualifiers <- vapply(seq_along(sites), \(i) {
    paste(
      linked_label(sites[[i]]$district), linked_label(profiles[[i]]$countyName),
      linked_label(profiles[[i]]$localAuthority), sep = "|"
    )
  }, character(1))

  records <- indexed_records(
    asset, ids, vapply(sites, \(s) linked_label(s$name), character(1)),
    "designated_bathing_water", vapply(sites, \(s) linked_label(s$country), character(1)),
    qualifiers, native_field = "site_uri"
  )
  # Store sampling coordinates so geometry avoids re-reading JSON.
  records$profile_uri <- vapply(profiles, linked_uri, character(1))
  records$sampling_easting <- vapply(sites, \(s) as.numeric(s$samplingPoint$easting), numeric(1))
  records$sampling_northing <- vapply(sites, \(s) as.numeric(s$samplingPoint$northing), numeric(1))
  list(records = records, aliases = indexed_aliases(records))
}

# Combine Open Names, WFD water bodies, and bathing waters, adding "river "-stripped aliases for water bodies.
build_reference_index <- function(spec) {
  assets <- \(id) lapply(which(spec$source_id == id), \(i) spec[i, ])
  parts <- c(
    lapply(assets("open_names"), index_open_names),
    lapply(assets("wfd"), index_water_bodies),
    lapply(assets("bathing"), index_bathing_waters,
           profile_file = spec$file[spec$source_id == "bathing_profiles"])
  )
  records <- dplyr::bind_rows(lapply(parts, `[[`, "records"))
  aliases <- dplyr::bind_rows(lapply(parts, `[[`, "aliases"))

  # Water bodies are also found without a leading "River".
  water <- records$entity_id[
    records$source == "wfd" |
      (records$source == "open_names" & records$entity_class %in% WATER_NAME_CLASSES)
  ]
  unprefixed <- aliases |>
    dplyr::filter(entity_id %in% water, grepl("^(the )?river ", key)) |>
    dplyr::mutate(
      key = sub("^(the )?river ", "", key),
      retrieval_method = paste0(retrieval_method, "_river_prefix_lookup")
    )
  list(records = records, aliases = dplyr::distinct(dplyr::bind_rows(aliases, unprefixed)))
}

# Registry
############################################################

# Load five small registers eagerly and index three large ones (Open Names, WFD,
# bathing waters) by name/class only; geometry for indexed identities is fetched on demand.
load_location_references <- function(spec) {
  path <- \(id) spec$file[match(id, spec$source_id)]
  ipn <- read_ipn(path("ipn"))
  # Strip Z coordinates from OS river links for 2D spatial operations.
  rivers <- sf::st_zm(sf::st_read(path("rivers"), quiet = TRUE))
  rivers$entity_id <- paste0("os_link:", rivers$identifier)
  company <- sf::st_read(path("company"), quiet = TRUE)
  company$entity_id <- paste0("ofwat:", company$ID)
  countries <- sf::st_read(path("countries"), quiet = TRUE)
  countries$entity_id <- paste0("country:", countries$CTRY24CD)
  outlets <- read_outlet_years(
    path("annual"), path("annual_lookup"), path("sites"), path("groups")
  )
  index <- build_reference_index(spec)

  registry <- dplyr::bind_rows(
    ipn_registry(ipn),
    registry_rows(
      rivers$entity_id, dplyr::coalesce(rivers$name1, rivers$name2, "unnamed"),
      "rivers", "network_link", vintage = "release unverified", geometry_kind = "line",
      geometry_meaning = "full network link; not whole river or affected reach"
    ),
    registry_rows(
      company$entity_id, company$COMPANY, "company", company$AreaType, "England/Wales",
      company$AreaServed, company$LastUpdate, "area",
      "dated appointed service area; not pollution extent"
    ),
    registry_rows(
      countries$entity_id, countries$CTRY24NM, "countries", "country", countries$CTRY24NM,
      vintage = "2024-12", geometry_kind = "area",
      geometry_meaning = "generalised reference country; not pollution extent"
    ),
    registry_rows(
      outlets$entity_id, dplyr::coalesce(outlets$site_name_ea, outlets$site_name_wa_sc),
      "annual", "outlet_year",
      qualifiers = paste(
        outlets$water_company, outlets$permit_reference_ea,
        paste0("group=", outlets$site_id), paste0("outlets=", outlets$n_outlets), sep = "|"
      ),
      vintage = as.character(outlets$year),
      geometry_kind = ifelse(
        is.finite(outlets$easting) & is.finite(outlets$northing), "point", "none"
      ),
      geometry_meaning =
        "recorded outlet coordinate where present; not works or unnamed overflow identity"
    )
  )
  stopifnot(!anyNA(registry$entity_id), !anyDuplicated(registry$entity_id))

  outlet_fields <- c(
    "site_name_ea", "site_name_wa_sc", "permit_reference_ea", "permit_reference_wa_sc"
  )
  keys <- dplyr::bind_rows(
    tibble::tibble(
      entity_id = ipn$entity_id, key = normalize_location(ipn$lookup_name),
      retrieval_method = "exact_indexed_name"
    ),
    tibble::tibble(
      entity_id = rep(rivers$entity_id, 2),
      key = normalize_location(c(rivers$name1, rivers$name2)),
      retrieval_method = "exact_link_name"
    ),
    tibble::tibble(
      entity_id = company$entity_id, key = normalize_location(company$COMPANY),
      retrieval_method = "exact_company_name"
    ),
    tibble::tibble(
      entity_id = countries$entity_id, key = normalize_location(countries$CTRY24NM),
      retrieval_method = "exact_country_name"
    ),
    lapply(outlet_fields, \(field) {
      tibble::tibble(
        entity_id = outlets$entity_id, key = normalize_location(outlets[[field]]),
        retrieval_method = paste0("exact_annual_", field)
      )
    })
  ) |>
    dplyr::filter(!is.na(key), key != "") |>
    dplyr::distinct()
  # A river link is also found without a leading "River".
  unprefixed <- keys |>
    dplyr::filter(grepl("^os_link:", entity_id), grepl("^(the )?river ", key)) |>
    dplyr::mutate(
      key = sub("^(the )?river ", "", key), retrieval_method = "river_prefix_lookup"
    )

  list(
    registry = dplyr::bind_rows(
      registry, dplyr::select(index$records, dplyr::all_of(names(registry)))
    ),
    keys = dplyr::bind_rows(dplyr::distinct(dplyr::bind_rows(keys, unprefixed)), index$aliases),
    indexed_records = index$records,
    ipn = ipn, outlets = outlets, rivers = rivers, company = company, countries = countries,
    spec = spec
  )
}

# Geometry
############################################################

# Fetch geometries on demand for selected indexed entity_ids in chunks of 10,000.
read_indexed_geometry <- function(records, spec) {
  empty <- sf::st_sf(
    entity_id = character(), source_record_id = character(), geometry_id = character(),
    geometry_role = character(), source_crs = character(),
    geometry = sf::st_sfc(crs = 27700)
  )
  if (!nrow(records)) return(empty)

  layers <- lapply(split(records, paste(records$asset_path, records$layer, sep = "\n")), \(r) {
    if (r$source[1] == "bathing") {
      x <- sf::st_as_sf(r, coords = c("sampling_easting", "sampling_northing"), crs = 27700)
    } else {
      asset <- list(
        file = spec$file[match(r$asset_path[1], spec$path)], layer = r$layer[1]
      )
      field <- r$native_field[1]
      # Selected identities are requested in groups to bound the query length.
      groups <- split(seq_len(nrow(r)), ceiling(seq_len(nrow(r)) / 10000L))
      x <- dplyr::bind_rows(lapply(groups, \(rows) {
        ids <- paste0("'", gsub("'", "''", r$native_id[rows], fixed = TRUE), "'")
        where <- paste(sql_identifier(field), "IN (", paste(ids, collapse = ","), ")")
        g <- read_layer_fields(asset, field, where, geometry = TRUE)
        g$native_id <- as.character(g[[field]])
        dplyr::left_join(
          dplyr::select(g, native_id), r[rows, ], by = "native_id",
          relationship = "one-to-one"
        )
      }))
    }
    names(x)[names(x) == attr(x, "sf_column")] <- "geometry"
    sf::st_geometry(x) <- "geometry"
    x |>
      dplyr::mutate(
        geometry_id = paste0(entity_id, ":geometry"), geometry_role = geometry_meaning
      ) |>
      dplyr::select(entity_id, source_record_id, geometry_id, geometry_role, source_crs)
  })
  dplyr::bind_rows(c(list(empty), unname(layers)))
}

# Point, line and area layers for the given identities. The geometry describes the
# reference feature at its register vintage, not where an incident happened.
reference_geometry_layers <- function(refs, entity_ids) {
  finite_points <- \(x) {
    x |>
      dplyr::filter(is.finite(easting), is.finite(northing)) |>
      dplyr::distinct()
  }
  points <- dplyr::bind_rows(
    refs$ipn |>
      dplyr::filter(entity_id %in% entity_ids) |>
      dplyr::transmute(
        entity_id,
        easting = suppressWarnings(as.numeric(gridgb1e)),
        northing = suppressWarnings(as.numeric(gridgb1n))
      ) |>
      finite_points(),
    refs$outlets |>
      dplyr::filter(entity_id %in% entity_ids) |>
      dplyr::select(entity_id, easting, northing) |>
      finite_points()
  )
  points <- if (nrow(points)) {
    sf::st_as_sf(points, coords = c("easting", "northing"), crs = 27700)
  } else {
    sf::st_sf(entity_id = character(), geometry = sf::st_sfc(crs = 27700))
  }
  lines <- refs$rivers |>
    dplyr::filter(entity_id %in% entity_ids) |>
    dplyr::select(entity_id)
  areas <- dplyr::bind_rows(
    dplyr::select(refs$company, entity_id), dplyr::select(refs$countries, entity_id)
  ) |>
    dplyr::filter(entity_id %in% entity_ids)

  labels <- dplyr::select(refs$registry, entity_id, name, source, vintage, geometry_meaning)
  describe <- \(x, crs = "27700") {
    x |>
      dplyr::left_join(labels, by = "entity_id", relationship = "one-to-one") |>
      dplyr::mutate(
        source_record_id = entity_id, geometry_id = paste0(entity_id, ":geometry"),
        geometry_role = geometry_meaning, source_crs = crs
      )
  }
  layers <- list(
    reference_points = describe(points),
    reference_lines = describe(lines, "27700; source Z removed for 2D display"),
    reference_areas = describe(areas)
  )

  indexed <- refs$indexed_records |>
    dplyr::filter(entity_id %in% entity_ids) |>
    read_indexed_geometry(refs$spec)
  if (nrow(indexed)) {
    indexed <- dplyr::left_join(indexed, labels, by = "entity_id", relationship = "many-to-one")
    kind <- as.character(sf::st_geometry_type(indexed))
    members <- list(
      reference_points = c("POINT", "MULTIPOINT"),
      reference_lines = c("LINESTRING", "MULTILINESTRING"),
      reference_areas = c("POLYGON", "MULTIPOLYGON")
    )
    for (name in names(layers)) {
      layers[[name]] <- dplyr::bind_rows(layers[[name]], indexed[kind %in% members[[name]], ])
    }
  }
  layers
}
