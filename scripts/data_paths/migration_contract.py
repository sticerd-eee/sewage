"""Source-specific expansions for directory bindings and retired outputs."""

import re
from pathlib import PurePosixPath


def archived_output(file, line, role, path):
    if role != "output":
        return False
    if file == "scripts/R/testing/test_house_panel.Rmd":
        return line in {59, 257, 276} and path == "processed/panel_house_general"
    if file == "scripts/R/testing/test_site_panel.Rmd":
        return line in {53, 366, 371} and path == "processed/dat_panel_site/sales"
    if file == "scripts/R/testing/test_aggregate_spill_stats.Rmd":
        suffixes = {55: "", 293: "", 296: "/period_type=monthly", 303: "/period_type=monthly",
                    297: "/period_type=quarterly", 318: "/period_type=quarterly"}
        return line in suffixes and path == "processed/agg_spill_stats" + suffixes[line]
    if file == "scripts/python/_archive/Eng_RiverNetwork.py":
        return ((line == 169 and path == "processed/Rivers") or
                (line in {37, 170, 171} and path == "processed/Rivers/eng_river_flow_table.parquet"))
    if file == "scripts/python/_archive/RiverNetwork.py":
        return ((line in {123, 124} and path == "processed/Rivers") or
                (line in {128, 129} and path == "processed/Rivers/river_flow_table.parquet"))
    return False


def retired_export(file, role, path):
    if role != "output":
        return False
    if file == "scripts/R/02_data_cleaning/convert_individ_raw_data_to_rdata.R":
        return bool(re.fullmatch(r"processed/edm_spill_level/combined_edm_data_202[1-4]\.parquet", path))
    if file == "scripts/R/03_data_enrichment/aggregate_rainfall_stats.R":
        return path in {"processed/rainfall/spill_blocks_rainfall_mo.parquet",
                        "processed/rainfall/spill_blocks_rainfall_qt.parquet"}
    return False


def required_target(layout, path):
    target = layout.mapping.get(path)
    if not target:
        raise ValueError("Missing mapping for " + path)
    return target


def destinations(layout, row):
    file, role, path = row["file"], row["role"], row["path"]
    line = int(row.get("line", 0))
    if archived_output(file, line, role, path) or retired_export(file, role, path):
        return set()

    def parent(key):
        return str(PurePosixPath(required_target(layout, key)).parent)

    if path == "processed/edm_api_data":
        if file.endswith("/combine_api_edm_data_2024_onwards.R") and line in {399, 401}:
            return {parent(path + "/combined_api_data.parquet")}
        return {parent(path + "/anglian_water.parquet")}
    if path == "processed/zoopla" and file.endswith("/rental_panel_within_radius.R"):
        return {str(PurePosixPath(parent(path + "/zoopla_rentals.parquet")).parent)}
    if path in {"processed/cross_section/sales", "processed/cross_section/rentals"} and (
            file == "scripts/R/utils/prior_exposure_utils.R" and line == 1243):
        return {parent(old) for old in layout.mapping if old.startswith(path + "/")}
    if path == "processed":
        if file.endswith(("/create_annual_return_lookup.R", "/annual_return_lookup_audit_utils.R",
                          "/test_lookup_unique_id2.Rmd")) and role == "output":
            return {parent("processed/annual_return_lookup_edges.parquet")}
        if file.endswith("/clean_consented_discharges_database.R") and line == 98:
            return {parent("processed/consent_discharges_db.csv")}
    return {layout.translated(path)}
