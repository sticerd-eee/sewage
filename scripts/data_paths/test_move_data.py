"""Exercise the migration on a small synthetic tree with its own signed-off tables."""

import csv
import io
import json
import os
import stat
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import move_data as move


class Rehearsal(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        base = Path(temporary.name).resolve()
        self.parent = base / "sewage-rename-data-sandbox"
        self.root = self.parent / "data_new_layout"
        self.records = self.parent / move.RECORDS
        self.evidence = base / "evidence"
        self.moves = {
            "processed/a.csv": "processed/geography/a.csv",
            "processed/b.csv": "processed/geography/renamed.csv",
            "processed/cube/k=1/member.csv": "processed/series/cube/k=1/member.csv",
            "raw/old/Original Name.zip": "raw/group/Original Name.zip",
        }
        kept = move.KEPT | {"processed/geography/keep.csv"}
        caches = {"raw/example/cache.rds", "raw/rivers/clean_OS/cache.rds"}
        pending = caches | {"processed/obsolete.bin"}
        other = {"raw/.DS_Store", ".DS_Store", "processed/lexis_nexis/sample",
                 "raw/lexis_nexis/sample", "temp/model", "processed/upstream_downstream/sample"}
        for path in move.CONDITIONAL | {move.TEMP}:
            (self.root / path).mkdir(parents=True, exist_ok=True)
        for path in sorted(kept | pending | other | self.moves.keys()):
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(path.encode())
            stamp = 1_767_268_800_000_000_000
            os.utime(target, ns=(stamp, stamp))

        def metadata(path):
            info = (self.root / path).stat()
            return dict(bytes=str(info.st_size), inventory_date=move.datetime.fromtimestamp(
                info.st_mtime, move.ZoneInfo("Europe/Rome")).date().isoformat())

        def mapping(old, new, unit="file", count=1):
            return dict(old_path=old, new_path=new, unit=unit, sandbox_files=str(count),
                        action="unchanged" if old == new else "move")

        self.tables = {
            "mapping_table.tsv": [
                *(mapping(p, p) for p in kept),
                *(mapping(p, q) for p, q in self.moves.items() if p.endswith(("a.csv", "b.csv"))),
                mapping("processed/cube", "processed/series/cube", "folder"),
                mapping("raw/old", "raw/group", "folder"),
                mapping(move.TEMP, "scratch/" + move.TEMP, "folder", 0),
                mapping(move.DATABASE, "scratch/" + move.DATABASE, "file", 0),
            ],
            "special_paths.tsv": [
                dict(old_path=p, new_path=q, action=a) for p, (q, a) in move.SPECIAL.items()
            ],
            "move_manifest_files_preview.tsv": [
                dict(old_path=p, new_path=q, **metadata(p)) for p, q in self.moves.items()
            ],
            "deletion_list.tsv": [
                *(dict(path=p, unit="file", **metadata(p), owner_ruling="delete_at_approved_cutover"
                       + ("_raw_exception" if p in caches else "")) for p in pending),
                *(dict(path=p, unit="directory", bytes="0", inventory_date="",
                       owner_ruling="remove_only_if_empty_at_approved_cutover")
                  for p in move.CONDITIONAL),
            ],
            "p3_verified_input_metadata.tsv": [
                dict(sandbox_relative_path=str(p.relative_to(self.root)), size_bytes=str(p.stat().st_size),
                     mtime_ns=str(p.stat().st_mtime_ns)) for p in self.root.rglob("*") if p.is_file()
            ],
            "old_inventory_dirs.txt": [
                str(p.relative_to(self.root)) for p in self.root.rglob("*") if p.is_dir()
            ],
        }
        checksums = {}
        for name, entries in self.tables.items():
            parent = "phase3" if name.startswith(("p3_", "old_")) else "checkpoint2/consolidated"
            folder = self.evidence / parent
            folder.mkdir(parents=True, exist_ok=True)
            path = folder / name
            if name.endswith(".txt"):
                path.write_text("\n".join(entries) + "\n")
            else:
                with path.open("w", newline="") as handle:
                    writer = csv.DictWriter(handle, fieldnames=entries[0], delimiter="\t")
                    writer.writeheader()
                    writer.writerows(entries)
            checksums[name] = move.digest(path.read_bytes())
        for name, value in [("CACHE_DIGEST", move.digest(move.encode(sorted(caches)))),
                            ("EVIDENCE", self.evidence), ("TABLES", checksums), ("REHEARSAL_ROOT", self.root)]:
            mocked = patch.object(move, name, value)
            mocked.start()
            self.addCleanup(mocked.stop)
        self.initial = self.snapshot()

    def snapshot(self):
        return {str(p.relative_to(self.root)): (p.stat().st_ino, p.read_bytes() if p.is_file() else None)
                for p in self.root.rglob("*")}

    def command(self, *args, status=0, root=None):
        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            result = move.main(["--root", str(root or self.root), *args])
        self.assertEqual(result, status, output.getvalue())
        return output.getvalue()

    def test_default_is_metadata_only(self):
        with patch.object(move, "checksum", side_effect=AssertionError):
            self.assertIn("4 mapped", self.command())
        self.assertFalse(self.records.exists())
        self.assertEqual(self.initial, self.snapshot())

    def test_only_second_clone_is_accepted(self):
        for path in (self.parent / "data_old_layout", self.parent / "data",
                     Path("data_new_layout"), self.parent / ".." / self.parent.name / self.root.name,
                     self.parent / "other" / self.parent.name / self.root.name,
                     self.parent / "Dropbox" / self.parent.name / self.root.name,
                     self.parent / "cloudstorage" / self.parent.name / self.root.name):
            with patch.object(move, "absolute_directory", side_effect=AssertionError):
                self.command("prepare", root=path, status=2)
        alias = self.parent.parent / "alias"
        alias.symlink_to(self.parent.parent, target_is_directory=True)
        self.command("prepare", root=alias / self.parent.name / self.root.name, status=2)
        self.assertFalse(self.records.exists())

    def test_evidence_digest_is_required(self):
        with (self.evidence / "checkpoint2/consolidated/deletion_list.tsv").open("a") as handle:
            handle.write("\n")
        self.assertIn("Unreviewed", self.command("prepare", status=2))
        self.assertFalse(self.records.exists())

    def test_preview_or_approval_cannot_redirect_a_move(self):
        for filename, column, value in [
            ("move_manifest_files_preview.tsv", "new_path", "processed/other.csv"),
            ("mapping_table.tsv", "sandbox_files", "2"),
            ("special_paths.tsv", "new_path", "scratch/other"),
            ("deletion_list.tsv", "path", "raw/old/Original Name.zip"),
        ]:
            tables = deepcopy(self.tables)
            tables[filename][0][column] = value
            with self.assertRaises(ValueError):
                move.approved(tables)

    def test_protected_and_unsafe_paths(self):
        for path in [*move.KEPT, *(f + "/file.csv" for f in move.FROZEN)]:
            with self.assertRaises(ValueError):
                move.move_allowed(path, "processed/other" + Path(path).suffix)
        for source, target in [
            ("raw/b/file.csv", "raw/c/renamed.csv"),
            ("raw/b/file.csv", "processed/file.csv"),
            ("processed/old", "processed/lexis_nexis/private"),
            ("processed/old", "processed/OLD"),
            ("processed/k=1/a.csv", "processed/k=2/a.csv"),
            ("processed/old", "/outside"),
            ("processed/old", "processed/../outside"),
            ("processed/old", "processed/" + "a" * 190),
            ("processed/a.csv", "processed/a.rds"),
        ]:
            with self.assertRaises(ValueError):
                move.move_allowed(source, target)

    def test_unknown_files_links_and_unexpected_directory_contents_stop_before_hashing(self):
        with patch.object(move, "checksum", side_effect=AssertionError):
            for name in (move.DATABASE, "processed/new.csv", move.TEMP + "/child"):
                path = self.root / name
                path.touch()
                self.command("prepare", status=2)
                path.unlink()
            path = self.root / "processed/link"
            path.symlink_to(self.root / "raw", target_is_directory=True)
            self.command("prepare", status=2)
            path.unlink()
            os.link(self.root / "processed/a.csv", path)
            self.command("prepare", status=2)
        self.assertFalse(self.records.exists())

    def test_online_only_file_is_rejected(self):
        info = SimpleNamespace(st_mode=stat.S_IFREG, st_nlink=1, st_flags=0x40000000)
        with self.assertRaisesRegex(ValueError, "Online-only"):
            move.regular(info, "placeholder")

    def test_changed_retirement_candidate_blocks_even_on_same_day(self):
        path = self.root / "processed/obsolete.bin"
        stamp = path.stat().st_mtime_ns
        os.utime(path, ns=(stamp, stamp + 10**9))
        self.command("prepare", status=2)
        self.assertFalse(self.records.exists())

    def test_forward_reverse_and_resumption_preserve_the_entire_tree(self):
        self.command("prepare")
        self.command("prepare", status=2)
        self.command("verify", "--layout", "old")
        self.command("forward", "--stop-after", "2", status=3)
        self.assertEqual(sum((self.root / p).exists() for p in self.moves), 2)
        self.command("verify", status=2)
        self.command("forward")
        self.command("verify")
        self.command("forward")
        current = self.snapshot()
        for old, new in self.moves.items():
            self.assertNotIn(old, current)
            self.assertEqual(current[new], self.initial[old])
        self.assertEqual(current["scratch/duckdb_temp"], self.initial[move.TEMP])
        for path in self.initial.keys() - self.moves.keys() - {move.TEMP}:
            self.assertEqual(current[path], self.initial[path])
        self.command("reverse", "--stop-after", "1", status=3)
        self.command("reverse")
        self.command("verify", "--layout", "old")
        self.assertEqual(self.initial, self.snapshot())
        self.command("forward", "--stop-after", "2", status=3)
        self.command("reverse")
        self.assertEqual(self.initial, self.snapshot())

    def crash_during(self, direction, leaf, after):
        rename = move.exclusive

        def interrupted(source, old, destination, new):
            if old != leaf:
                return rename(source, old, destination, new)
            if after:
                rename(source, old, destination, new)
            raise KeyboardInterrupt

        with patch.object(move, "exclusive", interrupted):
            self.command(direction, status=130)
        self.command("verify", status=2)

    def test_dataset_dates_survive_the_round_trip(self):
        old = self.root / "raw/old"
        new = self.root / "raw/group"
        stamp = 1_767_268_800_000_000_000
        os.utime(old, ns=(stamp, stamp))
        self.command("prepare")
        self.command("forward")
        self.assertEqual(new.stat().st_mtime_ns, stamp)
        os.utime(new, ns=(stamp + 1000000000, stamp + 1000000000))
        self.command("verify", status=2)
        self.command("reverse")
        self.assertEqual(old.stat().st_mtime_ns, stamp)

    def test_partial_preparation_never_publishes_records(self):
        with patch.object(move, "create", side_effect=KeyboardInterrupt):
            self.command("prepare", status=130)
        self.assertFalse(self.records.exists())
        self.assertEqual(self.initial, self.snapshot())
        self.command("prepare")
        self.command("verify", "--layout", "old")

    def test_recovery_syncs_both_parents_before_journal(self):
        self.command("prepare")
        for direction, leaf in (("forward", "b.csv"), ("reverse", "renamed.csv")):
            self.crash_during(direction, leaf, True)
            sync = move.os.fsync
            order = []

            def record(fd):
                order.append(move.stat.S_ISDIR(move.os.fstat(fd).st_mode))
                sync(fd)

            with patch.object(move.os, "fsync", record):
                self.command(direction)
            self.assertEqual(order[:3], [True, True, False])
        self.assertEqual(self.initial, self.snapshot())

    def test_interruption_between_intent_and_rename(self):
        self.command("prepare")
        self.crash_during("forward", "a.csv", False)
        self.command("forward")
        self.crash_during("reverse", "renamed.csv", False)
        self.command("reverse")
        self.assertEqual(self.initial, self.snapshot())

    def test_interruption_between_rename_and_journal(self):
        self.command("prepare")
        self.crash_during("forward", "b.csv", True)
        self.command("reverse")
        self.assertEqual(self.initial, self.snapshot())
        self.command("forward")
        self.crash_during("reverse", "renamed.csv", True)
        self.command("forward")
        self.command("verify")
        self.command("reverse")
        self.assertEqual(self.initial, self.snapshot())

    def test_interrupted_directory_moves_are_recoverable(self):
        self.command("prepare")
        for name in ("0", move.TEMP):
            self.crash_during("forward", name, True)
            self.command("reverse")
            self.assertEqual(self.initial, self.snapshot())

    def test_late_collision_is_never_overwritten(self):
        self.command("prepare")
        rename = move.exclusive
        conflict = self.root / self.moves["processed/a.csv"]

        def race(source, old, destination, new):
            if old == "a.csv":
                conflict.write_bytes(b"other writer")
            rename(source, old, destination, new)

        with patch.object(move, "exclusive", race):
            self.command("forward", status=2)
        self.assertEqual(conflict.read_bytes(), b"other writer")
        self.assertTrue((self.root / "processed/a.csv").exists())
        self.command("reverse", status=2)
        self.assertEqual(conflict.read_bytes(), b"other writer")

    def test_rollback_cannot_overwrite_an_original_or_move_a_foreign_directory(self):
        self.command("prepare")
        self.command("forward")
        occupied = self.root / "processed/a.csv"
        occupied.write_bytes(b"conflict")
        self.command("reverse", status=2)
        self.assertEqual(occupied.read_bytes(), b"conflict")
        occupied.unlink()
        new = self.root / "raw/group"
        new.rename(self.parent / "other")
        new.mkdir()
        self.command("reverse", status=2)
        self.assertTrue(new.is_dir())

    def test_same_size_corruption_with_preserved_mtime_blocks_resume_and_reverse(self):
        self.command("prepare")
        self.command("forward", "--stop-after", "1", status=3)
        path = self.root / self.moves["processed/a.csv"]
        original = path.stat()
        path.write_bytes(b"x" * original.st_size)
        os.utime(path, ns=(original.st_atime_ns, original.st_mtime_ns))
        before = self.snapshot()
        for direction in ("forward", "reverse"):
            self.assertIn("Checksum", self.command(direction, status=2))
            self.assertEqual(before, self.snapshot())

    def test_incomplete_journal_and_modified_manifest_stop_recovery(self):
        self.command("prepare")
        self.command("forward", "--stop-after", "1", status=3)
        before = self.snapshot()
        journal = self.records / "journal"
        saved = journal.read_bytes()
        journal.write_bytes(saved + b"intent ")
        self.command("forward", status=2)
        journal.write_bytes(saved)
        manifest = self.records / "manifest.json"
        body = json.loads(manifest.read_bytes())
        body["operations"][-1]["new"] = "../outside"
        manifest.write_bytes(move.encode(body))
        self.command("reverse", status=2)
        self.assertEqual(before, self.snapshot())

    def test_journal_is_bound_to_clone_identity(self):
        self.command("prepare")
        self.root.rename(self.parent / "original")
        self.root.mkdir()
        self.assertIn("Wrong manifest", self.command("forward", status=2))
        self.assertEqual(self.snapshot(), {})


if __name__ == "__main__":
    unittest.main()
