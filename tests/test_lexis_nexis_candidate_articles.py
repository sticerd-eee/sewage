#!/usr/bin/env python3
"""Offline unit tests for LexisNexis candidate article download helpers.

Covers resume gaps, daily delivery quota, range fitting, recovery,
timeline chip parsing, and ZIP article counting (use --dry-run for live UI).
Run with: uv run python tests/test_lexis_nexis_candidate_articles.py
"""

import importlib.util
import io
import random
import tempfile
import unittest
import zipfile
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

# Module loading and fixtures
############################################################

# Load script directly by path since scripts/python is not an installed package.
PROJECT = Path(__file__).resolve().parents[1]
SCRIPT = PROJECT / "scripts/python/01_data_ingestion/download_lexis_nexis_candidate_articles.py"
spec = importlib.util.spec_from_file_location("downloader", SCRIPT)
downloader = importlib.util.module_from_spec(spec)
spec.loader.exec_module(downloader)

BLOCK = {"name": "jacopo", "source": "newspapers", "start": "2026-01-01", "end": "2026-12-10"}


def row(start, end, hits, files, source="newspapers", when="2026-12-11T10:00:00"):
    """Build a synthetic delivery log CSV row dict."""
    return {
        "source": source,
        "start": start,
        "end": end,
        "hits": str(hits),
        "files": str(files),
        "zip": f"{source}/{start}_{end}.zip" if hits else "",
        "downloaded_at": when,
    }


# Resume and daily quota tests
############################################################


class Resume(unittest.TestCase):
    """Tests for remaining gaps and daily quota counting."""

    def test_gaps_skip_adjacent_complete_ranges(self):
        rows = [row("2026-10-01", "2026-12-10", 480, 480), row("2026-08-15", "2026-09-30", 0, 0)]
        self.assertEqual(downloader.gaps(BLOCK, []), [("2026-01-01", "2026-12-10")])
        self.assertEqual(downloader.gaps(BLOCK, rows), [("2026-01-01", "2026-08-14")])

    def test_gaps_skip_a_mismatch_and_ignore_the_other_source(self):
        rows = [
            row("2026-10-01", "2026-12-10", 480, 480),
            row("2026-08-15", "2026-09-30", 300, 299),
            row("2026-07-01", "2026-08-14", 40, 40, source="web"),
        ]
        self.assertEqual(downloader.gaps(BLOCK, rows), [("2026-01-01", "2026-08-14")])
        self.assertEqual(downloader.review([BLOCK], rows),
                         ["newspapers 2026-08-15 to 2026-09-30 (299 of 300)"])

    def test_reassigned_dates_skip_what_others_already_saved(self):
        rows = [
            row("2026-10-01", "2026-12-10", 480, 480),
            row("2026-03-01", "2026-05-31", 450, 450),
        ]
        block = dict(BLOCK, end="2026-11-15")
        self.assertEqual(
            downloader.gaps(block, rows),
            [("2026-06-01", "2026-09-30"), ("2026-01-01", "2026-02-28")],
        )
        self.assertEqual(downloader.gaps(BLOCK, [row("2026-01-01", "2026-12-10", 9, 9)]), [])

    def test_only_saved_zips_count_towards_today(self):
        # Excludes zero-hit rows (empty zip) and other days.
        now = datetime.fromisoformat(downloader.today())
        tomorrow = (now + timedelta(days=1)).isoformat()
        yesterday = (now - timedelta(days=1)).isoformat()
        rows = [
            row("2026-10-01", "2026-12-10", 480, 480, when=now.isoformat()),
            row("2026-09-01", "2026-09-30", 0, 0, when=now.isoformat()),
            row("2026-08-01", "2026-08-31", 300, 300, when=yesterday),
            row("2026-07-01", "2026-07-31", 200, 200, when=tomorrow),
        ]
        self.assertEqual(downloader.delivered_today(rows), [rows[0]])


# Range sizing, timeline, and archive tests
############################################################


class Ranges(unittest.TestCase):
    """Tests for adaptive span sizing, timeline chip parsing, and ZIP counting."""

    def test_next_span_aims_at_the_target(self):
        self.assertEqual(downloader.next_span(60, 990), 30)
        self.assertEqual(downloader.next_span(60, 247), 120)
        # Count=0 is floored at 30 inside next_span -> 10 * 495 // 30 = 165.
        self.assertEqual(downloader.next_span(10, 0), 165)
        self.assertEqual(downloader.next_span(1, 5000), 1)

    def test_timeline_label_round_trip(self):
        dates = [date(2026, 9, 1), date(2026, 12, 10)]
        label = downloader.timeline_label(*dates)
        self.assertEqual(label, "Timeline: 01 Sep, 2026 to 10 Dec, 2026")
        self.assertEqual(downloader.timeline_dates(label), dates)
        with self.assertRaises(ValueError):
            downloader.timeline_dates("Timeline: Previous 2 years")
        with self.assertRaises(ValueError):
            downloader.timeline_dates("Timeline: 01 Sep, 2026")

    def test_fit_shrinks_an_oversized_range_and_stops_at_one_day(self):
        end = date(2026, 12, 10)
        with patch.object(downloader, "set_dates", side_effect=[501, 500, 501]):
            self.assertEqual(downloader.fit(None, end, end - timedelta(days=1), 2), (end, 500))
            with self.assertRaisesRegex(SystemExit, "alone has 501"):
                downloader.fit(None, end, end, 1)

    def test_fit_fills_each_delivery_and_ends_on_the_range_it_returns(self):
        end = date(2026, 12, 10)
        for seed in range(300):
            rng = random.Random(seed)
            rate = rng.choice([0.5, 3, 12, 40])
            daily = [rng.randint(0, int(2 * rate)) for _ in range(400)]
            floor = end - timedelta(days=rng.randint(0, 399))
            calls = []

            def count(page, start, last):
                calls.append(start)
                return sum(daily[: (last - start).days + 1])

            with patch.object(downloader, "set_dates", side_effect=count):
                start, found = downloader.fit(None, end, floor, rng.randint(1, 200))
            span = (end - start).days + 1
            self.assertEqual(calls[-1], start)
            self.assertEqual(found, sum(daily[:span]))
            self.assertLessEqual(found, downloader.DELIVERY_SIZE)
            self.assertGreaterEqual(start, floor)
            self.assertTrue(
                found >= downloader.ENOUGH
                or start == floor
                or sum(daily[: span + 1]) > downloader.DELIVERY_SIZE
                or len(set(calls)) >= downloader.FIT_TRIES
            )

    def test_article_files_skips_the_document_list(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "range.zip"
            with zipfile.ZipFile(path, "w") as archive:
                for name in ("Files (2)_doclist.DOCX", "Sewage spill.DOCX", "Storm overflow.docx"):
                    archive.writestr(name, "x")
            self.assertEqual(downloader.article_files(path), 2)


class Search(unittest.TestCase):
    def test_confirm_reloads_and_checks_every_setting(self):
        page = Mock()
        day = date(2026, 9, 1)
        chips = ["Source Type: Newspapers", "Source Language: English", "Source Location: Europe",
                 f"Source Location: {downloader.UK}", downloader.timeline_label(day, day)]
        for shown, off, count, error in [
            (chips[:-1], 1, 10, "filters"),
            (chips[1:], 1, 10, "filters"),
            (chips, 0, 10, "duplicate"),
            (chips, 1, 11, "articles"),
        ]:
            page.evaluate.return_value = shown
            page.locator.return_value.first.locator.return_value.count.return_value = off
            page.wait_for_function.return_value.json_value.return_value = {"count": count}
            with self.assertRaisesRegex(ValueError, error):
                downloader.confirm(page, "newspapers", day, day, 10)
        self.assertEqual(page.reload.call_count, 4)
        page.evaluate.assert_any_call(downloader.MARK)

    def test_settle_does_not_proceed_with_requests_in_flight(self):
        with patch.object(downloader, "PENDING", {object()}):
            with self.assertRaises(downloader.PlaywrightTimeout):
                downloader.settle(Mock())


class ExportFailures(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(downloader, "ROOT", self.root))
        self.row = row(BLOCK["start"], BLOCK["end"], 3, 1)
        self.path = self.root / self.row["zip"]
        self.path.parent.mkdir()

    def export(self, lines):
        index = io.BytesIO()
        with zipfile.ZipFile(index, "w") as doc:
            body = "".join(f"<p><t>{line}</t></p>" for line in lines)
            doc.writestr("word/document.xml", f"<document>{body}</document>")
        with zipfile.ZipFile(self.path, "w") as archive:
            archive.writestr("article.docx", "article")
            archive.writestr(f"Files ({self.row['hits']})_doclist.DOCX", index.getvalue())

    def test_multiple_failures_and_retries(self):
        self.export(["Documents (1)", "1. Saved", "Failed Documents (2)", "1. A", "2. B"])
        log = self.root / "deliveries_jacopo.csv"
        line = ",".join(self.row.values()) + "\n"
        log.write_text(",".join(downloader.FIELDS) + "\n" + line * 2)
        with patch.object(downloader, "today", return_value="2026-12-11"):
            self.assertEqual(len(downloader.delivered_today(downloader.read_rows(log))), 2)
        self.assertEqual(len(downloader.all_rows()), 1)
        self.assertEqual(downloader.gaps(BLOCK, downloader.all_rows()), [])
        for _ in range(2):
            downloader.record_failures(log, self.row, downloader.documented_failures(self.row))
        failures = downloader.read_rows(self.root / "failed_articles_jacopo.csv")
        self.assertEqual([r["title"] for r in failures], ["A", "B"])

    def test_untitled_failure_is_logged_once_without_another_download(self):
        self.row["hits"] = "2"
        self.export(["Documents (1)", "1. Saved", "Failed Documents (1)", "1."])
        log = self.root / "deliveries_jacopo.csv"
        line = ",".join(self.row.values()) + "\n"
        history = ",".join(downloader.FIELDS) + "\n" + line * 4
        log.write_text(history)
        (self.root / "blocks.csv").write_text(",".join(BLOCK) + "\n" + ",".join(BLOCK.values()) + "\n")

        with (
            patch("sys.argv", [str(SCRIPT)]),
            patch.object(downloader, "runner_name", return_value="jacopo"),
            patch.object(downloader, "sync_playwright", side_effect=AssertionError("Unexpected browser")),
            patch("builtins.print"),
        ):
            downloader.main()
            downloader.main()

        self.assertEqual(log.read_text(), history)
        rows = downloader.all_rows()
        self.assertEqual(rows, [self.row])
        self.assertEqual(downloader.review([BLOCK], rows), [])
        failures = downloader.read_rows(self.root / "failed_articles_jacopo.csv")
        self.assertEqual([r["title"] for r in failures], [downloader.UNTITLED])

    def test_finished_operator_is_told_what_needs_review(self):
        self.export(["Documents (1)", "1. Saved"])
        log = self.root / "deliveries_jacopo.csv"
        log.write_text(",".join(downloader.FIELDS) + "\n" + ",".join(self.row.values()) + "\n")
        (self.root / "blocks.csv").write_text(",".join(BLOCK) + "\n" + ",".join(BLOCK.values()) + "\n")
        with (
            patch("sys.argv", [str(SCRIPT)]),
            patch.object(downloader, "runner_name", return_value="jacopo"),
            patch("builtins.print") as output,
        ):
            downloader.main()
        output.assert_any_call("All dates assigned to jacopo are downloaded.")
        self.assertEqual(output.call_args.args[1], downloader.review([BLOCK], [self.row])[0])

    def test_blank_title_does_not_hide_other_failed_titles(self):
        self.export(["Documents (1)", "1. Saved", "Failed Documents (2)", "1.", "2. B"])
        self.assertEqual(downloader.documented_failures(self.row), [downloader.UNTITLED, "B"])

    def test_counts_that_add_up_are_trusted_whatever_the_failed_list_looks_like(self):
        for failed in (["1. A"], ["A", "B"], ["1.", "3. B"], ["1. A", "2. B", "Footer"]):
            self.export(["Documents (1)", "1. Saved", "Failed Documents (2)", *failed])
            self.assertEqual(downloader.documented_failures(self.row), [downloader.UNKNOWN] * 2)

    def test_a_list_cut_short_still_counts_its_failures(self):
        note = "This document was truncated here because it was created in the Evaluation Mode."
        self.export(["Documents (1)", "1. Saved", note])
        self.assertEqual(downloader.documented_failures(self.row),
                         ["Unknown title (Nexis cut its document list short)"] * 2)
        self.export(["Documents (2)", "1. Saved", note])
        self.assertFalse(downloader.complete(self.row))

    def test_reject_inconsistent_or_unreadable_exports(self):
        for lines in [
            ["Documents (1)", "1. Saved"],
            ["Documents (1)", "1. Saved", "Failed Documents (1)", "1. A"],
            ["Documents (2)", "1. Saved", "2. Other", "Failed Documents (1)", "1. A"],
            ["<broken"],
        ]:
            self.export(lines)
            self.assertFalse(downloader.complete(self.row))
        with patch.object(zipfile.ZipFile, "testzip", side_effect=LookupError):
            self.assertFalse(downloader.complete(self.row))
        self.path.write_bytes(b"bad zip")
        self.assertFalse(downloader.complete(self.row))


class Saving(unittest.TestCase):
    def test_canceled_download_is_reported_as_cut_off(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        stamp = root / "last_delivery"
        download = Mock()
        download.save_as.side_effect = downloader.PlaywrightError("Download.save_as: canceled")
        downloads = []
        page = Mock()
        page.locator.return_value.click.side_effect = lambda: downloads.append(download)
        with patch.object(downloader, "STAMP", stamp):
            with self.assertRaisesRegex(ConnectionError, "cut off .*canceled"):
                downloader.deliver(page, downloads, root / "newspapers" / "range.zip")
        self.assertFalse(stamp.exists())


class Deliveries(unittest.TestCase):
    """Run the delivery loop with temporary logs, a simulated clock and no browser."""

    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.log = root / "deliveries_jacopo.csv"
        self.stamp = root / "last_delivery"
        self.enterContext(patch.multiple(downloader, ROOT=root, BROWSER=root, STAMP=self.stamp))
        self.output = self.enterContext(patch("builtins.print"))
        self.search = self.enterContext(patch.object(downloader, "search"))
        self.confirm = self.enterContext(patch.object(downloader, "confirm"))
        self.count = self.enterContext(patch.object(downloader, "set_dates", return_value=500))
        self.files = self.enterContext(patch.object(downloader, "article_files", return_value=500))
        self.prepare = self.enterContext(patch.object(downloader, "prepare_delivery"))
        self.prepare.return_value = True
        self.send = self.enterContext(patch.object(downloader, "deliver", return_value=True))
        self.page = Mock(url=downloader.HOME)
        # The simulated clock must not move the calendar day.
        self.enterContext(patch.object(downloader, "today", return_value=downloader.today()))
        self.clock = self.enterContext(patch.object(downloader.time, "time", return_value=0))
        self.page.wait_for_timeout.side_effect = self.end_wait

    def end_wait(self, milliseconds):
        self.assertEqual(downloader.GAP, 1800)
        self.clock.return_value = self.stamp.stat().st_mtime + downloader.GAP

    def zip_counts(self, *results):
        counts = iter(results)
        held = {}

        def count(path):
            if path not in held:
                held[path] = next(counts)
            if isinstance(held[path], Exception):
                raise held[path]
            return held[path]

        self.files.side_effect = count

    def run_block(self, limit=5, dry_run=False):
        downloader.run(self.page, [], [BLOCK], self.log, limit, dry_run)

    def test_restart_counts_earlier_deliveries_and_confirms_each_range(self):
        self.run_block(limit=1)
        self.run_block()
        self.run_block()
        self.assertEqual(self.send.call_count, 5)
        self.assertEqual(self.confirm.call_count, 5)
        self.assertEqual(len(downloader.read_rows(self.log)), 5)
        self.output.assert_any_call(downloader.DONE, flush=True)

    def test_status_omits_totals_when_a_zip_crosses_a_block_boundary(self):
        self.run_block(limit=1)
        downloader.status([BLOCK, dict(BLOCK, start="2026-12-01")])
        first, second = self.output.call_args_list[-2:]
        self.assertIn("500 articles saved", first.args[0])
        self.assertNotIn("articles saved", second.args[0])
        self.assertIn("complete", second.args[0])

    def test_rereads_team_logs_after_waiting(self):
        self.stamp.touch()

        def sync_log(milliseconds):
            self.end_wait(milliseconds)
            (self.log.parent / "deliveries_other.csv").write_text(
                "source,start,end,hits,files,zip,downloaded_at\n"
                "newspapers,2026-01-01,2026-12-10,0,0,,2026-12-10T10:00:00\n"
            )

        self.page.wait_for_timeout.side_effect = sync_log
        self.run_block()
        self.send.assert_not_called()

    def test_limit_holds_across_blocks_even_if_synced_logs_fall_behind(self):
        blocks = [dict(BLOCK, start=f"2026-01-0{i}", end=f"2026-01-0{i}") for i in range(1, 7)]
        with patch.object(downloader, "delivered_today", return_value=[]):
            downloader.run(self.page, [], blocks, self.log, 5, False)
        self.assertEqual(self.send.call_count, 5)

    def test_interrupted_submission_does_not_complete_the_range(self):
        self.send.side_effect = downloader.PlaywrightError("save failed")
        with self.assertRaises(downloader.PlaywrightError):
            self.run_block()
        self.assertFalse(self.log.exists())
        self.send.side_effect = None
        self.run_block()
        self.assertEqual(self.send.call_count, 6)
        self.assertEqual(len(downloader.read_rows(self.log)), 5)

    def test_without_a_limit_the_run_continues_until_nexis_refuses(self):
        self.send.side_effect = [True] * 6 + [False]
        downloader.run(self.page, [], [dict(BLOCK, start="2025-01-01")], self.log, None, False)
        self.assertEqual(self.send.call_count, 7)
        self.assertEqual(len(downloader.read_rows(self.log)), 6)
        self.assertIn(downloader.DONE, self.output.call_args.args[0])

    def test_first_refusal_stops_the_run(self):
        self.send.return_value = False
        self.run_block()
        self.send.assert_called_once()
        self.page.wait_for_timeout.assert_not_called()
        self.assertFalse(self.log.exists())

    def test_stalled_delivery_uses_no_slot_and_the_run_continues(self):
        stall = TimeoutError("Nexis did not send it.")
        self.send.side_effect = [stall, True, stall, True, True, True, True]
        self.run_block()
        self.assertEqual(self.send.call_count, 7)
        self.assertEqual(len(downloader.read_rows(self.log)), 5)

    def test_two_stalls_in_a_row_stop_the_run(self):
        self.send.side_effect = [TimeoutError("Nexis did not send it.")] * 2
        self.run_block(limit=None)
        self.assertEqual(self.send.call_count, 2)
        self.assertFalse(self.log.exists())

    def test_cut_off_download_uses_no_slot_and_the_run_continues(self):
        self.send.side_effect = [ConnectionError("The download was cut off.")] + [True] * 5
        self.run_block()
        self.assertEqual(self.send.call_count, 6)
        self.assertEqual(len(downloader.read_rows(self.log)), 5)

    def test_a_stall_then_a_cut_off_download_stop_the_run(self):
        self.send.side_effect = [TimeoutError("Nexis did not send it."), ConnectionError("Cut off.")]
        self.run_block(limit=None)
        self.assertEqual(self.send.call_count, 2)
        self.assertFalse(self.log.exists())

    def test_a_new_day_brings_new_slots(self):
        day = ["2026-12-11"]

        def deliver(*args):
            day[0] = "2026-12-12"
            return True

        self.send.side_effect = deliver
        with patch.object(downloader, "today", side_effect=lambda: day[0]):
            self.run_block(limit=1)
        self.assertEqual(self.send.call_count, 2)

    def test_midnight_before_the_click_moves_the_request_to_the_new_day(self):
        day = ["2026-12-11"]

        def confirm(*args):
            day[0] = "2026-12-12"

        self.confirm.side_effect = confirm
        self.send.side_effect = [TimeoutError("Nexis did not send it."), True, True, True, True, True]
        with patch.object(downloader, "today", side_effect=lambda: day[0]):
            self.run_block()
        self.assertEqual(self.send.call_count, 6)

    def test_search_failures_back_off_then_give_up(self):
        self.search.side_effect = downloader.PlaywrightError("net::ERR_INTERNET_DISCONNECTED")
        self.page.wait_for_timeout.side_effect = None
        with self.assertRaises(downloader.PlaywrightError):
            self.run_block()
        waits = [c.args[0] // 60_000 for c in self.page.wait_for_timeout.call_args_list]
        self.assertEqual(waits, downloader.RETRY_WAITS)
        self.send.assert_not_called()

    def test_search_recovers_after_a_failure(self):
        self.search.side_effect = [downloader.PlaywrightError("offline"), None]
        self.page.wait_for_timeout.side_effect = None
        self.run_block(limit=1)
        self.assertEqual(self.send.call_count, 1)

    def test_throttle_page_stops_the_run(self):
        self.search.side_effect = downloader.PlaywrightError("Timeout")
        self.page.url = "https://advance.lexis.com/error/searchthrottled"
        self.run_block()
        self.page.wait_for_timeout.assert_not_called()
        self.send.assert_not_called()

    def test_dry_run_never_submits_or_writes(self):
        self.run_block(dry_run=True)
        self.prepare.assert_called_once()
        self.send.assert_not_called()
        self.assertFalse(self.stamp.exists())
        self.assertFalse(self.log.exists())

    def test_zero_hits_use_no_slot(self):
        self.count.return_value = 0
        self.run_block()
        self.assertFalse(self.stamp.exists())
        self.assertEqual(downloader.delivered_today(downloader.read_rows(self.log)), [])
        self.assertFalse(downloader.gaps(BLOCK, downloader.read_rows(self.log)))

    def test_mismatch_is_kept_and_never_requested_again(self):
        self.zip_counts(499, 500)
        self.run_block(limit=2)
        first, second = downloader.read_rows(self.log)
        self.assertFalse(downloader.complete(first))
        self.assertLess(second["end"], first["start"])
        downloader.status([BLOCK])
        self.assertIn(f"needs review newspapers {first['start']} to {first['end']} (499 of 500)",
                      self.output.call_args.args[0])

    def test_two_mismatches_in_a_row_stop_this_run_and_the_next(self):
        self.files.return_value = 499
        self.run_block()
        self.assertEqual(self.send.call_count, 2)
        self.run_block()
        rows = downloader.read_rows(self.log)
        self.assertEqual(self.send.call_count, 2)
        self.assertLess(rows[1]["end"], rows[0]["start"])

    def test_two_mismatches_do_not_stop_a_finished_block(self):
        rows = [row("2026-06-01", "2026-12-10", 500, 499), row("2026-01-01", "2026-05-31", 500, 499)]
        self.log.write_text(",".join(downloader.FIELDS) + "\n"
                            + "".join(",".join(r.values()) + "\n" for r in rows))
        self.run_block()
        self.output.assert_not_called()

    def test_separated_mismatches_do_not_stop_the_run(self):
        self.zip_counts(499, 500, 499, 500)
        self.run_block(limit=4)
        self.assertEqual([r["files"] for r in downloader.read_rows(self.log)],
                         ["499", "500", "499", "500"])

    def test_unreadable_zip_is_logged_and_kept(self):
        self.zip_counts(UnicodeDecodeError("utf-8", b"", 0, 1, "bad name"), 500)
        self.run_block(limit=2)
        self.assertEqual([r["files"] for r in downloader.read_rows(self.log)], ["0", "500"])

    def test_single_documented_failure_continues(self):
        self.files.return_value = 499
        with patch.object(downloader, "documented_failures", return_value=["Missing"]):
            self.run_block(limit=2)
        rows = downloader.read_rows(self.log)
        self.assertEqual(len(rows), 2)
        self.assertLess(rows[1]["end"], rows[0]["start"])
        self.assertEqual(len(downloader.read_rows(self.log.parent / "failed_articles_jacopo.csv")), 2)


if __name__ == "__main__":
    unittest.main()
