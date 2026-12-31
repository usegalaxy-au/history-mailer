"""Run with python -m unittest test_history_mailer after installing requirements.txt."""
from contextlib import redirect_stdout
from io import StringIO
import runpy
import sys
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

# Use the checked-in defaults, even on a machine with a production config.py.
sample = Path(__file__).with_name("config.py.sample")
with patch.dict(sys.modules, config=SimpleNamespace(**runpy.run_path(str(sample)))):
    import history_mailer as mailer


class TestHistorySelection(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 1, 15, 12)
        clock = patch.object(mailer, "datetime")
        clock.start().now.return_value = self.now
        self.addCleanup(clock.stop)

    def test_cutoffs_are_exclusive(self):
        warn_at = self.now - timedelta(days=30)
        delete_at = self.now - timedelta(days=45)
        tick = timedelta(microseconds=1)
        histories = [
            {"update_time": t}
            for t in (self.now, warn_at, warn_at - tick, delete_at, delete_at - tick)
        ]

        warnings, deletions = mailer.filter_histories_update_time(histories, 30, 45)

        self.assertEqual(warnings, histories[2:4])
        self.assertEqual(deletions, histories[4:])

    @patch.object(mailer, "Session")
    def test_no_notification_uses_the_callers_default(self, session):
        db = session.return_value
        db.query.return_value.filter_by.return_value.all.return_value = []
        history = {"id": "example", "update_time": self.now}

        self.assertTrue(mailer.eligible_history(history))
        self.assertFalse(mailer.eligible_history(history, default_for_null=False))
        self.assertEqual(db.close.call_count, 2)

    @patch.object(mailer, "Session")
    def test_recent_warnings_and_prior_deletions_block_processing(self, session):
        db = session.return_value
        query = db.query.return_value.filter_by.return_value
        query.all.return_value = [SimpleNamespace(n_id=1)]
        history = {"id": "example", "update_time": self.now - timedelta(days=45)}
        old = self.now - timedelta(days=mailer.config.EMAIL_DAYS_THRESHOLD + 1)

        for kind, sent, expected in [
            ("Warning", self.now, False),
            ("Warning", old, True),
            ("Deletion", old, False),
        ]:
            with self.subTest(kind=kind, sent=sent), redirect_stdout(StringIO()):
                query.first.return_value = SimpleNamespace(type=kind, sent=sent)
                self.assertEqual(mailer.eligible_history(history), expected)


@patch.object(mailer, "GALAXY_BASEURL", "https://example.invalid/api/", create=True)
@patch.object(mailer, "GALAXY_API_KEY", "test", create=True)
class TestHistoryPages(unittest.TestCase):
    @patch.object(mailer, "session")
    def test_collects_all_pages_and_parses_timestamps(self, session):
        timestamp = "2026-01-02T03:04:05"
        session.get.side_effect = [
            Mock(status_code=200, json=Mock(return_value=records))
            for records in (
                [{"id": "a", "update_time": timestamp}],
                [{"id": "b", "update_time": timestamp}],
                [],
            )
        ]

        with redirect_stdout(StringIO()):
            histories = mailer.get_all_histories(30, limit=1)

        self.assertEqual([h["id"] for h in histories], ["a", "b"])
        for history in histories:
            self.assertEqual(history["update_time"], datetime.fromisoformat(timestamp))
        queries = [parse_qs(urlsplit(call.args[0]).query) for call in session.get.call_args_list]
        self.assertEqual([q["offset"] for q in queries], [["0"], ["1"], ["2"]])

    @patch.object(mailer, "session")
    def test_failed_page_does_not_return_partial_results(self, session):
        page = [{"id": "a", "update_time": "2026-01-02T03:04:05"}]
        session.get.side_effect = [
            Mock(status_code=200, json=Mock(return_value=page)),
            Mock(status_code=503, reason="Unavailable", text="Try later"),
        ]

        with redirect_stdout(StringIO()):
            self.assertIs(mailer.get_all_histories(30, limit=1), False)
