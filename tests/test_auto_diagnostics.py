import csv
import json
import tempfile
import unittest
from unittest import mock
from pathlib import Path

from auto_diagnostics import (
    allocate_run_directory,
    health_summary,
    safe_health_snapshot,
    sanitize_audit_summary,
    sanitize_csv,
    publish_bundle,
)


class AutomaticDiagnosticsPrivacyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def test_csv_export_removes_report_and_secret_columns(self):
        source = self.root / "input.csv"
        destination = self.root / "output.csv"
        source.write_text(
            "direction,score,report_text,chat_id,api_token\n"
            "UP,0.2,private text,123,secret-value\n",
            encoding="utf-8",
        )
        sanitize_csv(source, destination)
        with destination.open(newline="", encoding="utf-8-sig") as handle:
            rows = list(csv.DictReader(handle))
        self.assertEqual(rows, [{"direction": "UP", "score": "0.2"}])
        text = destination.read_text(encoding="utf-8-sig")
        self.assertNotIn("private text", text)
        self.assertNotIn("secret-value", text)

    def test_health_snapshot_uses_only_whitelisted_fields(self):
        source = self.root / "health.json"
        source.write_text(json.dumps({
            "symbol": "BTCUSDT", "book_synced": True,
            "telegram_token": "do-not-copy", "chat_id": 12345,
        }), encoding="utf-8")
        result = safe_health_snapshot(source)
        self.assertEqual(result["symbol"], "BTCUSDT")
        self.assertTrue(result["book_synced"])
        self.assertNotIn("telegram_token", result)
        self.assertNotIn("chat_id", result)

    def test_health_summary_flags_stale_market_and_unsynced_book(self):
        report = health_summary({
            "health_snapshot_available": True, "symbol": "BTCUSDT",
            "market_last_message_age_seconds": 90, "book_synced": False,
            "depth_last_message_age_seconds": 20, "prediction_success_count": 5,
        })
        self.assertIn("لم يسجل رسالة منذ 90 ثانية", report)
        self.assertIn("دفتر الأوامر غير متزامن", report)
        self.assertIn("آخر رسالة عمق أقدم", report)

    def test_run_directory_never_overwrites_existing_report(self):
        outbox = self.root / "outbox"
        first = allocate_run_directory(outbox, "20261224T210000Z")
        second = allocate_run_directory(outbox, "20261224T210000Z")
        self.assertNotEqual(first, second)
        self.assertTrue(first.is_dir())
        self.assertTrue(second.is_dir())


    def test_publish_existing_skips_already_published_and_retries_pending(self):
        import auto_diagnostics

        outbox = self.root / "outbox"
        date_dir = outbox / "20261224"
        published = date_dir / "run_old"
        pending = date_dir / "run_new"
        published.mkdir(parents=True)
        pending.mkdir(parents=True)
        (published / ".published").write_text("done", encoding="utf-8")

        with mock.patch.object(auto_diagnostics, "publish_bundle", return_value="published") as publish:
            results = auto_diagnostics.publish_existing(outbox, self.root, "bot-diagnostics-reports")

        self.assertEqual(results, [
            ("run_new", "published"),
            ("run_old", "already-published"),
        ])
        publish.assert_called_once_with(pending, self.root, "bot-diagnostics-reports")
        self.assertTrue((pending / ".published").is_file())

    def test_database_path_is_removed_from_audit_summary(self):
        source = self.root / "summary.txt"
        destination = self.root / "safe.txt"
        source.write_text(
            "BTC AUDIT\nDatabase: /storage/emulated/0/private.sqlite3\nCorrect: 5\n",
            encoding="utf-8",
        )
        sanitize_audit_summary(source, destination)
        content = destination.read_text(encoding="utf-8")
        self.assertNotIn("/storage/emulated/0", content)
        self.assertIn("Database: [local SQLite database; not uploaded]", content)


    def test_publish_bundle_force_adds_reports_despite_local_ignore_rules(self):
        import auto_diagnostics
        import subprocess

        bundle = self.root / "outbox" / "20261224" / "run_test"
        bundle.mkdir(parents=True)
        (bundle / "README.md").write_text("safe report", encoding="utf-8")

        calls = []

        def fake_run(args, cwd):
            calls.append((args, cwd))
            if args[:3] == ["git", "rev-parse", "--show-toplevel"]:
                return subprocess.CompletedProcess(args, 0, str(self.root), "")
            if "diff" in args and "--cached" in args and "--quiet" in args:
                return subprocess.CompletedProcess(args, 1, "", "")
            return subprocess.CompletedProcess(args, 0, "", "")

        with mock.patch.object(auto_diagnostics, "run_command", side_effect=fake_run):
            result = publish_bundle(bundle, self.root, "bot-diagnostics-reports")

        self.assertEqual(result, "published")
        add_calls = [args for args, _ in calls if "add" in args and "--force" in args]
        self.assertEqual(len(add_calls), 1)
        self.assertEqual(add_calls[0][1], "-c")
        self.assertTrue(add_calls[0][2].startswith("safe.directory="))
        self.assertEqual(add_calls[0][-1], "reports/diagnostics/20261224/run_test")
        worktree_parent = Path(add_calls[0][2].split("=", 1)[1]).parent
        self.assertEqual(worktree_parent.parent, self.root)


if __name__ == "__main__":
    unittest.main()
