import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from audit_history import (INTERVAL_MS, format_signal_diagnostics, load_predictions,
                           paper_entry_available, prediction_timing)
from backtest_scalping import simulate_trade


def prediction(direction, score, outcome, features, timestamp):
    return {
        "direction": direction,
        "score": score,
        "audit_outcome": outcome,
        "features_json": json.dumps(features),
        "target_open_utc": timestamp,
    }


class AuditTimingAndPaperEntryTests(unittest.TestCase):
    def test_prediction_must_be_saved_before_target_open(self):
        timely, lead = prediction_timing(995_000, 1_000_000)
        self.assertTrue(timely)
        self.assertEqual(lead, 5.0)

    def test_prediction_at_or_after_target_open_is_not_timely(self):
        self.assertEqual(prediction_timing(1_000_000, 1_000_000), (False, 0.0))
        self.assertEqual(prediction_timing(1_001_000, 1_000_000), (False, -1.0))

    def test_paper_entry_waits_until_previous_position_exits(self):
        self.assertFalse(paper_entry_available(1_299_999, 1_300_000))
        self.assertTrue(paper_entry_available(1_300_000, 1_300_000))
        self.assertTrue(paper_entry_available(1_400_000, 1_300_000))

    def test_trade_hold_duration_sets_next_entry_boundary(self):
        entry = {"open": 100}
        future = [
            {"open": 100, "high": 100.5, "low": 99.5, "close": 100},
            {"open": 100, "high": 102, "low": 100, "close": 101.5},
            {"open": 101.5, "high": 102, "low": 101, "close": 101.5},
        ]
        trade = simulate_trade(1, entry, future, 1, fee_bps=0, slippage_bps=0)
        self.assertEqual(trade["exit_reason"], "target")
        self.assertEqual(trade["hold_bars"], 2)

        target_open_ms = 1_000_000
        busy_until_ms = target_open_ms + trade["hold_bars"] * INTERVAL_MS
        self.assertFalse(paper_entry_available(busy_until_ms - 1, busy_until_ms))
        self.assertTrue(paper_entry_available(busy_until_ms, busy_until_ms))

    def test_overlapping_entry_is_rejected_until_position_unlocks(self):
        busy_until_ms = 2_000_000
        candidate_targets = [1_700_000, 1_999_999, 2_000_000, 2_300_000]
        accepted = [t for t in candidate_targets if paper_entry_available(t, busy_until_ms)]
        self.assertEqual(accepted, [2_000_000, 2_300_000])


class SignalDiagnosticsTests(unittest.TestCase):
    def test_late_predictions_are_excluded_from_directional_diagnostics(self):
        rows = [
            prediction("UP", 0.2, "correct", {"trend5": 1},
                       "2026-12-01T00:00:00+00:00"),
            prediction("DOWN", -0.4, "late_prediction", {"trend5": -1},
                       "2026-12-01T00:05:00+00:00"),
        ]

        report = format_signal_diagnostics(rows)

        self.assertIn("Evaluated directional signals: 1", report)
        self.assertIn("UP: n=1, correct=1, incorrect=0", report)
        self.assertIn("DOWN: n=0", report)
        self.assertNotIn("Evaluated directional signals: 2", report)

    def test_reports_direction_score_bands_and_feature_medians(self):
        rows = [
            prediction("UP", 0.05, "correct", {"trend5": 1, "rsi": 55,
                       "signal_basis": "trend fallback", "confidence": "low"},
                       "2026-12-01T00:00:00+00:00"),
            prediction("DOWN", -0.15, "incorrect", {"trend5": -1, "rsi": 45,
                       "signal_basis": "composite", "confidence": "medium"},
                       "2026-12-01T00:05:00+00:00"),
            prediction("UP", 0.35, "incorrect", {"trend5": -1, "rsi": 48,
                       "signal_basis": "composite", "confidence": "high"},
                       "2026-12-01T00:10:00+00:00"),
            prediction("DOWN", -0.04, "correct", {"trend5": 1, "rsi": 52,
                       "signal_basis": "candle fallback", "confidence": "low"},
                       "2026-12-01T00:15:00+00:00"),
        ]

        report = format_signal_diagnostics(rows)

        self.assertIn("UP: n=2, correct=1, incorrect=1, hit_rate=50.00%", report)
        self.assertIn("DOWN: n=2, correct=1, incorrect=1, hit_rate=50.00%", report)
        self.assertIn("|score| 0.00-0.10: n=2, correct=2, incorrect=0, hit_rate=100.00%", report)
        self.assertIn("|score| 0.10-0.20: n=1, correct=0, incorrect=1, hit_rate=0.00%", report)
        self.assertIn("fallback (|score| < 0.08): n=2, correct=2, incorrect=0, hit_rate=100.00%", report)
        self.assertIn("composite score (|score| >= 0.08): n=2, correct=0, incorrect=2, hit_rate=0.00%", report)
        self.assertIn("trend fallback: n=1, correct=1, incorrect=0", report)
        self.assertIn("low: n=2, correct=2, incorrect=0", report)
        self.assertIn("Aligned: 2/2", report)
        self.assertIn("trend5: correct median=1 (n=2) | incorrect median=-1 (n=2)", report)
        self.assertIn("early_half: n=2", report)
        self.assertIn("recent_half: n=2", report)

    def test_ignores_pending_flat_and_invalid_direction_rows(self):
        rows = [
            prediction("UP", 0.2, "pending", {"trend5": 1}, "2026-12-01T00:00:00+00:00"),
            prediction("WAIT", 0.0, "correct", {"trend5": 0}, "2026-12-01T00:05:00+00:00"),
            prediction("UP", 0.1, "flat", {"trend5": 1}, "2026-12-01T00:10:00+00:00"),
        ]

        report = format_signal_diagnostics(rows)

        self.assertEqual(
            report,
            "No closed directional predictions available for diagnostics."
        )

    def test_reports_pattern_and_market_structure_event_hit_rates(self):
        rows = [
            prediction("UP", 0.2, "correct",
                       {"patterns": ["قاعان"], "liquidity_sweep": "سحب سيولة أسفل القاع"}, 
                       "2026-12-01T00:00:00+00:00"),
            prediction("DOWN", -0.2, "incorrect",
                       {"patterns": ["قاعان"], "liquidity_sweep": None},
                       "2026-12-01T00:05:00+00:00"),
            prediction("DOWN", -0.3, "correct",
                       {"patterns": [], "breakout": "اختراق هابط", "retest": None},
                       "2026-12-01T00:10:00+00:00"),
        ]

        report = format_signal_diagnostics(rows)

        self.assertIn("قاعان: n=2, correct=1, incorrect=1, hit_rate=50.00%", report)
        self.assertIn("No detected pattern: n=1, correct=1, incorrect=0, hit_rate=100.00%", report)
        self.assertIn("سحب سيولة أسفل القاع: n=1, correct=1, incorrect=0, hit_rate=100.00%", report)
        self.assertIn("اختراق هابط: n=1, correct=1, incorrect=0, hit_rate=100.00%", report)
        self.assertIn("groups can overlap", report)

    def test_handles_malformed_feature_json_and_missing_scores(self):
        rows = [{
            "direction": "UP",
            "score": None,
            "audit_outcome": "correct",
            "features_json": "{bad json",
            "target_open_utc": "2026-12-01T00:00:00+00:00",
        }]

        report = format_signal_diagnostics(rows)

        self.assertIn("Evaluated directional signals: 1", report)
        self.assertIn("UP: n=1, correct=1, incorrect=0, hit_rate=100.00%", report)
        self.assertIn("|score| 0.00-0.10: n=0", report)
        self.assertIn("No strong-score rows.", report)


class PredictionLoadingTests(unittest.TestCase):
    def _make_database(self, schema, rows=()):
        temp_dir = tempfile.TemporaryDirectory()
        path = Path(temp_dir.name) / "predictions.sqlite3"
        con = sqlite3.connect(path)
        try:
            con.execute(schema)
            con.executemany(
                "INSERT INTO predictions VALUES (?, ?, ?, ?, ?)"
                if "timeframe TEXT" in schema else
                "INSERT INTO predictions VALUES (?, ?, ?, ?)",
                rows,
            )
            con.commit()
        finally:
            con.close()
        self.addCleanup(temp_dir.cleanup)
        return path

    def test_only_five_minute_predictions_are_loaded(self):
        path = self._make_database(
            "CREATE TABLE predictions (target_open_ms INTEGER, created_ms INTEGER, "
            "direction TEXT, score REAL, timeframe TEXT)",
            [
                (300000, 1, "UP", 0.2, "5m"),
                (60000, 2, "DOWN", -0.1, "1m"),
                (600000, 3, "DOWN", -0.3, "5m"),
            ],
        )

        rows = load_predictions(path)

        self.assertEqual([row["target_open_ms"] for row in rows], [300000, 600000])
        self.assertTrue(all(row["timeframe"] == "5m" for row in rows))

    def test_refuses_database_without_timeframe_metadata(self):
        path = self._make_database(
            "CREATE TABLE predictions (target_open_ms INTEGER, created_ms INTEGER, "
            "direction TEXT, score REAL)",
            [(60000, 1, "UP", 0.1)],
        )

        with self.assertRaisesRegex(RuntimeError, "no timeframe column"):
            load_predictions(path)

    def test_same_target_predictions_are_ordered_by_creation_time(self):
        path = self._make_database(
            "CREATE TABLE predictions (target_open_ms INTEGER, created_ms INTEGER, "
            "direction TEXT, score REAL, timeframe TEXT)",
            [
                (300000, 2000, "DOWN", -0.2, "5m"),
                (300000, 1000, "UP", 0.2, "5m"),
            ],
        )

        rows = load_predictions(path)

        self.assertEqual(
            [(row["target_open_ms"], row["created_ms"], row["direction"]) for row in rows],
            [(300000, 1000, "UP"), (300000, 2000, "DOWN")],
        )

class AuditMainIntegrationTests(unittest.TestCase):
    def test_main_report_excludes_late_rows_and_skips_overlapping_paper_entry(self):
        import csv
        import io
        import os
        from contextlib import redirect_stdout
        from unittest.mock import patch

        import audit_history

        target = 300_000
        later_target = target + INTERVAL_MS
        features = json.dumps({
            "price": 100.0,
            "atr_pct": 1.0,
            "ready": True,
        })
        predictions = [
            {
                "target_open_ms": target,
                "created_ms": target - 1_000,
                "direction": "UP",
                "score": 0.2,
                "features_json": features,
                "report_text": "",
            },
            {
                "target_open_ms": target,
                "created_ms": target - 2_000,
                "direction": "DOWN",
                "score": -0.2,
                "features_json": features,
                "report_text": "",
            },
            {
                "target_open_ms": later_target,
                "created_ms": later_target,
                "direction": "UP",
                "score": 0.3,
                "features_json": features,
                "report_text": "",
            },
        ]
        candle = {
            "open": 100.0,
            "high": 100.2,
            "low": 99.8,
            "close": 100.1,
            "close_time": later_target + INTERVAL_MS - 1,
        }
        candles = {target: candle, later_target: candle}

        with tempfile.TemporaryDirectory() as temp_dir:
            previous_cwd = Path.cwd()
            try:
                os.chdir(temp_dir)
                Path("unused.sqlite3").touch()
                output = io.StringIO()
                with patch("sys.argv", [
                    "audit_history.py", "--db", "unused.sqlite3", "--max-hold", "1",
                    "--fee-bps", "0", "--slippage-bps", "0",
                ]), patch.object(audit_history, "load_predictions", return_value=predictions), \
                     patch.object(audit_history, "fetch_klines", return_value=candles), \
                     patch.object(audit_history.time, "time", return_value=3_000), \
                     redirect_stdout(output):
                    audit_history.main()

                with Path("audit_joined.csv").open(
                    newline="", encoding="utf-8-sig"
                ) as handle:
                    audited = list(csv.DictReader(handle))
                summary = Path("audit_summary.txt").read_text(encoding="utf-8")

                self.assertEqual(
                    [row["paper_trade_status"] for row in audited],
                    ["evaluated", "overlap_skipped", "late_prediction_excluded"],
                )
                self.assertEqual(
                    [row["audit_outcome"] for row in audited],
                    ["correct", "incorrect", "late_prediction"],
                )
                self.assertIn("Directional predictions evaluated: 2", summary)
                self.assertIn("Late/at-open predictions excluded from hit rate: 1", summary)
                self.assertIn("Paper trades evaluated (non-overlapping): 1", summary)
                self.assertIn("Paper entries skipped due to overlap: 1", summary)
                self.assertIn("Late predictions excluded from paper execution: 1", summary)
            finally:
                os.chdir(previous_cwd)


if __name__ == "__main__":
    unittest.main()
