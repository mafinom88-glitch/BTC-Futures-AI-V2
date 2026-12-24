import contextlib
import csv
import io
import json
import tempfile
import unittest
from pathlib import Path

from analyze_prediction_errors import (
    build_diagnostics,
    classify_flow_alignment,
    classify_move,
    classify_trend_alignment,
    load_audit_csv,
    write_outputs,
    wilson_interval,
)


class ErrorDiagnosticTests(unittest.TestCase):
    def make_row(self, *, direction, actual, outcome, score, features, target, change, net="", exit_reason=""):
        return {
            "target_open_utc": target,
            "created_utc": target,
            "direction": direction,
            "actual_candle": actual,
            "score": str(score),
            "candle_change_pct": str(change),
            "audit_outcome": outcome,
            "paper_trade_net_bps": net,
            "paper_exit_reason": exit_reason,
            "features_json": json.dumps(features, ensure_ascii=False),
            "report_text": "sample report",
        }

    def write_csv(self, path, rows):
        fields = list(rows[0])
        with path.open("w", newline="", encoding="utf-8-sig") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)

    def test_wilson_interval_is_finite_and_contains_observed_rate(self):
        lower, upper = wilson_interval(75, 152)
        self.assertLess(lower, 75 / 152)
        self.assertGreater(upper, 75 / 152)
        self.assertAlmostEqual(lower * 100, 41.5089, places=3)
        self.assertAlmostEqual(upper * 100, 57.2078, places=3)
        self.assertIsNone(wilson_interval(0, 0))

    def test_move_size_thresholds(self):
        self.assertEqual(classify_move(None), "unknown (ATR unavailable)")
        self.assertEqual(classify_move(0.05), "tiny (<0.10 ATR)")
        self.assertEqual(classify_move(0.2), "small (0.10-0.35 ATR)")
        self.assertEqual(classify_move(0.5), "medium (0.35-0.75 ATR)")
        self.assertEqual(classify_move(1.0), "large (>=0.75 ATR)")

    def test_alignment_labels_are_direction_relative(self):
        up = {"direction": "UP", "features": {"trend5": 1, "trend15": 1, "obi": .2, "ofi": .1, "delta": .3}}
        down = {"direction": "DOWN", "features": {"trend5": -1, "trend15": -1, "obi": -.2, "ofi": -.1, "delta": -.3}}
        self.assertEqual(classify_trend_alignment(up), "both/timeframes aligned")
        self.assertEqual(classify_flow_alignment(up), "all available flow aligned")
        self.assertEqual(classify_trend_alignment(down), "both/timeframes aligned")
        self.assertEqual(classify_flow_alignment(down), "all available flow aligned")

    def test_reads_realistic_csv_and_reports_error_context(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "audit.csv"
            rows = [
                self.make_row(direction="UP", actual="UP", outcome="correct", score=.2,
                              features={"atr_pct": .2, "trend5": 1, "trend15": 1, "obi": .2, "ofi": .1, "delta": .3, "signal_basis": "composite", "confidence": "high", "patterns": ["قاعان"]},
                              target="2026-12-24T00:00:00+00:00", change=.2, net="5", exit_reason="target"),
                self.make_row(direction="UP", actual="DOWN", outcome="incorrect", score=.3,
                              features={"atr_pct": .2, "trend5": -1, "trend15": -1, "obi": -.2, "ofi": -.1, "delta": -.3, "signal_basis": "composite", "confidence": "high", "patterns": ["قاعان"]},
                              target="2026-12-24T00:05:00+00:00", change=-.1, net="-12", exit_reason="stop"),
                self.make_row(direction="DOWN", actual="UP", outcome="incorrect", score=-.01,
                              features={"atr_pct": .2, "trend5": 1, "trend15": 1, "obi": .2, "ofi": .1, "delta": .3, "signal_basis": "ترجيح الاتجاه والزخم بسبب حياد المحصلة", "confidence": "low", "patterns": []},
                              target="2026-12-24T00:10:00+00:00", change=.01, net="-8", exit_reason="stop"),
                self.make_row(direction="DOWN", actual="DOWN", outcome="correct", score=-.4,
                              features={"atr_pct": .2, "trend5": -1, "trend15": -1, "obi": -.2, "ofi": -.1, "delta": -.3},
                              target="2026-12-24T00:15:00+00:00", change=-.4, net="4", exit_reason="target"),
                self.make_row(direction="UP", actual="FLAT", outcome="flat", score=.1,
                              features={"atr_pct": .2}, target="2026-12-24T00:20:00+00:00", change=0),
            ]
            self.write_csv(path, rows)
            loaded = load_audit_csv(path)
            report, groups, decided = build_diagnostics(loaded)
            self.assertEqual(len(decided), 4)
            self.assertIn("ERRORS BY CANDLE MOVE SIZE", report)
            self.assertIn("both/timeframes opposed", report)
            self.assertIn("all available flow opposed", report)
            self.assertIn("PAPER MODEL BY DIRECTIONAL OUTCOME", report)
            self.assertTrue(groups)
            outputs = write_outputs(loaded, str(Path(folder) / "deep"))
            for output in outputs:
                self.assertTrue(output.exists())
            with outputs[2].open(newline="", encoding="utf-8-sig") as handle:
                wrong = list(csv.DictReader(handle))
            self.assertEqual(len(wrong), 2)
            self.assertEqual(wrong[1]["decision_path"], "fallback")
            self.assertIn("move_size", wrong[1])
            self.assertEqual(
                wrong[1]["resolver_fallback_stage"],
                "trend_momentum (legacy; component values not saved)"
            )

    def test_prefers_saved_resolver_trace_over_legacy_score_inference(self):
        features = {
            "resolver_decision_path": "fallback",
            "resolver_fallback_stage": "forced_up_no_direction",
            "resolver_fallback_score": 0.0,
            "signal_basis": "new diagnostic trace",
        }
        row = {
            "direction": "UP",
            "score_num": 0.0,
            "features": features,
        }
        from analyze_prediction_errors import categorical_value
        self.assertEqual(categorical_value(row, "decision_path"), "fallback")
        self.assertEqual(categorical_value(row, "fallback_stage"), "forced_up_no_direction")

    def test_refuses_overwrite_and_preserves_input(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "audit.csv"
            rows = [self.make_row(direction="UP", actual="UP", outcome="correct", score=.2,
                                  features={"atr_pct": .2}, target="2026-12-24T00:00:00+00:00", change=.2)]
            self.write_csv(path, rows)
            before = path.read_bytes()
            write_outputs(load_audit_csv(path), str(Path(folder) / "result"))
            with self.assertRaises(FileExistsError):
                write_outputs(load_audit_csv(path), str(Path(folder) / "result"))
            self.assertEqual(path.read_bytes(), before)

    def test_rejects_missing_columns_and_bad_json_safely(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "bad.csv"
            path.write_text("direction,score\nUP,0.2\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "missing required columns"):
                load_audit_csv(path)


    def test_main_reports_incorrect_count_without_treating_path_as_rows(self):
        from analyze_prediction_errors import main
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source = root / "audit.csv"
            rows = [
                self.make_row(direction="UP", actual="UP", outcome="correct", score=.2,
                              features={}, target="2026-12-24T00:00:00+00:00", change=.2),
                self.make_row(direction="UP", actual="DOWN", outcome="incorrect", score=.2,
                              features={}, target="2026-12-24T00:05:00+00:00", change=-.2),
            ]
            self.write_csv(source, rows)
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                main(["--input", str(source), "--prefix", str(root / "result")])
            self.assertIn("Loaded 2 rows; evaluated 2; incorrect 1.", output.getvalue())


if __name__ == "__main__":
    unittest.main()
