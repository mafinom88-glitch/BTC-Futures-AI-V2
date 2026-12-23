import json
import unittest

from audit_history import format_signal_diagnostics


def prediction(direction, score, outcome, features, timestamp):
    return {
        "direction": direction,
        "score": score,
        "audit_outcome": outcome,
        "features_json": json.dumps(features),
        "target_open_utc": timestamp,
    }


class SignalDiagnosticsTests(unittest.TestCase):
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


if __name__ == "__main__":
    unittest.main()
