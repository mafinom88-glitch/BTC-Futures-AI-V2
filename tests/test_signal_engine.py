import unittest

from signal_engine import candle_fallback, completed_candles, next_preclose_target, resolve_direction


class CompletedCandleTests(unittest.TestCase):
    def test_only_closed_candles_are_returned_in_order(self):
        candles = [
            {"close": 10, "closed": True},
            {"close": 11, "closed": False},
            {"close": 12, "closed": True},
            {"close": 13},
        ]
        result = completed_candles(candles)
        self.assertEqual([x["close"] for x in result], [10, 12])
        self.assertEqual(len(candles), 4)


class DirectionTests(unittest.TestCase):
    def test_strong_positive_score_is_up(self):
        signal = resolve_direction(0.40, -1, -1, -5, -8)
        self.assertEqual(signal.direction, "UP")
        self.assertEqual(signal.confidence, "مرتفع نسبياً")

    def test_strong_negative_score_is_down(self):
        signal = resolve_direction(-0.40, 1, 1, 5, 8)
        self.assertEqual(signal.direction, "DOWN")

    def test_neutral_score_uses_trend_stack(self):
        signal = resolve_direction(0.01, trend5=1, trend15=1, momentum_bps=2)
        self.assertEqual(signal.direction, "UP")
        self.assertEqual(signal.confidence, "متوسط")

    def test_candle_body_is_fallback_and_trace_is_saved(self):
        signal = resolve_direction(0.0, candle_body_bps=1.2)
        self.assertEqual(signal.direction, "UP")
        self.assertEqual(signal.decision_path, "fallback")
        self.assertEqual(signal.fallback_stage, "candle_body")
        self.assertEqual(signal.diagnostics()["resolver_candle_body_sign"], 1)

    def test_trend_momentum_fallback_exposes_all_components(self):
        signal = resolve_direction(
            0.01, trend5=1, trend15=-1, momentum_bps=3.0
        )
        self.assertEqual(signal.fallback_stage, "trend_momentum")
        self.assertAlmostEqual(signal.fallback_score, 0.30)
        self.assertEqual(signal.diagnostics()["resolver_trend5_sign"], 1)
        self.assertEqual(signal.diagnostics()["resolver_trend15_sign"], -1)
        self.assertEqual(signal.diagnostics()["resolver_momentum_sign"], 1)

    def test_last_nonflat_candle_fallback_is_distinguished(self):
        signal = resolve_direction(0.0, fallback_direction=-1)
        self.assertEqual(signal.direction, "DOWN")
        self.assertEqual(signal.fallback_stage, "last_nonflat_candle")

    def test_forced_up_without_direction_is_distinguished(self):
        signal = resolve_direction(0.0)
        self.assertEqual(signal.direction, "UP")
        self.assertEqual(signal.fallback_stage, "forced_up_no_direction")
        self.assertEqual(signal.confidence, "منخفض")
        self.assertIn("اضطراري", signal.basis)

    def test_composite_score_trace_overrides_opposite_fallback_inputs(self):
        signal = resolve_direction(
            0.40, trend5=-1, trend15=-1, momentum_bps=-5, candle_body_bps=-8
        )
        self.assertEqual(signal.direction, "UP")
        self.assertEqual(signal.decision_path, "composite")
        self.assertEqual(signal.fallback_stage, "not_used")
        self.assertAlmostEqual(signal.diagnostics()["resolver_input_score"], 0.40)

    def test_candle_history_fallback(self):
        candles = [
            {"open": 100 + i, "close": 101 + i}
            for i in range(30)
        ]
        signal = candle_fallback(candles)
        self.assertEqual(signal.direction, "UP")

    def test_empty_candle_history_is_explicitly_low_confidence(self):
        signal = candle_fallback([])
        self.assertIn(signal.direction, ("UP", "DOWN"))
        self.assertEqual(signal.confidence, "منخفض")

    def test_alert_is_scheduled_before_next_five_minute_close(self):
        target_ms, fire_at = next_preclose_target(100.0, 5)
        self.assertEqual(target_ms, 300000)
        self.assertEqual(fire_at, 295.0)

    def test_missed_alert_window_moves_to_the_following_candle(self):
        target_ms, fire_at = next_preclose_target(296.0, 5)
        self.assertEqual(target_ms, 600000)
        self.assertEqual(fire_at, 595.0)

    def test_alert_lead_is_clamped(self):
        target_ms, fire_at = next_preclose_target(100.0, 0)
        self.assertEqual(target_ms, 300000)
        self.assertEqual(fire_at, 299.0)


if __name__ == "__main__":
    unittest.main()
