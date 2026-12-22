import unittest

from signal_engine import candle_fallback, resolve_direction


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

    def test_candle_body_is_fallback(self):
        signal = resolve_direction(0.0, candle_body_bps=1.2)
        self.assertEqual(signal.direction, "UP")

    def test_flat_context_still_has_direction_but_very_low_confidence(self):
        signal = resolve_direction(0.0)
        self.assertEqual(signal.direction, "DOWN")
        self.assertEqual(signal.confidence, "منخفض")
        self.assertIn("لا توجد حركة", signal.basis)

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


if __name__ == "__main__":
    unittest.main()
