import unittest

from technical_analysis import analyze_market_structure


def candle(open_price, high, low, close):
    return {"open": open_price, "high": high, "low": low, "close": close}


class MarketStructureTests(unittest.TestCase):
    def test_insufficient_history_is_neutral(self):
        result = analyze_market_structure([candle(10, 11, 9, 10)] * 8)
        self.assertFalse(result["ready"])
        self.assertEqual(result["score"], 0.0)

    def test_support_resistance_and_swings_are_returned(self):
        prices = [100, 103, 101, 105, 102, 104, 100, 103, 101, 106,
                  102, 105, 101, 104, 102, 107, 103, 105, 102, 104,
                  101, 103, 102, 104, 103]
        bars = [candle(p, p + 1, p - 1, p + 0.2) for p in prices]
        result = analyze_market_structure(bars, current_price=103, atr=2)
        self.assertTrue(result["ready"])
        self.assertIsNotNone(result["swing_high"])
        self.assertIsNotNone(result["swing_low"])
        self.assertIsNotNone(result["support"])
        self.assertIsNotNone(result["resistance"])

    def test_head_and_shoulders_is_detected_from_confirmed_pivots(self):
        highs = [101, 102, 103, 105, 103, 102, 103, 110, 104,
                 102, 103, 105, 103, 102, 101, 100, 99, 98]
        bars = [candle(99, h, 95, 99.5) for h in highs]
        result = analyze_market_structure(bars, current_price=100, atr=1)
        self.assertIn("رأس وكتف", result["patterns"])

    def test_inverse_head_and_shoulders_is_detected(self):
        lows = [99, 98, 97, 95, 97, 98, 97, 90, 96,
                98, 97, 95, 97, 98, 99, 100, 101, 102]
        bars = [candle(101, 106 - i * 0.2, low, 101.5) for i, low in enumerate(lows)]
        result = analyze_market_structure(bars, current_price=100, atr=1)
        self.assertIn("رأس وكتف مقلوب", result["patterns"])
        self.assertGreater(result["score"], 0)

    def test_upside_liquidity_sweep_is_bearish(self):
        bars = []
        for i in range(24):
            base = 100 + (i % 3) * 0.2
            bars.append(candle(base, 102, 98, 100))
        bars[-1] = candle(100, 104, 99, 101)
        result = analyze_market_structure(bars, current_price=101, atr=1)
        self.assertIn("أعلى القمة", result["sweep"])
        self.assertLess(result["score"], 0)

    def test_downside_liquidity_sweep_is_bullish(self):
        bars = []
        for i in range(24):
            base = 100 + (i % 3) * 0.2
            bars.append(candle(base, 102, 98, 100))
        bars[-1] = candle(100, 101, 96, 99)
        result = analyze_market_structure(bars, current_price=99, atr=1)
        self.assertIn("أسفل القاع", result["sweep"])
        self.assertGreater(result["score"], 0)

    def test_result_has_all_structure_fields(self):
        bars = [candle(100+i*0.1, 102+i*0.1, 98+i*0.1, 101+i*0.1)
                for i in range(30)]
        result = analyze_market_structure(bars, atr=1)
        for key in ("patterns", "support", "resistance", "swing_high",
                    "swing_low", "sweep", "breakout", "false_breakout", "retest", "demand", "supply"):
            self.assertIn(key, result)


if __name__ == "__main__":
    unittest.main()
