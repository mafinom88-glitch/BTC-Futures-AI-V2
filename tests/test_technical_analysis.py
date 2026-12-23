import unittest

from technical_analysis import _pivots, analyze_market_structure


def candle(open_price, high, low, close):
    return {"open": open_price, "high": high, "low": low, "close": close}


class MarketStructureTests(unittest.TestCase):
    def test_insufficient_history_is_neutral(self):
        result = analyze_market_structure([candle(10, 11, 9, 10)] * 8)
        self.assertFalse(result["ready"])
        self.assertEqual(result["score"], 0.0)

    def test_equal_high_plateau_produces_one_confirmed_pivot(self):
        highs = [100, 101, 103, 103, 103, 102, 101, 102, 100, 99, 98]
        bars = [candle(100, high, 80 - i, 99) for i, high in enumerate(highs)]

        pivot_highs, _ = _pivots(bars)

        plateau_pivots = [item for item in pivot_highs if item[1] == 103]
        self.assertEqual(plateau_pivots, [(4, 103)])

    def test_equal_low_plateau_produces_one_confirmed_pivot(self):
        lows = [100, 99, 97, 97, 97, 98, 99, 100, 101, 102, 103]
        bars = [candle(100, 120 + i, low, 101) for i, low in enumerate(lows)]

        _, pivot_lows = _pivots(bars)

        plateau_pivots = [item for item in pivot_lows if item[1] == 97]
        self.assertEqual(plateau_pivots, [(4, 97)])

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

    def test_double_top_requires_two_peaks_separated_by_a_pivot_low(self):
        bars = []
        for i in range(13):
            high = 100.0 + i * 0.01
            low = 95.0 + i * 0.01
            if i in (2, 10):
                high = 110.0
            if i == 6:
                low = 90.0
            bars.append(candle(100.0, high, low, 100.0))

        result = analyze_market_structure(bars, current_price=100.0, atr=1.0)
        self.assertIn("قمتان", result["patterns"])
        self.assertNotIn("رأس وكتف", result["patterns"])

    def test_double_top_rejects_a_higher_intermediate_head(self):
        bars = []
        for i in range(13):
            high = 100.0 + i * 0.01
            low = 95.0 + i * 0.01
            if i == 2:
                high = 110.0
            elif i == 6:
                high = 112.0
                low = 94.0
            elif i == 10:
                high = 110.0
            bars.append(candle(100.0, high, low, 100.0))

        result = analyze_market_structure(bars, current_price=100.0, atr=1.0)
        self.assertNotIn("قمتان", result["patterns"])
        self.assertIn("رأس وكتف", result["patterns"])

    def test_double_top_rejects_an_insufficient_valley(self):
        bars = []
        for i in range(13):
            high = 109.98 + i * 0.001
            low = 109.95 + i * 0.001
            if i in (2, 10):
                high = 110.0
            if i == 6:
                low = 109.9
            bars.append(candle(109.96, high, low, 109.96))

        result = analyze_market_structure(bars, current_price=109.97, atr=1.0)
        self.assertNotIn("قمتان", result["patterns"])

    def test_double_bottom_requires_two_lows_separated_by_a_pivot_high(self):
        bars = []
        for i in range(13):
            high = 105.0 + i * 0.01
            low = 100.0 - i * 0.01
            if i in (2, 10):
                low = 90.0
            if i == 6:
                high = 110.0
            bars.append(candle(100.0, high, low, 100.0))

        result = analyze_market_structure(bars, current_price=100.0, atr=1.0)
        self.assertIn("قاعان", result["patterns"])
        self.assertNotIn("رأس وكتف مقلوب", result["patterns"])

    def test_double_bottom_rejects_a_lower_intermediate_head(self):
        bars = []
        for i in range(13):
            high = 105.0 + i * 0.01
            low = 100.0 - i * 0.01
            if i == 2:
                low = 90.0
            elif i == 6:
                low = 88.0
                high = 111.0
            elif i == 10:
                low = 90.0
            bars.append(candle(100.0, high, low, 100.0))

        result = analyze_market_structure(bars, current_price=100.0, atr=1.0)
        self.assertNotIn("قاعان", result["patterns"])
        self.assertIn("رأس وكتف مقلوب", result["patterns"])

    def test_double_bottom_rejects_an_insufficient_peak(self):
        bars = []
        for i in range(13):
            high = 90.08 + i * 0.001
            low = 90.05 - i * 0.001
            if i in (2, 10):
                low = 90.0
            if i == 6:
                high = 90.1
            bars.append(candle(90.04, high, low, 90.04))

        result = analyze_market_structure(bars, current_price=90.04, atr=1.0)
        self.assertNotIn("قاعان", result["patterns"])

    def test_result_has_all_structure_fields(self):
        bars = [candle(100+i*0.1, 102+i*0.1, 98+i*0.1, 101+i*0.1)
                for i in range(30)]
        result = analyze_market_structure(bars, atr=1)
        for key in ("patterns", "support", "resistance", "swing_high",
                    "swing_low", "sweep", "breakout", "false_breakout", "retest", "demand", "supply"):
            self.assertIn(key, result)


if __name__ == "__main__":
    unittest.main()
