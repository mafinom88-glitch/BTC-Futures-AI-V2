import unittest

from backtest_scalping import (
    aggregate_5m, partial_5m_before_close, simulate_trade, metrics,
    walk_forward_metrics, fee_sensitivity_metrics,
)


class FeeSensitivityTests(unittest.TestCase):
    def test_recalculates_fees_without_removing_simulated_slippage(self):
        trades = [
            {"gross_bps": 20.0},
            {"gross_bps": -10.0},
        ]

        result = fee_sensitivity_metrics(trades, (0, 5, 10))

        self.assertAlmostEqual(result["0"]["expectancy_bps"], 5.0)
        self.assertAlmostEqual(result["0"]["profit_factor"], 2.0)
        self.assertAlmostEqual(result["5"]["expectancy_bps"], -5.0)
        self.assertAlmostEqual(result["5"]["profit_factor"], 0.5)
        self.assertAlmostEqual(result["10"]["expectancy_bps"], -15.0)
        self.assertAlmostEqual(result["10"]["profit_factor"], 0.0)

    def test_rejects_invalid_fee_sensitivity_values(self):
        with self.assertRaises(ValueError):
            fee_sensitivity_metrics([{"gross_bps": 10.0}], (-1,))
        with self.assertRaises(ValueError):
            fee_sensitivity_metrics([{"gross_bps": 10.0}], (float("nan"),))
        with self.assertRaises(ValueError):
            fee_sensitivity_metrics([{"gross_bps": 10.0}], (101,))


class HistoricalDataTests(unittest.TestCase):
    def test_aggregate_requires_five_contiguous_minutes(self):
        rows = []
        for i in range(5):
            rows.append({
                "t": i * 60_000, "open": 100 + i, "high": 102 + i,
                "low": 99 + i, "close": 101 + i, "volume": 2,
            })
        bars = aggregate_5m(rows)
        self.assertEqual(len(bars), 1)
        self.assertEqual(bars[0]["open"], 100)
        self.assertEqual(bars[0]["close"], 105)
        self.assertEqual(bars[0]["volume"], 10)

    def test_partial_excludes_final_minute_before_target_open(self):
        minute_map = {}
        for i in range(5):
            minute_map[i * 60_000] = {
                "t": i * 60_000, "open": 100 + i, "high": 101 + i,
                "low": 99 + i, "close": 100.5 + i, "volume": 1,
            }
        partial = partial_5m_before_close(minute_map, 300_000)
        self.assertIsNotNone(partial)
        self.assertEqual(partial["open"], 100)
        self.assertEqual(partial["close"], 103.5)
        self.assertEqual(partial["volume"], 4)
        self.assertEqual(partial["high"], 104)
        self.assertEqual(partial["low"], 99)


class ExecutionModelTests(unittest.TestCase):
    def test_stop_wins_when_stop_and_target_hit_in_same_bar_long(self):
        entry = {"open": 100}
        future = [{"open": 100, "high": 102, "low": 98, "close": 100}]
        result = simulate_trade(1, entry, future, 1, fee_bps=0, slippage_bps=0)
        self.assertEqual(result["exit_reason"], "both_hit_stop_first")
        self.assertAlmostEqual(result["exit"], 99.2)

    def test_stop_wins_when_stop_and_target_hit_in_same_bar_short(self):
        entry = {"open": 100}
        future = [{"open": 100, "high": 102, "low": 98, "close": 100}]
        result = simulate_trade(-1, entry, future, 1, fee_bps=0, slippage_bps=0)
        self.assertEqual(result["exit_reason"], "both_hit_stop_first")
        self.assertAlmostEqual(result["exit"], 100.8)

    def test_costs_reduce_net_return(self):
        entry = {"open": 100}
        future = [{"open": 100, "high": 102, "low": 100, "close": 101}]
        no_cost = simulate_trade(1, entry, future, 1, fee_bps=0, slippage_bps=0)
        with_cost = simulate_trade(1, entry, future, 1, fee_bps=5, slippage_bps=1)
        self.assertLess(with_cost["net_return"], no_cost["net_return"])

    def test_metrics_count_trades_and_drawdown(self):
        rows = [
            {"net_return": 0.01},
            {"net_return": -0.02},
            {"net_return": 0.01},
        ]
        result = metrics(rows)
        self.assertEqual(result["trades"], 3)
        self.assertAlmostEqual(result["win_rate_pct"], 200 / 3)
        self.assertGreater(result["max_drawdown_pct"], 0)

    def test_profit_factor_is_json_safe_when_there_are_no_losses(self):
        result = metrics([{"net_return": 0.01}, {"net_return": 0.02}])
        self.assertEqual(result["profit_factor"], "inf")

    def test_walk_forward_windows_are_chronological_and_non_overlapping(self):
        trades = [{"index": i, "net_return": 0.001} for i in range(100)]
        folds = walk_forward_metrics(trades, 100, 0.5, 0.2)
        self.assertEqual(len(folds), 3)
        self.assertEqual(folds[0]["test_start_index"], 50)
        self.assertEqual(folds[0]["test_end_index_exclusive"], 70)
        self.assertEqual(folds[1]["test_start_index"], 70)
        self.assertEqual(folds[2]["test_end_index_exclusive"], 100)


if __name__ == "__main__":
    unittest.main()
