import unittest

from stats_report import format_prediction_stats


class TimeframeStatisticsTests(unittest.TestCase):
    def test_legacy_one_minute_records_do_not_affect_five_minute_stats(self):
        rows = [
            ("UP", "correct", "5m"),
            ("DOWN", "incorrect", "5m"),
            ("WAIT", "skipped", "5m"),
            ("DOWN", "flat", "5m"),
            ("UP", "correct", "1m"),
            ("UP", "incorrect", "1m"),
        ]

        report = format_prediction_stats(rows)

        self.assertIn("الإطار الزمني: 5m فقط", report)
        self.assertIn("التوقعات المحسومة: 4", report)
        self.assertIn("صحيحة: 1 | خاطئة: 1", report)
        self.assertIn("شموع متعادلة: 1 | انتظار: 1", report)
        self.assertIn("دقة إشارات الصعود والهبوط: 50.0%", report)
        self.assertIn("دقة الصعود: 100.0% (1/1)", report)
        self.assertIn("دقة الهبوط: 0.0% (0/1)", report)

    def test_no_five_minute_rows_returns_unavailable_rates(self):
        rows = [
            ("UP", "correct", "1m"),
            ("DOWN", "incorrect", "1m"),
        ]

        report = format_prediction_stats(rows)

        self.assertIn("التوقعات المحسومة: 0", report)
        self.assertIn("دقة إشارات الصعود والهبوط: غير متاح", report)
        self.assertIn("دقة الصعود: غير متاح (0/0)", report)
        self.assertIn("دقة الهبوط: غير متاح (0/0)", report)


if __name__ == "__main__":
    unittest.main()
