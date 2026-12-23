import unittest

from health_report import format_runtime_health


class RuntimeHealthReportTests(unittest.TestCase):
    def healthy_snapshot(self):
        now = 100_000
        return {
            "now_ms": now,
            "startup_ms": 10_000,
            "market_ws_connected": True,
            "public_ws_connected": True,
            "public_ws_reconnects": 1,
            "last_market_message_ms": now - 1_000,
            "last_agg_trade_ms": now - 500,
            "last_5m_kline_ms": now - 2_000,
            "last_15m_kline_ms": now - 3_000,
            "last_mark_update_ms": now - 1_000,
            "last_oi_update_ms": now - 10_000,
            "last_depth_event_ms": now - 100,
            "book_synced": True,
            "book_gap_count": 2,
            "depth_queue_size": 3,
            "depth_queue_capacity": 30_000,
            "candles_5m_count": 300,
            "candles_15m_count": 100,
            "trade_samples": 200,
            "oi_samples": 10,
            "subscriber_count": 4,
            "db_predictions_5m": 100,
            "db_pending_5m": 1,
            "candles_ready": True,
        }

    def test_healthy_feeds_are_reported_without_warnings(self):
        report = format_runtime_health(self.healthy_snapshot())

        self.assertIn("لا توجد مؤشرات تأخر", report)
        self.assertIn("دفتر الأوامر: متزامن وحديث", report)
        self.assertIn("قاعدة البيانات 5m: 100 توقع | 1 غير محسوم", report)
        self.assertIn("التداول الآلي: معطل", report)

    def test_stale_feeds_and_unsynchronized_book_are_flagged(self):
        snapshot = self.healthy_snapshot()
        snapshot.update({
            "market_ws_connected": False,
            "public_ws_connected": False,
            "last_market_message_ms": 0,
            "last_agg_trade_ms": 0,
            "last_5m_kline_ms": 0,
            "last_15m_kline_ms": 0,
            "last_mark_update_ms": 0,
            "last_oi_update_ms": 0,
            "last_depth_event_ms": 0,
            "book_synced": False,
            "candles_ready": False,
        })

        report = format_runtime_health(snapshot)

        self.assertIn("اتصال WebSocket السوق غير نشط", report)
        self.assertIn("تدفق AggTrades قديم", report)
        self.assertIn("بيانات دفتر الأوامر غير متزامنة", report)
        self.assertIn("التحليل الاحتياطي", report)
        self.assertIn("يوجد", report)

    def test_near_full_depth_queue_is_warned(self):
        snapshot = self.healthy_snapshot()
        snapshot["depth_queue_size"] = 25_000

        report = format_runtime_health(snapshot)

        self.assertIn("طابور العمق يقترب من الامتلاء", report)

    def test_database_read_failure_is_visible_without_exposing_paths(self):
        snapshot = self.healthy_snapshot()
        snapshot["db_error"] = True
        snapshot["database_path"] = "/private/user/bot.sqlite3"

        report = format_runtime_health(snapshot)

        self.assertIn("تعذر قراءة إحصاءات SQLite", report)
        self.assertNotIn("/private/user", report)

    def test_future_timestamps_do_not_create_negative_ages(self):
        snapshot = self.healthy_snapshot()
        snapshot["last_market_message_ms"] = snapshot["now_ms"] + 60_000

        report = format_runtime_health(snapshot)

        self.assertIn("WebSocket السوق: سليم | آخر رسالة: 0.0 ثانية", report)


if __name__ == "__main__":
    unittest.main()
