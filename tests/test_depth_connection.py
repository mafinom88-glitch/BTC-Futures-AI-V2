import unittest

from bot import (
    depth_reconnect_base_delay,
    depth_reconnect_delay,
    require_depth_event,
)


class DepthConnectionRecoveryTests(unittest.TestCase):
    def test_reconnect_backoff_grows_and_caps(self):
        self.assertEqual(
            [depth_reconnect_base_delay(i) for i in range(7)],
            [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0],
        )

    def test_reconnect_delay_is_bounded_by_cap(self):
        for attempt in range(12):
            delay = depth_reconnect_delay(attempt)
            self.assertGreaterEqual(delay, 1.0)
            self.assertLessEqual(delay, 30.0)

    def test_disconnect_marker_forces_resynchronization(self):
        with self.assertRaisesRegex(RuntimeError, "resync required"):
            require_depth_event(None)

    def test_depth_payload_passes_through(self):
        event = {"U": 10, "u": 12, "pu": 9}
        self.assertIs(require_depth_event(event), event)

    def test_invalidation_disables_book_clears_ofi_and_wakes_worker(self):
        import asyncio
        import bot

        old_queue = bot.depth_queue
        old_synced = bot.book_synced
        old_ofi = list(bot.ofi_history)
        try:
            bot.depth_queue = asyncio.Queue(maxsize=2)
            bot.book_synced = True
            bot.ofi_history.clear()
            bot.ofi_history.append((1000, 0.5))

            bot.invalidate_depth_stream("unit test")

            self.assertFalse(bot.book_synced)
            self.assertEqual(len(bot.ofi_history), 0)
            self.assertIsNone(bot.depth_queue.get_nowait())
        finally:
            bot.depth_queue = old_queue
            bot.book_synced = old_synced
            bot.ofi_history.clear()
            bot.ofi_history.extend(old_ofi)

    def test_queue_overflow_discards_uncertain_events_and_keeps_marker(self):
        import asyncio
        import bot

        old_queue = bot.depth_queue
        old_synced = bot.book_synced
        old_ofi = list(bot.ofi_history)
        try:
            bot.depth_queue = asyncio.Queue(maxsize=1)
            bot.depth_queue.put_nowait({"U": 1, "u": 2, "pu": 0})
            bot.book_synced = True

            bot.invalidate_depth_stream("overflow test")

            self.assertFalse(bot.book_synced)
            self.assertEqual(bot.depth_queue.qsize(), 1)
            self.assertIsNone(bot.depth_queue.get_nowait())
        finally:
            bot.depth_queue = old_queue
            bot.book_synced = old_synced
            bot.ofi_history.clear()
            bot.ofi_history.extend(old_ofi)


if __name__ == "__main__":
    unittest.main()
