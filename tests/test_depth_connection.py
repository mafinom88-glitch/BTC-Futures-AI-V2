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


if __name__ == "__main__":
    unittest.main()
