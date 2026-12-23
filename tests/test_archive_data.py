import hashlib
import io
import unittest
import zipfile
from unittest.mock import patch

from backtest_scalping import _read_archive_rows


class ArchiveParserTests(unittest.TestCase):
    def make_archive(self, csv_text):
        payload = io.BytesIO()
        with zipfile.ZipFile(payload, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("BTCUSDT-1m-test.csv", csv_text)
        return payload.getvalue()

    def test_reads_official_archive_and_verifies_checksum(self):
        blob = self.make_archive(
            "open_time,open,high,low,close,volume,close_time\n"
            "60000,100,102,99,101,12,119999\n"
        )
        checksum = (hashlib.sha256(blob).hexdigest() + " archive.zip").encode()
        with patch("backtest_scalping._download_archive", side_effect=[blob, checksum]):
            rows = _read_archive_rows("https://example.invalid/archive.zip", 0, 120000)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["t"], 60000)
        self.assertEqual(rows[0]["close"], 101.0)
        self.assertEqual(rows[0]["volume"], 12.0)

    def test_rejects_archive_when_checksum_is_missing(self):
        blob = self.make_archive("60000,100,102,99,101,12,119999\\n")
        with patch("backtest_scalping._download_archive", side_effect=[blob, None]):
            with self.assertRaisesRegex(RuntimeError, "Missing SHA-256 checksum"):
                _read_archive_rows("https://example.invalid/archive.zip", 0, 120000)

    def test_rejects_malformed_archive_checksum(self):
        blob = self.make_archive("60000,100,102,99,101,12,119999\\n")
        with patch("backtest_scalping._download_archive", side_effect=[blob, b"not-a-sha256 checksum.zip"]):
            with self.assertRaisesRegex(RuntimeError, "Invalid SHA-256 checksum"):
                _read_archive_rows("https://example.invalid/archive.zip", 0, 120000)

    def test_rejects_archive_checksum_mismatch(self):
        blob = self.make_archive("60000,100,102,99,101,12,119999\n")
        with patch("backtest_scalping._download_archive", side_effect=[blob, b"0" * 64 + b" archive.zip"]):
            with self.assertRaisesRegex(RuntimeError, "SHA-256 mismatch"):
                _read_archive_rows("https://example.invalid/archive.zip", 0, 120000)


if __name__ == "__main__":
    unittest.main()
