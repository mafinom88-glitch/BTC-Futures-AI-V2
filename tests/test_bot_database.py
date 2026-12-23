import sqlite3
import tempfile
import unittest
from pathlib import Path

import bot


class PredictionDatabaseMigrationTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "btc.sqlite3"
        self.original_db_path = bot.DB_PATH
        bot.DB_PATH = str(self.db_path)
        self.addCleanup(self._restore_database_path)

    def _restore_database_path(self):
        bot.DB_PATH = self.original_db_path
        self.temp_dir.cleanup()

    def test_legacy_minute_record_and_new_five_minute_record_can_share_target(self):
        con = sqlite3.connect(self.db_path)
        con.execute("""
            CREATE TABLE predictions (
                target_open_ms INTEGER PRIMARY KEY,
                created_ms INTEGER NOT NULL,
                direction TEXT NOT NULL,
                score REAL,
                outcome TEXT,
                target_open REAL,
                target_close REAL,
                settled_ms INTEGER
            )
        """)
        con.execute("""
            INSERT INTO predictions (
                target_open_ms, created_ms, direction, score, outcome,
                target_open, target_close, settled_ms
            ) VALUES (300000, 1, 'UP', 0.1, 'correct', 100.0, 101.0, 2)
        """)
        con.commit()
        con.close()

        migrated = bot.database()
        try:
            columns = list(migrated.execute("PRAGMA table_info(predictions)"))
            primary_key = [row[1] for row in columns if row[5]]
            self.assertEqual(primary_key, ["prediction_id"])
            legacy = migrated.execute(
                "SELECT direction, outcome, timeframe FROM predictions "
                "WHERE target_open_ms=300000"
            ).fetchall()
            self.assertEqual(legacy, [("UP", "correct", "1m")])
        finally:
            migrated.close()

        # A legacy 1m row at the same timestamp must not suppress a 5m alert.
        self.assertFalse(bot.prediction_exists(300000))
        bot.save_prediction(
            300000, "DOWN", -0.2,
            features={"ready": True}, report_text="5m test signal"
        )
        self.assertTrue(bot.prediction_exists(300000))

        # Settlement must update only the 5m prediction.
        bot.settle_prediction({
            "open_time": 300000,
            "open": 100.0,
            "close": 102.0,
        })

        con = bot.database()
        try:
            rows = con.execute(
                "SELECT direction, outcome, timeframe FROM predictions "
                "WHERE target_open_ms=300000 ORDER BY timeframe"
            ).fetchall()
        finally:
            con.close()

        self.assertEqual(
            rows,
            [("UP", "correct", "1m"), ("DOWN", "incorrect", "5m")]
        )

    def test_schema_migration_is_idempotent(self):
        first = bot.database()
        first.close()
        second = bot.database()
        try:
            rows = second.execute(
                "SELECT name FROM sqlite_master "
                "WHERE type='table' AND name='predictions'"
            ).fetchall()
            self.assertEqual(rows, [("predictions",)])
            unique_indexes = second.execute(
                "PRAGMA index_list(predictions)"
            ).fetchall()
            self.assertTrue(any(row[2] for row in unique_indexes))
        finally:
            second.close()


if __name__ == "__main__":
    unittest.main()
