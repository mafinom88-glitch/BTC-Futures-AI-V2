#!/usr/bin/env python3
"""Audit saved BTCUSDT 5m predictions against Binance USD-M Futures candles.

Usage:
    python audit_history.py
    python audit_history.py --db btc_futures_ai_v2.sqlite3

This evaluates candle direction only. It does not model fees, slippage, entries,
exits, or trading profitability. It never reads or exports subscriber records.
"""
import argparse
import csv
import json
import sqlite3
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

API = "https://fapi.binance.com/fapi/v1/klines"
INTERVAL_MS = 300_000


def fetch_klines(start_ms, end_ms):
    """Fetch the smallest required 5m range in Binance's 1500-row pages."""
    candles = {}
    cursor = int(start_ms)
    while cursor <= int(end_ms):
        params = urlencode({
            "symbol": "BTCUSDT",
            "interval": "5m",
            "startTime": cursor,
            "endTime": int(end_ms),
            "limit": 1500,
        })
        request = Request(API + "?" + params, headers={"User-Agent": "BTC-Futures-AI-Audit/1.0"})
        last_error = None
        for attempt in range(4):
            try:
                with urlopen(request, timeout=25) as response:
                    rows = json.loads(response.read().decode("utf-8"))
                last_error = None
                break
            except Exception as exc:
                last_error = exc
                time.sleep(1.5 * (attempt + 1))
        if last_error:
            raise RuntimeError(f"Binance candle request failed: {last_error}")
        if not rows:
            break
        for row in rows:
            candles[int(row[0])] = {
                "open": float(row[1]),
                "high": float(row[2]),
                "low": float(row[3]),
                "close": float(row[4]),
                "volume": float(row[5]),
                "close_time": int(row[6]),
            }
        next_cursor = int(rows[-1][0]) + INTERVAL_MS
        if next_cursor <= cursor:
            break
        cursor = next_cursor
        if len(rows) < 1500:
            break
        time.sleep(0.15)
    return candles


def load_predictions(db_path):
    uri = f"file:{Path(db_path).resolve()}?mode=ro"
    con = sqlite3.connect(uri, uri=True)
    try:
        columns = {row[1] for row in con.execute("PRAGMA table_info(predictions)")}
        required = {"target_open_ms", "created_ms", "direction", "score"}
        if not required.issubset(columns):
            raise RuntimeError("The predictions table is missing required columns.")
        optional = [name for name in ("outcome", "features_json", "report_text", "timeframe") if name in columns]
        select = ["target_open_ms", "created_ms", "direction", "score"] + optional
        where = " WHERE timeframe='5m'" if "timeframe" in columns else ""
        rows = con.execute(
            "SELECT " + ",".join(select) + " FROM predictions" + where + " ORDER BY target_open_ms"
        ).fetchall()
        return [dict(zip(select, row)) for row in rows]
    finally:
        con.close()


def main():
    parser = argparse.ArgumentParser(description="Audit BTC Futures AI prediction history")
    parser.add_argument("--db", default="btc_futures_ai_v2.sqlite3", help="SQLite database path")
    args = parser.parse_args()
    db_path = Path(args.db)
    if not db_path.is_file():
        raise SystemExit(f"Database not found: {db_path}")

    predictions = load_predictions(db_path)
    if not predictions:
        raise SystemExit("No prediction rows found.")

    targets = [int(row["target_open_ms"]) for row in predictions]
    now_ms = int(time.time() * 1000)
    closed_targets = [target for target in targets if target + INTERVAL_MS <= now_ms]
    print(f"Prediction records: {len(predictions)}")
    candles = {}
    if closed_targets:
        print("Fetching matching BTCUSDT USD-M Futures 5m candles from Binance...")
        candles = fetch_klines(min(closed_targets), max(closed_targets))
    else:
        print("No prediction target candle has closed yet; skipping Binance history request.")

    output_rows = []
    counts = Counter()
    feature_values = {}
    for row in predictions:
        target = int(row["target_open_ms"])
        candle = candles.get(target)
        direction = str(row["direction"]).upper()
        features = {}
        try:
            features = json.loads(row.get("features_json") or "{}")
            if not isinstance(features, dict):
                features = {}
        except (TypeError, ValueError):
            features = {}

        closed = bool(candle and target + INTERVAL_MS <= now_ms)
        actual = ""
        outcome = "pending" if not closed else "missing_candle"
        change_pct = ""
        if closed:
            actual = "UP" if candle["close"] > candle["open"] else (
                "DOWN" if candle["close"] < candle["open"] else "FLAT"
            )
            change_pct = (candle["close"] / candle["open"] - 1.0) * 100 if candle["open"] else ""
            if actual == "FLAT":
                outcome = "flat"
            elif direction == "WAIT":
                outcome = "skipped"
            else:
                outcome = "correct" if direction == actual else "incorrect"

        counts[outcome] += 1
        for key, value in features.items():
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                feature_values.setdefault(key, []).append(float(value))

        output_rows.append({
            "target_open_utc": datetime.fromtimestamp(target / 1000, timezone.utc).isoformat(),
            "created_utc": datetime.fromtimestamp(int(row["created_ms"]) / 1000, timezone.utc).isoformat(),
            "direction": direction,
            "score": row.get("score"),
            "actual_candle": actual,
            "candle_change_pct": change_pct,
            "audit_outcome": outcome,
            "binance_open": candle["open"] if closed else "",
            "binance_high": candle["high"] if closed else "",
            "binance_low": candle["low"] if closed else "",
            "binance_close": candle["close"] if closed else "",
            "features_json": json.dumps(features, ensure_ascii=False, sort_keys=True),
            "report_text": row.get("report_text") or "",
        })

    csv_path = Path("audit_joined.csv")
    fields = list(output_rows[0].keys())
    with csv_path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(output_rows)

    decided = counts["correct"] + counts["incorrect"]
    correct = counts["correct"]
    directional = Counter(row["direction"] for row in predictions)
    matched_closed = sum(counts[k] for k in ("correct", "incorrect", "flat", "skipped"))
    lines = [
        "BTC FUTURES AI V2 — HISTORICAL AUDIT",
        f"Database: {db_path}",
        f"Total prediction records: {len(predictions)}",
        f"Matched closed candles: {matched_closed}",
        f"Directional predictions evaluated: {decided}",
        f"Correct: {correct}",
        f"Incorrect: {counts['incorrect']}",
        f"Directional hit rate: {100 * correct / decided:.2f}%" if decided else "Directional hit rate: unavailable",
        f"UP predictions: {directional['UP']}",
        f"DOWN predictions: {directional['DOWN']}",
        f"WAIT predictions: {directional['WAIT']}",
        f"Flat candles: {counts['flat']}",
        f"Skipped WAIT: {counts['skipped']}",
        f"Missing Binance candles: {counts['missing_candle']}",
        f"Pending candles: {counts['pending']}",
        "",
        "Numeric feature averages (only for records where the feature was saved):",
    ]
    for key in sorted(feature_values):
        vals = feature_values[key]
        lines.append(f"{key}: {sum(vals) / len(vals):.6g} (n={len(vals)})")
    lines += [
        "",
        "Interpretation: directional hit rate is candle-color accuracy only.",
        "It is not trading profitability, calibrated probability, or proof of predictive edge.",
        "Use a larger out-of-sample period and account for fees, spread, slippage, and execution.",
    ]
    summary = "\n".join(lines) + "\n"
    Path("audit_summary.txt").write_text(summary, encoding="utf-8")
    print(summary)
    print(f"Detailed rows written to: {csv_path.resolve()}")
    print(f"Summary written to: {Path('audit_summary.txt').resolve()}")


if __name__ == "__main__":
    main()
