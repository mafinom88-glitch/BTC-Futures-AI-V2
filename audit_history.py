#!/usr/bin/env python3
"""Audit saved BTCUSDT 5m predictions against Binance USD-M Futures candles.

Usage:
    python audit_history.py
    python audit_history.py --db btc_futures_ai_v2.sqlite3

This audits candle direction and a hypothetical ATR-based paper execution model.
It never places orders and never reads or exports subscriber records.
"""
import argparse
import csv
import json
import math
import sqlite3
import statistics
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from backtest_scalping import metrics, simulate_trade

API = "https://fapi.binance.com/fapi/v1/klines"
INTERVAL_MS = 300_000


def prediction_timing(created_ms, target_open_ms):
    """Return whether a prediction was saved before target open and its lead time."""
    lead_seconds = (int(target_open_ms) - int(created_ms)) / 1000.0
    return lead_seconds > 0, lead_seconds


def paper_entry_available(target_open_ms, busy_until_ms):
    """A single-position paper account may enter at or after the prior exit time."""
    return int(target_open_ms) >= int(busy_until_ms)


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
        if "timeframe" not in columns:
            raise RuntimeError(
                "The predictions table has no timeframe column; refusing to treat "
                "legacy records as 5m. Start bot.py once to apply the database migration, "
                "then rerun this audit."
            )
        optional = [name for name in ("outcome", "features_json", "report_text", "timeframe") if name in columns]
        select = ["target_open_ms", "created_ms", "direction", "score"] + optional
        where = " WHERE timeframe='5m'"
        rows = con.execute(
            "SELECT " + ",".join(select) + " FROM predictions" + where + " ORDER BY target_open_ms, created_ms"
        ).fetchall()
        return [dict(zip(select, row)) for row in rows]
    finally:
        con.close()


def format_signal_diagnostics(rows):
    """Summarize saved live-signal features against independently matched candle outcomes."""
    decided = [
        row for row in rows
        if row.get("audit_outcome") in ("correct", "incorrect")
        and str(row.get("direction", "")).upper() in ("UP", "DOWN")
    ]
    if not decided:
        return "No closed directional predictions available for diagnostics."

    def hit_rate(group):
        wins = sum(row["audit_outcome"] == "correct" for row in group)
        return wins, len(group) - wins, (100.0 * wins / len(group)) if group else None

    lines = [
        "These are candle-direction diagnostics, not profitability or calibrated probabilities.",
        f"Evaluated directional signals: {len(decided)}",
        "",
        "By predicted direction:",
    ]
    for direction in ("UP", "DOWN"):
        group = [row for row in decided if str(row["direction"]).upper() == direction]
        wins, losses, rate = hit_rate(group)
        if group:
            lines.append(f"{direction}: n={len(group)}, correct={wins}, incorrect={losses}, hit_rate={rate:.2f}%")
        else:
            lines.append(f"{direction}: n=0")

    lines += ["", "By absolute heuristic score (not a probability):"]
    bands = ((0.0, 0.10), (0.10, 0.20), (0.20, 0.30),
             (0.30, 0.40), (0.40, 0.50), (0.50, float("inf")))
    for lower, upper in bands:
        group = []
        for row in decided:
            try:
                value = abs(float(row.get("score")))
            except (TypeError, ValueError):
                continue
            if lower <= value < upper:
                group.append(row)
        label = f"{lower:.2f}-{upper:.2f}" if upper != float("inf") else "0.50+"
        if group:
            wins, losses, rate = hit_rate(group)
            lines.append(f"|score| {label}: n={len(group)}, correct={wins}, incorrect={losses}, hit_rate={rate:.2f}%")
        else:
            lines.append(f"|score| {label}: n=0")

    strong = []
    for row in decided:
        try:
            score = float(row.get("score"))
        except (TypeError, ValueError):
            continue
        if abs(score) >= 0.08:
            strong.append((row, score))
    aligned = sum(
        (str(row["direction"]).upper() == "UP" and score > 0) or
        (str(row["direction"]).upper() == "DOWN" and score < 0)
        for row, score in strong
    )
    lines += [
        "",
        "Direction/score consistency for |score| >= 0.08:",
        f"Aligned: {aligned}/{len(strong)}" if strong else "No strong-score rows.",
    ]

    decoded = []
    for row in decided:
        try:
            features = json.loads(row.get("features_json") or "{}")
            if not isinstance(features, dict):
                features = {}
        except (TypeError, ValueError):
            features = {}
        decoded.append((row, features))

    lines += ["", "Decision path (matches the resolver's 0.08 threshold):"]
    for label, predicate in (
        ("fallback (|score| < 0.08)", lambda value: value is not None and abs(value) < 0.08),
        ("composite score (|score| >= 0.08)", lambda value: value is not None and abs(value) >= 0.08),
    ):
        group = []
        for row in decided:
            try:
                value = float(row.get("score"))
            except (TypeError, ValueError):
                value = None
            if predicate(value):
                group.append(row)
        if group:
            wins, losses, rate = hit_rate(group)
            lines.append(f"{label}: n={len(group)}, correct={wins}, incorrect={losses}, hit_rate={rate:.2f}%")
        else:
            lines.append(f"{label}: n=0")

    for key, title in (("signal_basis", "Signal selection basis"),
                       ("confidence", "Descriptive confidence label")):
        categories = {}
        for row, features in decoded:
            value = features.get(key)
            if value is None or str(value).strip() == "":
                value = "not_saved"
            categories.setdefault(str(value), []).append(row)
        lines += ["", title + ":"]
        for value, group in sorted(categories.items()):
            wins, losses, rate = hit_rate(group)
            lines.append(f"{value}: n={len(group)}, correct={wins}, incorrect={losses}, hit_rate={rate:.2f}%")

    pattern_groups = {}
    no_pattern_rows = []
    for row, features in decoded:
        patterns = features.get("patterns")
        if not isinstance(patterns, (list, tuple, set)):
            continue
        names = sorted({str(value).strip() for value in patterns if str(value).strip()})
        if not names:
            no_pattern_rows.append(row)
        for name in names:
            pattern_groups.setdefault(name, []).append(row)

    if pattern_groups or no_pattern_rows:
        lines += [
            "",
            "Technical pattern hit rates (groups can overlap when a signal has multiple patterns):",
        ]
        if no_pattern_rows:
            wins, losses, rate = hit_rate(no_pattern_rows)
            lines.append(
                f"No detected pattern: n={len(no_pattern_rows)}, correct={wins}, "
                f"incorrect={losses}, hit_rate={rate:.2f}%"
            )
        for name, group in sorted(pattern_groups.items()):
            wins, losses, rate = hit_rate(group)
            lines.append(
                f"{name}: n={len(group)}, correct={wins}, incorrect={losses}, "
                f"hit_rate={rate:.2f}%"
            )

    for key, title in (("liquidity_sweep", "Liquidity-sweep events"),
                       ("breakout", "Breakout events"),
                       ("retest", "Retest events")):
        categories = {}
        for row, features in decoded:
            value = features.get(key)
            if value is None or not str(value).strip():
                continue
            categories.setdefault(str(value).strip(), []).append(row)
        if categories:
            lines += ["", title + " (observational):"]
            for value, group in sorted(categories.items()):
                wins, losses, rate = hit_rate(group)
                lines.append(
                    f"{value}: n={len(group)}, correct={wins}, incorrect={losses}, "
                    f"hit_rate={rate:.2f}%"
                )

    lines += ["", "Median saved feature values by outcome (descriptive only):"]
    feature_keys = ("trend5", "trend15", "rsi", "adx", "delta", "ofi", "obi",
                    "structure_score", "relvol", "atr_pct", "oi60", "pullback")
    for key in feature_keys:
        groups = []
        for outcome in ("correct", "incorrect"):
            values = []
            for row, features in decoded:
                value = features.get(key)
                if row.get("audit_outcome") != outcome or isinstance(value, bool):
                    continue
                try:
                    number = float(value)
                    if math.isfinite(number):
                        values.append(number)
                except (TypeError, ValueError):
                    continue
            groups.append(f"{outcome} median={statistics.median(values):.5g} (n={len(values)})"
                          if values else f"{outcome} median=n/a (n=0)")
        lines.append(f"{key}: " + " | ".join(groups))

    chronological = sorted(decided, key=lambda row: row.get("target_open_utc", ""))
    midpoint = len(chronological) // 2
    lines += ["", "Chronological split (early vs recent; not a formal out-of-sample test):"]
    for label, group in (("early_half", chronological[:midpoint]),
                         ("recent_half", chronological[midpoint:])):
        if group:
            wins, losses, rate = hit_rate(group)
            lines.append(f"{label}: n={len(group)}, correct={wins}, incorrect={losses}, hit_rate={rate:.2f}%")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description="Audit BTC Futures AI prediction history")
    parser.add_argument("--db", default="btc_futures_ai_v2.sqlite3", help="SQLite database path")
    parser.add_argument("--fee-bps", type=float, default=5.0, help="Paper fee per side in bps")
    parser.add_argument("--slippage-bps", type=float, default=1.0, help="Paper slippage per side in bps")
    parser.add_argument("--stop-atr", type=float, default=0.8, help="Paper stop distance in ATR")
    parser.add_argument("--target-atr", type=float, default=1.2, help="Paper target distance in ATR")
    parser.add_argument("--max-hold", type=int, default=3, help="Maximum paper holding candles (1-3)")
    args = parser.parse_args()
    if not 1 <= args.max_hold <= 3:
        raise SystemExit("--max-hold must be between 1 and 3.")
    if not 0 <= args.fee_bps <= 100 or not 0 <= args.slippage_bps <= 100:
        raise SystemExit("Fee and slippage must be between 0 and 100 bps per side.")
    if args.stop_atr <= 0 or args.target_atr <= 0:
        raise SystemExit("ATR stop and target multipliers must be positive.")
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
        end_needed = max(closed_targets) + (args.max_hold - 1) * INTERVAL_MS
        candles = fetch_klines(min(closed_targets), min(end_needed, now_ms))
    else:
        print("No prediction target candle has closed yet; skipping Binance history request.")

    output_rows = []
    counts = Counter()
    feature_values = {}
    paper_trades = []
    paper_busy_until_ms = 0
    timing_counts = Counter()
    for row in predictions:
        target = int(row["target_open_ms"])
        created_ms = int(row["created_ms"])
        timely, lead_seconds = prediction_timing(created_ms, target)
        timing_counts["timely" if timely else "late_or_at_open"] += 1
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
        paper_trade_net_bps = ""
        paper_exit_reason = ""
        paper_hold_bars = ""
        paper_status = "pending"
        if closed:
            actual = "UP" if candle["close"] > candle["open"] else (
                "DOWN" if candle["close"] < candle["open"] else "FLAT"
            )
            change_pct = (candle["close"] / candle["open"] - 1.0) * 100 if candle["open"] else ""
            if not timely:
                # A signal saved at or after its target candle opened cannot be
                # treated as a genuine pre-open prediction.
                outcome = "late_prediction"
            elif actual == "FLAT":
                outcome = "flat"
            elif direction == "WAIT":
                outcome = "skipped"
            else:
                outcome = "correct" if direction == actual else "incorrect"

            if not timely:
                paper_status = "late_prediction_excluded"
            elif target + args.max_hold * INTERVAL_MS <= now_ms:
                future = [candles.get(target + i * INTERVAL_MS) for i in range(args.max_hold)]
                if all(bar and bar["close_time"] <= now_ms for bar in future):
                    try:
                        price = float(features.get("price") or 0.0)
                        atr_pct = float(features.get("atr_pct") or 0.0)
                        atr_abs = price * atr_pct / 100.0 if price > 0 and atr_pct > 0 else 0.0
                        direction_sign = 1 if direction == "UP" else (-1 if direction == "DOWN" else 0)
                        if direction_sign and atr_abs > 0 and features.get("ready") is not False:
                            if not paper_entry_available(target, paper_busy_until_ms):
                                paper_status = "overlap_skipped"
                            else:
                                trade = simulate_trade(
                                    direction_sign, future[0], future, atr_abs,
                                    fee_bps=args.fee_bps, slippage_bps=args.slippage_bps,
                                    stop_atr=args.stop_atr, target_atr=args.target_atr,
                                    max_hold=args.max_hold,
                                )
                                if trade:
                                    paper_trade_net_bps = trade["net_return"] * 10_000
                                    paper_exit_reason = trade["exit_reason"]
                                    paper_hold_bars = trade["hold_bars"]
                                    paper_status = "evaluated"
                                    paper_busy_until_ms = target + trade["hold_bars"] * INTERVAL_MS
                                    paper_trades.append({
                                        "net_return": trade["net_return"],
                                        "exit_reason": trade["exit_reason"],
                                    })
                                else:
                                    paper_status = "not_evaluable"
                        else:
                            paper_status = "missing_atr_or_direction"
                    except (TypeError, ValueError):
                        paper_status = "invalid_features"
                else:
                    paper_status = "future_candles_missing"
            else:
                paper_status = "holding_window_pending"

        counts[outcome] += 1
        for key, value in features.items():
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                feature_values.setdefault(key, []).append(float(value))

        output_rows.append({
            "target_open_utc": datetime.fromtimestamp(target / 1000, timezone.utc).isoformat(),
            "created_utc": datetime.fromtimestamp(created_ms / 1000, timezone.utc).isoformat(),
            "prediction_timing": "timely" if timely else "late_or_at_open",
            "prediction_lead_seconds": lead_seconds,
            "direction": direction,
            "score": row.get("score"),
            "actual_candle": actual,
            "candle_change_pct": change_pct,
            "audit_outcome": outcome,
            "binance_open": candle["open"] if closed else "",
            "binance_high": candle["high"] if closed else "",
            "binance_low": candle["low"] if closed else "",
            "binance_close": candle["close"] if closed else "",
            "paper_trade_status": paper_status,
            "paper_trade_net_bps": paper_trade_net_bps,
            "paper_exit_reason": paper_exit_reason,
            "paper_hold_bars": paper_hold_bars,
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
        f"Timely predictions (created before target open): {timing_counts['timely']}",
        f"Late/at-open predictions excluded from hit rate: {timing_counts['late_or_at_open']}",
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
    paper_summary = metrics(paper_trades)
    lines += [
        "",
        "SIGNAL DIAGNOSTICS:",
        format_signal_diagnostics(output_rows),
    ]
    lines += [
        "",
        "PAPER EXECUTION MODEL (hypothetical; not real fills):",
        f"Paper trades evaluated (non-overlapping): {paper_summary['trades']}",
        f"Paper entries skipped due to overlap: {sum(row['paper_trade_status'] == 'overlap_skipped' for row in output_rows)}",
        f"Late predictions excluded from paper execution: {sum(row['paper_trade_status'] == 'late_prediction_excluded' for row in output_rows)}",
        f"Fee/side: {args.fee_bps:.2f} bps | slippage/side: {args.slippage_bps:.2f} bps",
        f"Stop: {args.stop_atr:.2f} ATR | target: {args.target_atr:.2f} ATR | max hold: {args.max_hold} candles",
        f"Paper win rate: {paper_summary['win_rate_pct']:.2f}%" if paper_summary["win_rate_pct"] is not None else "Paper win rate: unavailable",
        f"Paper expectancy: {paper_summary['expectancy_bps']:.2f} bps/trade" if paper_summary["expectancy_bps"] is not None else "Paper expectancy: unavailable",
        f"Paper profit factor: {paper_summary['profit_factor']}",
        f"Paper max drawdown: {paper_summary['max_drawdown_pct']:.2f}%",
        f"Paper compounded return: {paper_summary['net_return_pct']:.2f}%",
        "This paper model uses candle OHLC and fixed cost assumptions; it is not evidence of live execution quality.",
    ]
    summary = "\n".join(lines) + "\n"
    Path("audit_summary.txt").write_text(summary, encoding="utf-8")
    print(summary)
    print(f"Detailed rows written to: {csv_path.resolve()}")
    print(f"Summary written to: {Path('audit_summary.txt').resolve()}")


if __name__ == "__main__":
    main()
