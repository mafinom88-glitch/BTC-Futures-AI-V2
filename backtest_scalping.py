#!/usr/bin/env python3
"""Research-only BTCUSDT USD-M 5m scalping backtest.

Signal timestamp: five seconds before the target 5m candle opens.
Only 1m candles completed by target_open-60s are used to build the current
partial 5m candle (the final minute is excluded). Entry is at target open.
This is deliberately conservative and avoids using the target candle itself.

The script compares fixed, interpretable rules; it does not optimize parameters.
All entries/exits are taker-like by default. Funding is not modeled because
the maximum holding period is short; inspect actual funding if extending it.
"""
import argparse
import bisect
import csv
import hashlib
import io
import json
import math
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

API = "https://fapi.binance.com/fapi/v1/klines"
ARCHIVE_BASE = "https://data.binance.vision/data/futures/um"
MINUTE_MS = 60_000
FIVE_MS = 300_000
DATA_SOURCE = "Binance USD-M REST klines"


def fetch_1m(start_ms, end_ms, pause=0.12):
    rows_by_time = {}
    cursor = int(start_ms)
    while cursor <= int(end_ms):
        params = urlencode({
            "symbol": "BTCUSDT", "interval": "1m",
            "startTime": cursor, "endTime": int(end_ms), "limit": 1500,
        })
        req = Request(API + "?" + params, headers={"User-Agent": "BTC-Futures-AI-Research/1.0"})
        last_error = None
        rows = []
        for attempt in range(5):
            try:
                with urlopen(req, timeout=30) as response:
                    rows = json.loads(response.read().decode("utf-8"))
                last_error = None
                break
            except HTTPError as exc:
                if exc.code == 451:
                    raise
                last_error = exc
                time.sleep(1.0 + attempt * 1.5)
            except Exception as exc:
                last_error = exc
                time.sleep(1.0 + attempt * 1.5)
        if last_error:
            raise RuntimeError(f"Binance 1m kline download failed: {last_error}")
        if not rows:
            break
        for row in rows:
            ts = int(row[0])
            rows_by_time[ts] = {
                "t": ts, "open": float(row[1]), "high": float(row[2]),
                "low": float(row[3]), "close": float(row[4]),
                "volume": float(row[5]),
            }
        next_cursor = int(rows[-1][0]) + MINUTE_MS
        if next_cursor <= cursor:
            raise RuntimeError("Binance pagination did not advance.")
        cursor = next_cursor
        if len(rows) < 1500:
            break
        time.sleep(pause)
    return [rows_by_time[k] for k in sorted(rows_by_time)]


def _download_archive(url):
    last_error = None
    for attempt in range(4):
        try:
            request = Request(url, headers={"User-Agent": "BTC-Futures-AI-Research/1.0"})
            with urlopen(request, timeout=45) as response:
                return response.read()
        except HTTPError as exc:
            if exc.code == 404:
                return None
            last_error = exc
            time.sleep(1.0 + attempt)
        except Exception as exc:
            last_error = exc
            time.sleep(1.0 + attempt)
    if last_error:
        raise RuntimeError(f"Binance public archive download failed for {url}: {last_error}")
    return None


def _read_archive_rows(url, start_ms, end_ms):
    blob = _download_archive(url)
    if blob is None:
        print(f"Archive file not published; skipping: {url}")
        return []

    checksum_blob = _download_archive(url + ".CHECKSUM")
    if not checksum_blob:
        raise RuntimeError(f"Missing SHA-256 checksum for Binance archive: {url}")
    checksum_fields = checksum_blob.decode("utf-8", errors="replace").split()
    expected = checksum_fields[0].lower() if checksum_fields else ""
    if len(expected) != 64 or any(char not in "0123456789abcdef" for char in expected):
        raise RuntimeError(f"Invalid SHA-256 checksum format for Binance archive: {url}")
    actual = hashlib.sha256(blob).hexdigest().lower()
    if expected != actual:
        raise RuntimeError(f"SHA-256 mismatch for Binance archive: {url}")

    rows_by_time = {}
    with zipfile.ZipFile(io.BytesIO(blob)) as archive:
        csv_names = [name for name in archive.namelist() if name.lower().endswith(".csv")]
        if not csv_names:
            raise RuntimeError(f"No CSV file inside archive: {url}")
        with archive.open(csv_names[0]) as raw:
            text_stream = io.TextIOWrapper(raw, encoding="utf-8", newline="")
            for row in csv.reader(text_stream):
                if len(row) < 6:
                    continue
                try:
                    ts = int(row[0])
                    if ts < start_ms or ts > end_ms:
                        continue
                    rows_by_time[ts] = {
                        "t": ts, "open": float(row[1]), "high": float(row[2]),
                        "low": float(row[3]), "close": float(row[4]),
                        "volume": float(row[5]),
                    }
                except (ValueError, TypeError):
                    # Some archive variants include a CSV header.
                    continue
    return [rows_by_time[k] for k in sorted(rows_by_time)]


def fetch_1m_archive(start_ms, end_ms):
    """Download official Binance USD-M monthly/daily archives and verify SHA-256."""
    global DATA_SOURCE
    start_date = datetime.fromtimestamp(start_ms / 1000, timezone.utc).date()
    end_date = datetime.fromtimestamp(end_ms / 1000, timezone.utc).date()
    today = datetime.now(timezone.utc).date()
    # Binance publishes daily archives on the following day; do not request today's file.
    archive_end_date = min(end_date, today - timedelta(days=1))
    if archive_end_date < start_date:
        raise RuntimeError("No completed Binance archive day exists in the selected range.")

    tasks = []
    month_cursor = date(start_date.year, start_date.month, 1)
    current_month = date(today.year, today.month, 1)
    while month_cursor <= date(archive_end_date.year, archive_end_date.month, 1):
        if month_cursor < current_month:
            ym = month_cursor.strftime("%Y-%m")
            name = f"BTCUSDT-1m-{ym}.zip"
            url = f"{ARCHIVE_BASE}/monthly/klines/BTCUSDT/1m/{name}"
            tasks.append(url)
        else:
            day = max(start_date, month_cursor)
            month_end_day = (date(month_cursor.year + (month_cursor.month == 12),
                                  1 if month_cursor.month == 12 else month_cursor.month + 1, 1)
                             - timedelta(days=1))
            last_day = min(archive_end_date, month_end_day)
            while day <= last_day:
                day_text = day.isoformat()
                name = f"BTCUSDT-1m-{day_text}.zip"
                url = f"{ARCHIVE_BASE}/daily/klines/BTCUSDT/1m/{name}"
                tasks.append(url)
                day += timedelta(days=1)
        if month_cursor.month == 12:
            month_cursor = date(month_cursor.year + 1, 1, 1)
        else:
            month_cursor = date(month_cursor.year, month_cursor.month + 1, 1)

    collected = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = [pool.submit(_read_archive_rows, url, start_ms, end_ms) for url in tasks]
        for future in futures:
            for row in future.result():
                collected[row["t"]] = row
    rows = [collected[k] for k in sorted(collected)]
    if len(rows) < 1000:
        raise RuntimeError(f"Insufficient rows from Binance public archive: {len(rows)}")
    DATA_SOURCE = "Binance official data.binance.vision USD-M archive (SHA-256 checked)"
    return rows


def aggregate_5m(minute_rows):
    grouped = {}
    for row in minute_rows:
        bucket = row["t"] // FIVE_MS * FIVE_MS
        grouped.setdefault(bucket, []).append(row)
    bars = []
    for ts, group in sorted(grouped.items()):
        group.sort(key=lambda x: x["t"])
        if len(group) != 5 or any(group[i]["t"] != ts + i * MINUTE_MS for i in range(5)):
            continue
        bars.append({
            "t": ts, "open": group[0]["open"],
            "high": max(x["high"] for x in group),
            "low": min(x["low"] for x in group),
            "close": group[-1]["close"],
            "volume": sum(x["volume"] for x in group),
        })
    return bars


def partial_5m_before_close(minute_map, target_open):
    """Use the first four closed 1m bars of the immediately prior 5m candle."""
    start = int(target_open) - FIVE_MS
    group = [minute_map.get(start + i * MINUTE_MS) for i in range(4)]
    if any(x is None for x in group):
        return None
    return {
        "t": start, "open": group[0]["open"],
        "high": max(x["high"] for x in group),
        "low": min(x["low"] for x in group),
        "close": group[-1]["close"],
        "volume": sum(x["volume"] for x in group),
    }


def ema(values, period):
    if len(values) < period:
        return None
    alpha = 2.0 / (period + 1.0)
    result = float(values[0])
    for value in values[1:]:
        result = alpha * float(value) + (1.0 - alpha) * result
    return result


def rsi(values, period=14):
    if len(values) <= period:
        return None
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    sample = changes[-period:]
    gains = sum(max(x, 0.0) for x in sample) / period
    losses = sum(max(-x, 0.0) for x in sample) / period
    if losses == 0:
        return 100.0 if gains else 50.0
    return 100.0 - 100.0 / (1.0 + gains / losses)


def atr(bars, period=14):
    if len(bars) <= period:
        return None
    tr = []
    for i in range(1, len(bars)):
        cur, prev = bars[i], bars[i - 1]
        tr.append(max(cur["high"] - cur["low"],
                      abs(cur["high"] - prev["close"]),
                      abs(cur["low"] - prev["close"])))
    return sum(tr[-period:]) / period if len(tr) >= period else None


def aggregate_closed_15m(bars):
    grouped = {}
    for bar in bars:
        bucket = bar["t"] // 900_000 * 900_000
        grouped.setdefault(bucket, []).append(bar)
    out = []
    for ts, group in sorted(grouped.items()):
        group.sort(key=lambda x: x["t"])
        if len(group) != 3 or any(group[i]["t"] != ts + i * FIVE_MS for i in range(3)):
            continue
        out.append({
            "t": ts, "open": group[0]["open"],
            "high": max(x["high"] for x in group),
            "low": min(x["low"] for x in group),
            "close": group[-1]["close"],
            "volume": sum(x["volume"] for x in group),
        })
    return out


def compute_signal(strategy, history, partial, history15):
    """Return -1/0/+1. history contains only fully closed 5m candles."""
    if len(history) < 60 or partial is None or len(history15) < 55:
        return 0
    bars = history[-150:] + [partial]
    closes = [x["close"] for x in bars]
    price = partial["close"]
    e9, e21 = ema(closes, 9), ema(closes, 21)
    c15 = [x["close"] for x in history15[-120:]]
    e20_15, e50_15 = ema(c15, 20), ema(c15, 50)
    if None in (e9, e21, e20_15, e50_15):
        return 0
    trend5 = 1 if e9 > e21 else (-1 if e9 < e21 else 0)
    trend15 = 1 if e20_15 > e50_15 else (-1 if e20_15 < e50_15 else 0)
    rsi14 = rsi(closes, 14)
    atr14 = atr(bars, 14)
    if rsi14 is None or atr14 is None or atr14 <= 0:
        return 0

    if strategy == "trend_pullback":
        if trend5 > 0 and trend15 > 0 and partial["low"] <= e21 * 1.0015 and price >= e9 and price >= partial["open"]:
            return 1
        if trend5 < 0 and trend15 < 0 and partial["high"] >= e21 * 0.9985 and price <= e9 and price <= partial["open"]:
            return -1
        return 0

    if strategy == "breakout_momentum":
        prior = history[-20:]
        if len(prior) < 20:
            return 0
        prior_high = max(x["high"] for x in prior[-12:])
        prior_low = min(x["low"] for x in prior[-12:])
        avg_volume = sum(x["volume"] for x in prior[-20:]) / 20.0
        partial_relvol = partial["volume"] * 1.25 / avg_volume if avg_volume else 0.0
        if trend15 > 0 and price > prior_high and partial_relvol >= 1.10:
            return 1
        if trend15 < 0 and price < prior_low and partial_relvol >= 1.10:
            return -1
        return 0

    if strategy == "range_reversion":
        separation = abs(e20_15 / e50_15 - 1.0) if e50_15 else 1.0
        if separation > 0.0015:
            return 0
        if rsi14 <= 27 and price < e21:
            return 1
        if rsi14 >= 73 and price > e21:
            return -1
        return 0

    raise ValueError(f"Unknown strategy: {strategy}")


def simulate_trade(direction, entry_bar, future_bars, atr_value,
                   fee_bps=5.0, slippage_bps=1.0,
                   stop_atr=0.8, target_atr=1.2, max_hold=3):
    """Conservative OHLC execution: if stop and target both hit, stop wins."""
    slip = slippage_bps / 10_000.0
    fee = fee_bps / 10_000.0
    raw_entry = entry_bar["open"]
    entry = raw_entry * (1.0 + slip if direction > 0 else 1.0 - slip)
    stop_dist = max(atr_value * stop_atr, entry * 0.0002)
    target_dist = max(atr_value * target_atr, entry * 0.0002)
    stop = entry - direction * stop_dist
    target = entry + direction * target_dist
    exit_price = None
    exit_index = None
    exit_reason = "time"
    for offset, bar in enumerate(future_bars[:max_hold]):
        # Gap handling is adverse for stops and conservative for targets.
        if direction > 0:
            if bar["open"] <= stop:
                exit_price, exit_reason = bar["open"], "stop_gap"
            elif bar["open"] >= target:
                exit_price, exit_reason = target, "target_gap"
            elif bar["low"] <= stop and bar["high"] >= target:
                exit_price, exit_reason = stop, "both_hit_stop_first"
            elif bar["low"] <= stop:
                exit_price, exit_reason = stop, "stop"
            elif bar["high"] >= target:
                exit_price, exit_reason = target, "target"
        else:
            if bar["open"] >= stop:
                exit_price, exit_reason = bar["open"], "stop_gap"
            elif bar["open"] <= target:
                exit_price, exit_reason = target, "target_gap"
            elif bar["high"] >= stop and bar["low"] <= target:
                exit_price, exit_reason = stop, "both_hit_stop_first"
            elif bar["high"] >= stop:
                exit_price, exit_reason = stop, "stop"
            elif bar["low"] <= target:
                exit_price, exit_reason = target, "target"
        if exit_price is not None:
            exit_index = offset
            break
        if offset == min(max_hold, len(future_bars)) - 1:
            exit_price = bar["close"]
            exit_index = offset
    if exit_price is None:
        return None
    exit_exec = exit_price * (1.0 - slip if direction > 0 else 1.0 + slip)
    gross = direction * (exit_exec / entry - 1.0)
    net = gross - fee - fee
    return {
        "entry": entry, "exit": exit_exec, "gross_return": gross,
        "net_return": net, "exit_reason": exit_reason,
        "hold_bars": exit_index + 1,
    }


def run_strategy(strategy, bars, minute_rows, fee_bps, slippage_bps):
    minute_map = {x["t"]: x for x in minute_rows}
    history15_all = aggregate_closed_15m(bars)
    history15_times = [x["t"] for x in history15_all]
    trades = []
    next_free_index = 0
    for target_i in range(61, len(bars) - 3):
        if target_i < next_free_index:
            continue
        target_open = bars[target_i]["t"]
        # At target_open-5s, only the first four 1m bars of the prior 5m
        # interval are guaranteed complete. Exclude its final minute.
        partial = partial_5m_before_close(minute_map, target_open)
        history_start = max(0, target_i - 151)
        history = bars[history_start:target_i - 1]
        if partial is None or not history or history[-1]["t"] != partial["t"] - FIVE_MS:
            continue
        # Never calculate indicators across missing 5m candles.
        if any(history[j]["t"] - history[j - 1]["t"] != FIVE_MS
               for j in range(1, len(history))):
            continue
        cutoff_15m = target_open - FIVE_MS - 900_000
        history15_end = bisect.bisect_right(history15_times, cutoff_15m)
        history15 = history15_all[max(0, history15_end - 120):history15_end]
        direction = compute_signal(strategy, history, partial, history15)
        if direction == 0:
            continue
        av = atr(history[-80:] + [partial], 14) if partial else None
        if av is None or av <= 0:
            continue
        future = bars[target_i:target_i + 3]
        result = simulate_trade(direction, bars[target_i], future, av,
                                fee_bps=fee_bps, slippage_bps=slippage_bps)
        if result is None:
            continue
        trades.append({
            "index": target_i, "time_utc": datetime.fromtimestamp(target_open / 1000, timezone.utc).isoformat(),
            "direction": "LONG" if direction > 0 else "SHORT",
            "entry": result["entry"], "exit": result["exit"],
            "gross_bps": result["gross_return"] * 10_000,
            "net_bps": result["net_return"] * 10_000,
            "net_return": result["net_return"],
            "hold_bars": result["hold_bars"], "exit_reason": result["exit_reason"],
        })
        next_free_index = target_i + result["hold_bars"]
    return trades


def metrics(trades):
    if not trades:
        return {"trades": 0, "win_rate_pct": None, "net_return_pct": 0.0,
                "expectancy_bps": None, "profit_factor": None, "max_drawdown_pct": 0.0}
    returns = [x["net_return"] for x in trades]
    wins = [x for x in returns if x > 0]
    losses = [x for x in returns if x < 0]
    equity = peak = 1.0
    max_dd = 0.0
    for value in returns:
        equity *= 1.0 + value
        peak = max(peak, equity)
        if peak:
            max_dd = max(max_dd, (peak - equity) / peak)
    gross_profit = sum(wins)
    gross_loss = abs(sum(losses))
    return {
        "trades": len(trades),
        "win_rate_pct": 100.0 * len(wins) / len(trades),
        "net_return_pct": (math.prod(1.0 + x for x in returns) - 1.0) * 100.0,
        "expectancy_bps": sum(returns) / len(returns) * 10_000,
        "profit_factor": gross_profit / gross_loss if gross_loss else ("inf" if gross_profit else None),
        "max_drawdown_pct": max_dd * 100.0,
        "avg_win_bps": sum(wins) / len(wins) * 10_000 if wins else None,
        "avg_loss_bps": sum(losses) / len(losses) * 10_000 if losses else None,
    }


def fee_sensitivity_metrics(trades, fee_levels_bps=(0.0, 5.0, 10.0)):
    """Recalculate net metrics at alternative fees while preserving simulated fills.

    Each trade's gross_bps already includes the slippage-adjusted entry and exit.
    This isolates fee sensitivity; it does not re-simulate fills or slippage.
    """
    results = {}
    for fee_bps in sorted({float(value) for value in fee_levels_bps}):
        if not math.isfinite(fee_bps) or fee_bps < 0 or fee_bps > 100:
            raise ValueError("Fee sensitivity values must be finite and between 0 and 100 bps.")
        adjusted = [
            {
                "net_return": (float(row["gross_bps"]) - 2.0 * fee_bps) / 10_000.0
            }
            for row in trades
        ]
        results[f"{fee_bps:g}"] = metrics(adjusted)
    return results


def split_metrics(trades, n_bars):
    cuts = (int(n_bars * 0.60), int(n_bars * 0.80))
    sections = {
        "train": [x for x in trades if x["index"] < cuts[0]],
        "validation": [x for x in trades if cuts[0] <= x["index"] < cuts[1]],
        "test_oos": [x for x in trades if x["index"] >= cuts[1]],
    }
    return {name: metrics(rows) for name, rows in sections.items()}

def walk_forward_metrics(trades, n_bars, initial_train_fraction=0.50, test_fraction=0.10):
    """Expanding-window evaluation with untouched, sequential test windows."""
    first_test = max(1, int(n_bars * initial_train_fraction))
    step = max(1, int(n_bars * test_fraction))
    folds = []
    fold = 1
    start = first_test
    while start < n_bars:
        end = min(n_bars, start + step)
        if end - start < step * 0.5:
            break
        train_rows = [x for x in trades if x["index"] < start]
        test_rows = [x for x in trades if start <= x["index"] < end]
        folds.append({
            "fold": fold, "train_end_index_exclusive": start,
            "test_start_index": start, "test_end_index_exclusive": end,
            "train": metrics(train_rows), "test_oos": metrics(test_rows),
        })
        fold += 1
        start = end
    return folds


def main():
    parser = argparse.ArgumentParser(description="BTCUSDT 5m scalping research backtest (no live orders)")
    parser.add_argument("--days", type=int, default=90, help="History days (default: 90)")
    parser.add_argument("--fee-bps", type=float, default=5.0, help="Fee per side in bps; default 5 = 0.05%%")
    parser.add_argument("--slippage-bps", type=float, default=1.0, help="Slippage per side in bps")
    parser.add_argument("--out", default="backtest_results", help="Output directory")
    args = parser.parse_args()
    if not 30 <= args.days <= 200:
        raise SystemExit("--days must be between 30 and 200.")
    if not 0 <= args.fee_bps <= 100 or not 0 <= args.slippage_bps <= 100:
        raise SystemExit("Fee and slippage must be between 0 and 100 bps per side.")
    end_ms = int(time.time() * 1000) // MINUTE_MS * MINUTE_MS - MINUTE_MS
    start_ms = end_ms - args.days * 86_400_000
    print(f"Downloading {args.days} days of BTCUSDT USD-M 1m candles...")
    try:
        minute_rows = fetch_1m(start_ms, end_ms)
    except Exception as exc:
        print(f"REST history unavailable ({exc}); switching to Binance public archives...")
        minute_rows = fetch_1m_archive(start_ms, end_ms)
    bars = aggregate_5m(minute_rows)
    if len(bars) < 1000:
        raise SystemExit(f"Not enough contiguous 5m history: {len(bars)} bars.")
    outdir = Path(args.out)
    outdir.mkdir(parents=True, exist_ok=True)
    missing_5m = sum(max(0, (bars[i]["t"] - bars[i - 1]["t"]) // FIVE_MS - 1)
                     for i in range(1, len(bars)))
    expected_5m = (bars[-1]["t"] - bars[0]["t"]) // FIVE_MS + 1
    coverage_pct = 100.0 * len(bars) / expected_5m if expected_5m else 0.0
    report = {
        "symbol": "BTCUSDT", "market": "Binance USD-M perpetual",
        "data_source": DATA_SOURCE,
        "missing_5m_intervals": missing_5m,
        "five_minute_coverage_pct": coverage_pct,
        "signal_timing": "5 seconds before target 5m open; last 1m candle excluded",
        "entry": "target 5m open with adverse slippage",
        "exit": "0.8 ATR stop / 1.2 ATR target / max 3 bars; stop wins same-bar collision",
        "fee_bps_per_side": args.fee_bps, "slippage_bps_per_side": args.slippage_bps,
        "funding": "not modeled; max holding period is 15 minutes",
        "data_start_utc": datetime.fromtimestamp(bars[0]["t"] / 1000, timezone.utc).isoformat(),
        "data_end_utc": datetime.fromtimestamp(bars[-1]["t"] / 1000, timezone.utc).isoformat(),
        "bars_5m": len(bars), "strategies": {},
    }
    all_rows = []
    for strategy in ("trend_pullback", "breakout_momentum", "range_reversion"):
        trades = run_strategy(strategy, bars, minute_rows, args.fee_bps, args.slippage_bps)
        oos_cut = int(len(bars) * 0.80)
        test_oos_trades = [row for row in trades if row["index"] >= oos_cut]
        fee_levels = (0.0, args.fee_bps, 10.0)
        report["strategies"][strategy] = {
            "all": metrics(trades),
            "chronological_splits": split_metrics(trades, len(bars)),
            "walk_forward_expanding": walk_forward_metrics(trades, len(bars)),
            "fee_sensitivity_test_oos": fee_sensitivity_metrics(test_oos_trades, fee_levels),
        }
        for row in trades:
            row["strategy"] = strategy
            all_rows.append(row)
    fields = ["strategy", "time_utc", "direction", "entry", "exit", "gross_bps",
              "net_bps", "net_return", "hold_bars", "exit_reason", "index"]
    with (outdir / "trades.csv").open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(all_rows)
    report["warning"] = (
        "Research only. Candle data cannot reconstruct historical order-book/aggTrade signals. "
        "No leverage/liquidation model; no funding; no guarantee of live fills. "
        "The test_oos segment is chronological and was not used to tune these fixed rules."
    )
    (outdir / "summary.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    lines = [
        "BTCUSDT USD-M 5m SCALPING BACKTEST",
        f"Bars: {len(bars)} | from {report['data_start_utc']} to {report['data_end_utc']}",
        f"Fee/side: {args.fee_bps:.2f} bps | slippage/side: {args.slippage_bps:.2f} bps",
        "Execution: entry next target open; 0.8 ATR stop / 1.2 ATR target / max 3 bars.",
        "Same-candle stop and target collision: stop assumed first.",
        "Signal data: closed 5m history + first four completed 1m bars of the forming candle.",
        "",
    ]
    for name, result in report["strategies"].items():
        lines.append(f"[{name}]")
        for split, values in result["chronological_splits"].items():
            lines.append(f" {split}: {json.dumps(values, ensure_ascii=False)}")
        for fold in result["walk_forward_expanding"]:
            lines.append(f" walk-forward fold {fold['fold']} test: {json.dumps(fold['test_oos'], ensure_ascii=False)}")
        lines.append(" Fee sensitivity on test_oos (simulated slippage unchanged; gross_bps includes slippage):")
        for fee_bps, values in result["fee_sensitivity_test_oos"].items():
            expectancy = (
                f"{values['expectancy_bps']:.2f} bps"
                if values["expectancy_bps"] is not None else "n/a"
            )
            lines.append(
                f"  fee {fee_bps} bps/side: expectancy={expectancy}, "
                f"profit_factor={values['profit_factor']}, net_return={values['net_return_pct']:.2f}%"
            )
    lines += ["", report["warning"], "No strategy should be considered validated unless test_oos expectancy is positive after costs and robust across more periods."]
    (outdir / "summary.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    print(f"\nSaved: {outdir / 'summary.txt'}")
    print(f"Saved: {outdir / 'summary.json'}")
    print(f"Saved: {outdir / 'trades.csv'}")


if __name__ == "__main__":
    main()
