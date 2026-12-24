#!/usr/bin/env python3
# BTC Futures AI V2 — Telegram signal bot for Android / Termux.
# Public Binance USD-M Futures market data only. No order execution and no API key.
#
# IMPORTANT:
# - The displayed directional score is a heuristic indicator, NOT a calibrated probability.
# - The liquidation stream is a partial snapshot (largest liquidation per symbol per 1s).
# - Open Interest is sampled from REST at intervals; short-window changes are locally estimated.
# - Local order book uses the official snapshot + diff-depth synchronization procedure.
# - Paper testing only. Never treat these signals as guaranteed.

import asyncio
import json
import logging
import math
import os
import random
import sqlite3
import time
from collections import deque
from datetime import datetime, timezone

import aiohttp

from signal_engine import candle_fallback, completed_candles, next_preclose_target, resolve_direction
from stats_report import format_prediction_stats
from technical_analysis import analyze_market_structure
from auto_diagnostics import run_diagnostics

# Read simple KEY=VALUE .env file without an additional dependency.
def load_env_file(path=".env"):
    if not os.path.exists(path):
        return
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))

load_env_file()

TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
SYMBOL = os.getenv("SYMBOL", "BTCUSDT").upper()
REST_BASE = "https://fapi.binance.com"
PUBLIC_WS = "wss://fstream.binance.com/public/stream"
MARKET_WS = "wss://fstream.binance.com/market/stream"
ALERT_BEFORE_CLOSE = max(1, min(15, int(os.getenv("ALERT_BEFORE_CLOSE_SECONDS", "5"))))
DB_PATH = os.getenv("DB_PATH", "btc_futures_ai_v2.sqlite3")
RUNTIME_HEALTH_PATH = os.getenv("RUNTIME_HEALTH_PATH", "runtime_health.json")
AUTO_DIAGNOSTICS_ENABLED = os.getenv("AUTO_DIAGNOSTICS_ENABLED", "1").strip().lower() not in ("0", "false", "no", "off")
AUTO_DIAGNOSTICS_INTERVAL_SECONDS = max(300, int(os.getenv("AUTO_DIAGNOSTICS_INTERVAL_SECONDS", "1800")))

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | %(message)s"
)
log = logging.getLogger("BTC-Futures-AI-V2")

session = None
running = True
subscribers = set()

candles_5m = deque(maxlen=600)
candles_15m = deque(maxlen=300)

# Trades: (timestamp_ms, signed_quote_notional, price)
# Positive = aggressive buyer; negative = aggressive seller.
trade_history = deque(maxlen=30000)

# Open interest: (timestamp_ms, open_interest_contracts)
oi_history = deque(maxlen=1000)

# Liquidations: (timestamp_ms, side, quote_notional)
liquidation_history = deque(maxlen=1000)

# Depth BBO OFI events: (timestamp_ms, signed_best_quote_flow)
ofi_history = deque(maxlen=20000)

book_bids = {}
book_asks = {}
book_synced = False
book_update_id = None
book_last_event_ms = 0
book_gap_count = 0
depth_queue = None

latest_bbo = {
    "bid": None, "bid_qty": None,
    "ask": None, "ask_qty": None,
    "time_ms": 0
}
mark_data = {
    "mark": None, "index": None, "funding": None,
    "next_funding_ms": None, "time_ms": 0
}
last_message = "لم يصدر تقرير بعد."
last_signal_target = None

# Aggregate runtime counters; no subscriber or credential data is collected.
process_started_ms = int(time.time() * 1000)
market_last_message_ms = 0
market_reconnects = 0
depth_last_message_ms = 0
depth_reconnects = 0
last_depth_sync_ms = 0
depth_sync_count = 0
oi_last_success_ms = 0
last_prediction_saved_ms = 0
prediction_success_count = 0
prediction_failure_count = 0
missed_preclose_count = 0
last_prediction_error = ""




# ------------------------- Runtime health -------------------------------

def _age_seconds(timestamp_ms, now_ms):
    if not timestamp_ms:
        return None
    return round(max(0.0, (now_ms - int(timestamp_ms)) / 1000.0), 1)


def write_runtime_health():
    """Atomically write a privacy-filtered operational snapshot."""
    now_ms = int(time.time() * 1000)
    payload = {
        "schema_version": 1,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "symbol": SYMBOL,
        "uptime_seconds": int(max(0, now_ms - process_started_ms) / 1000),
        "candles_5m": len(candles_5m),
        "candles_15m": len(candles_15m),
        "market_last_message_age_seconds": _age_seconds(market_last_message_ms, now_ms),
        "market_reconnects": market_reconnects,
        "depth_last_message_age_seconds": _age_seconds(depth_last_message_ms, now_ms),
        "depth_reconnects": depth_reconnects,
        "book_synced": bool(book_synced),
        "book_update_age_seconds": _age_seconds(book_last_event_ms, now_ms),
        "book_gap_count": book_gap_count,
        "depth_queue_size": depth_queue.qsize() if depth_queue is not None else 0,
        "depth_sync_count": depth_sync_count,
        "oi_last_success_age_seconds": _age_seconds(oi_last_success_ms, now_ms),
        "prediction_success_count": prediction_success_count,
        "prediction_failure_count": prediction_failure_count,
        "missed_preclose_count": missed_preclose_count,
        "last_prediction_age_seconds": _age_seconds(last_prediction_saved_ms, now_ms),
        "last_prediction_error": str(last_prediction_error)[:180],
    }
    target = os.path.abspath(RUNTIME_HEALTH_PATH)
    os.makedirs(os.path.dirname(target), exist_ok=True)
    temporary = target + ".tmp"
    with open(temporary, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, allow_nan=False)
        handle.write("\\n")
    os.replace(temporary, target)


async def runtime_health_writer():
    while running:
        try:
            write_runtime_health()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Could not write runtime health snapshot")
        await asyncio.sleep(30)


async def automatic_diagnostics_publisher():
    """Publish the read-only audit in a worker thread, without blocking market feeds."""
    if not AUTO_DIAGNOSTICS_ENABLED:
        log.info("Automatic diagnostics publisher disabled by configuration")
        return
    await asyncio.sleep(120)
    while running:
        try:
            result = await asyncio.to_thread(
                run_diagnostics,
                db_path=DB_PATH,
                health_file=RUNTIME_HEALTH_PATH,
                publish=True,
            )
            log.info(
                "Automatic diagnostics completed: published=%s status=%s",
                result.get("published"), result.get("publish_status")
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Automatic diagnostics cycle failed")
        await asyncio.sleep(AUTO_DIAGNOSTICS_INTERVAL_SECONDS)

# ----------------------------- SQLite ---------------------------------

def database():
    con = sqlite3.connect(DB_PATH)
    con.execute("""
        CREATE TABLE IF NOT EXISTS subscribers (
            chat_id INTEGER PRIMARY KEY,
            active INTEGER NOT NULL DEFAULT 1
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS predictions (
            prediction_id INTEGER PRIMARY KEY AUTOINCREMENT,
            target_open_ms INTEGER NOT NULL,
            created_ms INTEGER NOT NULL,
            direction TEXT NOT NULL,
            score REAL,
            outcome TEXT,
            target_open REAL,
            target_close REAL,
            settled_ms INTEGER,
            features_json TEXT,
            report_text TEXT,
            timeframe TEXT NOT NULL DEFAULT '5m',
            UNIQUE(timeframe, target_open_ms)
        )
    """)
    # Migrate databases created by earlier V2 builds without losing history.
    columns = {row[1] for row in con.execute("PRAGMA table_info(predictions)")}
    if "features_json" not in columns:
        con.execute("ALTER TABLE predictions ADD COLUMN features_json TEXT")
    if "report_text" not in columns:
        con.execute("ALTER TABLE predictions ADD COLUMN report_text TEXT")
    if "timeframe" not in columns:
        # Existing records were generated by the former 1m strategy.
        con.execute("ALTER TABLE predictions ADD COLUMN timeframe TEXT NOT NULL DEFAULT '1m'")

    # Older V2 databases used target_open_ms as the sole primary key. That
    # prevents a legacy 1m row and a current 5m row from sharing the same
    # target timestamp. Rebuild once with a surrogate id and a composite
    # timeframe/target uniqueness constraint, preserving every old field.
    table_info = list(con.execute("PRAGMA table_info(predictions)"))
    primary_key = [row[1] for row in sorted(table_info, key=lambda item: item[5]) if row[5]]
    if primary_key != ["prediction_id"]:
        con.execute("BEGIN IMMEDIATE")
        con.execute("""
            CREATE TABLE predictions_v2 (
                prediction_id INTEGER PRIMARY KEY AUTOINCREMENT,
                target_open_ms INTEGER NOT NULL,
                created_ms INTEGER NOT NULL,
                direction TEXT NOT NULL,
                score REAL,
                outcome TEXT,
                target_open REAL,
                target_close REAL,
                settled_ms INTEGER,
                features_json TEXT,
                report_text TEXT,
                timeframe TEXT NOT NULL DEFAULT '5m',
                UNIQUE(timeframe, target_open_ms)
            )
        """)
        con.execute("""
            INSERT INTO predictions_v2 (
                target_open_ms, created_ms, direction, score, outcome,
                target_open, target_close, settled_ms, features_json,
                report_text, timeframe
            )
            SELECT target_open_ms, created_ms, direction, score, outcome,
                   target_open, target_close, settled_ms, features_json,
                   report_text, COALESCE(timeframe, '1m')
            FROM predictions
        """)
        con.execute("DROP TABLE predictions")
        con.execute("ALTER TABLE predictions_v2 RENAME TO predictions")

    con.commit()
    return con


def load_subscribers():
    con = database()
    rows = con.execute("SELECT chat_id FROM subscribers WHERE active=1").fetchall()
    con.close()
    return {int(row[0]) for row in rows}


def set_subscriber(chat_id, active):
    con = database()
    con.execute("""
        INSERT INTO subscribers(chat_id, active) VALUES(?,?)
        ON CONFLICT(chat_id) DO UPDATE SET active=excluded.active
    """, (int(chat_id), 1 if active else 0))
    con.commit()
    con.close()


def prediction_exists(target_open_ms):
    con = database()
    try:
        row = con.execute(
            "SELECT 1 FROM predictions WHERE target_open_ms=? AND timeframe='5m' AND direction IN ('UP','DOWN') LIMIT 1",
            (int(target_open_ms),)
        ).fetchone()
        return row is not None
    finally:
        con.close()


def save_prediction(target_open_ms, direction, score, features=None, report_text=None):
    con = database()
    features_json = json.dumps(features or {}, ensure_ascii=False, allow_nan=False)
    con.execute("""
        INSERT OR REPLACE INTO predictions
        (target_open_ms, created_ms, direction, score, features_json, report_text, timeframe)
        VALUES(?,?,?,?,?,?,?)
    """, (int(target_open_ms), int(time.time() * 1000), direction, score,
          features_json, report_text, "5m"))
    con.commit()
    con.close()


def settle_prediction(candle):
    # Score the exact candle that was forecast, using its open-to-close direction.
    con = database()
    row = con.execute("""
        SELECT direction FROM predictions
        WHERE target_open_ms=? AND timeframe='5m'
    """, (int(candle["open_time"]),)).fetchone()
    if row:
        direction = row[0]
        if candle["close"] == candle["open"]:
            outcome = "flat"
        elif direction == "WAIT":
            outcome = "skipped"
        else:
            actual = "UP" if candle["close"] > candle["open"] else "DOWN"
            outcome = "correct" if direction == actual else "incorrect"
        con.execute("""
            UPDATE predictions
            SET outcome=?, target_open=?, target_close=?, settled_ms=?
            WHERE target_open_ms=? AND timeframe='5m'
        """, (outcome, candle["open"], candle["close"],
              int(time.time() * 1000), int(candle["open_time"])))
        con.commit()
    con.close()


def get_stats():
    # Keep historical 1m records out of the current 5m strategy statistics.
    con = database()
    try:
        rows = con.execute(
            "SELECT direction, outcome, timeframe FROM predictions"
        ).fetchall()
    finally:
        con.close()
    return format_prediction_stats(rows)

# ----------------------------- Telegram --------------------------------

async def telegram_call(method, payload=None):
    url = f"https://api.telegram.org/bot{TOKEN}/{method}"
    async with session.post(url, json=payload or {}, timeout=30) as response:
        result = await response.json()
        if not result.get("ok"):
            raise RuntimeError(f"Telegram API error on {method}: {result}")
        return result


async def send_message(chat_id, message):
    await telegram_call("sendMessage", {
        "chat_id": chat_id,
        "text": message,
        "disable_web_page_preview": True
    })


async def broadcast(message):
    # Retry only failed recipients, so successful chats do not receive duplicates.
    pending = list(subscribers)
    delivered = 0
    for attempt in range(3):
        failed = []
        for chat_id in pending:
            try:
                await send_message(chat_id, message)
                delivered += 1
            except Exception as exc:
                log.warning("Could not send message to %s (attempt %s): %s",
                            chat_id, attempt + 1, exc)
                failed.append(chat_id)
        pending = failed
        if not pending:
            break
        if attempt < 2:
            await asyncio.sleep(0.5 * (attempt + 1))
    if pending:
        log.error("Telegram delivery failed for %s subscriber(s)", len(pending))
    return delivered


def status_text():
    now_ms = int(time.time() * 1000)
    book_age = (now_ms - book_last_event_ms) / 1000 if book_last_event_ms else None
    mark_age = (now_ms - mark_data["time_ms"]) / 1000 if mark_data["time_ms"] else None
    lines = [
        "🛰 حالة BTC Futures AI V2",
        f"الزوج: {SYMBOL} Perpetual",
        f"شموع 5m: {len(candles_5m)} | شموع 15m: {len(candles_15m)}",
        f"دفتر الأوامر: {'متزامن' if book_synced else 'غير متزامن'}",
        f"فجوات تسلسل الدفتر التي رُصدت: {book_gap_count}",
        f"عمر آخر تحديث Mark Price: {mark_age:.1f}s" if mark_age is not None else "Mark Price: غير متاح",
        f"عمر آخر تحديث للدفتر: {book_age:.1f}s" if book_age is not None else "تحديث الدفتر: غير متاح",
        "التداول الآلي: معطل"
    ]
    return "\n".join(lines)


async def telegram_polling():
    offset = None
    while running:
        try:
            params = {"timeout": 25}
            if offset is not None:
                params["offset"] = offset
            result = await telegram_call("getUpdates", params)
            if not result or not result.get("ok"):
                await asyncio.sleep(2)
                continue

            for update in result.get("result", []):
                offset = update["update_id"] + 1
                message = update.get("message")
                if not message or not message.get("chat"):
                    continue

                chat_id = int(message["chat"]["id"])
                text = (message.get("text") or "").strip()
                command = text.split()[0].lower() if text else ""

                if command in ("/start", "/resume"):
                    subscribers.add(chat_id)
                    set_subscriber(chat_id, True)
                    await send_message(chat_id,
                        "مرحباً بك في BTC Futures AI V2 🇩🇿\n"
                        "السوق: Binance USDⓈ-M Futures — BTCUSDT Perpetual.\n"
                        "سأرسل توقعاً واحداً قبل إغلاق كل شمعة 5 دقائق.\n"
                        "كل إشعار سيكون صعوداً أو هبوطاً فقط، مع درجة ثقة وصفية.\n"
                        "لا توجد رسائل انتظار ولا إشعارات بعد الإغلاق.\n\n"
                        "الأوامر:\n/status الحالة\n/last آخر تقرير\n/stats الإحصائيات\n"
                        "/pause إيقاف الإشعارات\n/resume استئناف\n/help المساعدة\n\n"
                        "مهم: لا ينفذ البوت صفقات، ودرجة الثقة ليست احتمالاً إحصائياً معايراً.")
                elif command == "/pause":
                    subscribers.discard(chat_id)
                    set_subscriber(chat_id, False)
                    await send_message(chat_id, "تم إيقاف إشعاراتك. أرسل /resume لاستئنافها.")
                elif command == "/status":
                    await send_message(chat_id, status_text())
                elif command == "/last":
                    await send_message(chat_id, last_message)
                elif command == "/stats":
                    await send_message(chat_id, get_stats())
                elif command == "/help":
                    await send_message(chat_id,
                        "/start اشتراك\n/status حالة الاتصال\n/last آخر تقرير\n"
                        "/stats الإحصائيات\n/pause إيقاف الإشعارات\n/resume استئناف")
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Telegram polling error")
            await asyncio.sleep(3)


# ----------------------------- Binance REST ----------------------------

async def rest_get(path, params=None):
    url = REST_BASE + path
    async with session.get(url, params=params or {}, timeout=20) as response:
        if response.status >= 400:
            body = await response.text()
            raise RuntimeError(f"Binance HTTP {response.status}: {body[:300]}")
        return await response.json()


def parse_kline(row):
    return {
        "open_time": int(row[0]),
        "open": float(row[1]),
        "high": float(row[2]),
        "low": float(row[3]),
        "close": float(row[4]),
        "volume": float(row[5]),
        "close_time": int(row[6]),
        "closed": int(row[6]) < int(time.time() * 1000)
    }


async def load_initial_klines():
    five = await rest_get("/fapi/v1/klines", {"symbol": SYMBOL, "interval": "5m", "limit": 300})
    fifteen = await rest_get("/fapi/v1/klines", {"symbol": SYMBOL, "interval": "15m", "limit": 100})
    for row in five:
        candles_5m.append(parse_kline(row))
    for row in fifteen:
        candles_15m.append(parse_kline(row))
    log.info("Loaded initial candles: 5m=%d, 15m=%d", len(candles_5m), len(candles_15m))


async def fetch_depth_snapshot():
    return await rest_get("/fapi/v1/depth", {"symbol": SYMBOL, "limit": 1000})


async def poll_futures_context():
    global oi_last_success_ms
    # Current Open Interest can be sampled by REST. Historical OI statistics
    # are only available at intervals such as 5m, not a native 1-second OI feed.
    while running:
        try:
            oi = await rest_get("/fapi/v1/openInterest", {"symbol": SYMBOL})
            now_ms = int(oi.get("time", time.time() * 1000))
            oi_history.append((now_ms, float(oi["openInterest"])))

            premium = await rest_get("/fapi/v1/premiumIndex", {"symbol": SYMBOL})
            mark_data.update({
                "mark": float(premium.get("markPrice", 0)),
                "index": float(premium.get("indexPrice", 0)),
                "funding": float(premium.get("lastFundingRate", 0)),
                "next_funding_ms": int(premium.get("nextFundingTime", 0)),
                "time_ms": int(premium.get("time", time.time() * 1000))
            })
            oi_last_success_ms = int(time.time() * 1000)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("OI / premium REST polling failed: %s", exc)
        await asyncio.sleep(10)


# ----------------------------- Indicators ------------------------------

def ema(values, period):
    if not values:
        return None
    alpha = 2.0 / (period + 1.0)
    value = float(values[0])
    for x in values[1:]:
        value = alpha * float(x) + (1 - alpha) * value
    return value


def rsi(values, period=14):
    if len(values) < period + 1:
        return 50.0
    deltas = [values[i] - values[i - 1] for i in range(1, len(values))]
    recent = deltas[-period:]
    gains = sum(max(x, 0) for x in recent) / period
    losses = sum(max(-x, 0) for x in recent) / period
    if losses == 0:
        return 100.0 if gains > 0 else 50.0
    rs_value = gains / losses
    return 100.0 - (100.0 / (1.0 + rs_value))


def atr_value(candles, period=14):
    if len(candles) < period + 1:
        return None
    trs = []
    for i in range(1, len(candles)):
        c = candles[i]
        prev_close = candles[i - 1]["close"]
        trs.append(max(
            c["high"] - c["low"],
            abs(c["high"] - prev_close),
            abs(c["low"] - prev_close)
        ))
    return sum(trs[-period:]) / period


def adx_simple(candles, period=14):
    if len(candles) < period * 2 + 1:
        return 0.0
    plus_dm, minus_dm, tr_list = [], [], []
    for i in range(1, len(candles)):
        cur, prev = candles[i], candles[i - 1]
        up = cur["high"] - prev["high"]
        down = prev["low"] - cur["low"]
        plus_dm.append(up if up > down and up > 0 else 0.0)
        minus_dm.append(down if down > up and down > 0 else 0.0)
        tr_list.append(max(
            cur["high"] - cur["low"],
            abs(cur["high"] - prev["close"]),
            abs(cur["low"] - prev["close"])
        ))
    dx_values = []
    for end in range(period, len(tr_list) + 1):
        tr_sum = sum(tr_list[end-period:end])
        if tr_sum <= 0:
            continue
        pdi = 100 * sum(plus_dm[end-period:end]) / tr_sum
        mdi = 100 * sum(minus_dm[end-period:end]) / tr_sum
        denom = pdi + mdi
        dx_values.append(100 * abs(pdi - mdi) / denom if denom else 0.0)
    return sum(dx_values[-period:]) / min(period, len(dx_values)) if dx_values else 0.0


def session_vwap(candles):
    if not candles:
        return None
    utc_day = datetime.now(timezone.utc).date()
    typical_volume = 0.0
    total_volume = 0.0
    for candle in candles:
        day = datetime.fromtimestamp(candle["open_time"] / 1000, timezone.utc).date()
        if day != utc_day:
            continue
        typical = (candle["high"] + candle["low"] + candle["close"]) / 3.0
        typical_volume += typical * candle["volume"]
        total_volume += candle["volume"]
    return typical_volume / total_volume if total_volume else candles[-1]["close"]


def recent_trade_flow(seconds=20):
    now_ms = int(time.time() * 1000)
    recent = [x for x in trade_history if now_ms - x[0] <= seconds * 1000]
    signed = sum(x[1] for x in recent)
    gross = sum(abs(x[1]) for x in recent)
    ratio = signed / gross if gross else 0.0
    return ratio, signed, gross, recent


def recent_ofi(seconds=20):
    now_ms = int(time.time() * 1000)
    recent = [x[1] for x in ofi_history if now_ms - x[0] <= seconds * 1000]
    total = sum(recent)
    gross = sum(abs(x) for x in recent)
    return total / gross if gross else 0.0


def book_metrics():
    now_ms = int(time.time() * 1000)
    if not book_synced or not book_last_event_ms or now_ms - book_last_event_ms > 2500:
        return None

    bids = sorted(book_bids.items(), reverse=True)[:20]
    asks = sorted(book_asks.items())[:20]
    if not bids or not asks:
        return None

    bid_notional = sum(price * qty for price, qty in bids)
    ask_notional = sum(price * qty for price, qty in asks)
    denom = bid_notional + ask_notional
    obi = (bid_notional - ask_notional) / denom if denom else 0.0

    best_bid, bid_qty = bids[0]
    best_ask, ask_qty = asks[0]
    mid = (best_bid + best_ask) / 2.0
    spread_bps = ((best_ask - best_bid) / mid * 10000.0) if mid else 0.0
    qty_denom = bid_qty + ask_qty
    micro = ((best_ask * bid_qty + best_bid * ask_qty) / qty_denom) if qty_denom else mid
    micro_bps = (micro - mid) / mid * 10000.0 if mid else 0.0
    return {
        "obi": obi,
        "spread_bps": spread_bps,
        "micro_bps": micro_bps,
        "best_bid": best_bid,
        "best_ask": best_ask,
        "depth_quote": denom
    }


def liquidation_metrics(seconds=30):
    now_ms = int(time.time() * 1000)
    recent = [x for x in liquidation_history if now_ms - x[0] <= seconds * 1000]
    long_liq = sum(x[2] for x in recent if x[1] == "SELL")
    short_liq = sum(x[2] for x in recent if x[1] == "BUY")
    return long_liq, short_liq, len(recent)


def oi_change(seconds=60):
    if len(oi_history) < 2:
        return None
    new = oi_history[-1]
    target = new[0] - seconds * 1000
    # Compare only with a sample at least the requested age.
    eligible = [item for item in oi_history if item[0] <= target]
    if not eligible:
        return None
    old = eligible[-1]
    if old[1] == 0:
        return None
    return (new[1] / old[1] - 1.0) * 100.0


def price_return_bps(seconds=20):
    now_ms = int(time.time() * 1000)
    recent = [x for x in trade_history if now_ms - x[0] <= seconds * 1000]
    if len(recent) < 2:
        return 0.0
    first_price = recent[0][2]
    last_price = recent[-1][2]
    return (last_price / first_price - 1.0) * 10000.0 if first_price else 0.0


def calc_features():
    if len(candles_5m) < 60 or len(candles_15m) < 55:
        return None

    d5 = list(candles_5m)
    # Higher-timeframe context must use completed 15m bars only. The live
    # 15m candle can change its EMA relationship before it closes.
    d15 = completed_candles(candles_15m)
    if len(d15) < 55:
        return None
    closes5 = [x["close"] for x in d5]
    closes15 = [x["close"] for x in d15]
    last = d5[-1]
    price = last["close"]

    ema9_5 = ema(closes5[-150:], 9)
    ema21_5 = ema(closes5[-150:], 21)
    ema20_15 = ema(closes15[-200:], 20)
    ema50_15 = ema(closes15[-200:], 50)
    rsi14 = rsi(closes5[-30:], 14)
    atr14 = atr_value(d5[-40:], 14)
    structure = analyze_market_structure(completed_candles(d5), current_price=price, atr=atr14)
    adx14 = adx_simple(d15[-100:], 14)
    vwap = session_vwap(d5)

    trend5 = 1 if ema9_5 > ema21_5 else (-1 if ema9_5 < ema21_5 else 0)
    trend15 = 1 if ema20_15 > ema50_15 else (-1 if ema20_15 < ema50_15 else 0)

    # Pullback/reclaim: look for price testing the fast/medium EMA zone
    # while the higher-timeframe trend remains intact.
    pullback_up = (
        trend15 > 0 and last["low"] <= ema21_5 * 1.0015 and
        price >= ema9_5 and price >= last["open"]
    )
    pullback_down = (
        trend15 < 0 and last["high"] >= ema21_5 * 0.9985 and
        price <= ema9_5 and price <= last["open"]
    )
    pullback_score = 1 if pullback_up else (-1 if pullback_down else 0)

    delta_ratio, signed_flow, gross_flow, recent_trades = recent_trade_flow(20)
    book = book_metrics()
    book_ready = book is not None
    if book is None:
        # Never suppress an entire candle prediction because the optional
        # depth feed is resynchronizing. Missing microstructure inputs are neutral.
        book = {
            "obi": 0.0, "spread_bps": 0.0, "micro_bps": 0.0,
            "best_bid": None, "best_ask": None, "depth_quote": 0.0
        }

    ofi = recent_ofi(20)
    ret20 = price_return_bps(20)
    absorption = 0
    if delta_ratio < -0.25 and ret20 > -1.0:
        absorption = 1       # sellers aggressive, price holds: possible buy absorption
    elif delta_ratio > 0.25 and ret20 < 1.0:
        absorption = -1      # buyers aggressive, price holds: possible sell absorption

    oi60 = oi_change(60)
    ret60 = price_return_bps(60)
    oi_score = 0.0
    if oi60 is not None and oi60 > 0 and abs(ret60) > 0.5:
        oi_score = (1 if ret60 > 0 else -1) * min(1.0, abs(oi60) / 0.08)

    funding_rate = mark_data["funding"]
    funding_score = 0.0
    if funding_rate is not None:
        # Contrarian penalty only at unusually elevated absolute funding.
        if funding_rate > 0.0005:
            funding_score = -0.5
        elif funding_rate < -0.0005:
            funding_score = 0.5

    mark = mark_data["mark"]
    index = mark_data["index"]
    basis_bps = ((mark / index) - 1) * 10000 if mark and index else 0.0

    long_liq, short_liq, liq_events = liquidation_metrics(30)
    relvol = 1.0
    if len(d5) >= 22:
        avg_vol = sum(x["volume"] for x in d5[-21:-1]) / 20.0
        if avg_vol > 0:
            relvol = last["volume"] / avg_vol

    atr_pct = (atr14 / price * 100) if atr14 and price else 0.0
    vwap_side = 1 if price > vwap else (-1 if price < vwap else 0)
    rsi_score = max(-1.0, min(1.0, (rsi14 - 50.0) / 20.0))
    market_score = 0.15 if adx14 >= 18 and relvol >= 0.75 else 0.0

    # Weighted composite. This remains a hand-designed score, not a probability.
    base_score = (
        0.18 * trend15 +
        0.13 * trend5 +
        0.10 * vwap_side +
        0.14 * pullback_score +
        0.15 * max(-1.0, min(1.0, delta_ratio)) +
        0.10 * max(-1.0, min(1.0, ofi)) +
        0.07 * max(-1.0, min(1.0, book["obi"] * 2.0)) +
        0.05 * rsi_score +
        0.04 * oi_score +
        0.02 * funding_score +
        0.02 * absorption
    )

    # Add price structure as a bounded, modest vote. The legacy indicators
    # retain most of the weight; pattern heuristics cannot dominate the signal.
    score = (base_score + 0.10 * structure["score"]) / 1.10

    # Avoid boosting score just because volatility is high; ADX/relative volume
    # are only diagnostic here, not a standalone directional input.
    score = max(-1.0, min(1.0, score))
    return {
        "ready": True, "score": score, "price": price,
        "book_ready": book_ready,
        "trend5": trend5, "trend15": trend15, "vwap": vwap,
        "rsi": rsi14, "adx": adx14, "atr_pct": atr_pct,
        "pullback": pullback_score, "delta": delta_ratio,
        "flow_quote": signed_flow, "ofi": ofi, "obi": book["obi"],
        "spread_bps": book["spread_bps"], "micro_bps": book["micro_bps"],
        "relvol": relvol, "oi60": oi60, "funding": funding_rate,
        "basis_bps": basis_bps, "absorption": absorption,
        "long_liq": long_liq, "short_liq": short_liq,
        "liq_events": liq_events,
        "structure_score": structure["score"],
        "patterns": structure["patterns"],
        "support": structure["support"],
        "resistance": structure["resistance"],
        "swing_high": structure["swing_high"],
        "swing_low": structure["swing_low"],
        "liquidity_sweep": structure["sweep"],
        "false_breakout": structure["false_breakout"],
        "breakout": structure["breakout"],
        "retest": structure["retest"],
        "demand_zone": structure["demand"],
        "supply_zone": structure["supply"]
    }


# ----------------------------- Order book ------------------------------

def update_levels(side, changes):
    for price_text, qty_text in changes:
        price = float(price_text)
        qty = float(qty_text)
        if qty == 0:
            side.pop(price, None)
        else:
            side[price] = qty


def best_levels():
    if not book_bids or not book_asks:
        return None
    bid = max(book_bids)
    ask = min(book_asks)
    return bid, book_bids[bid], ask, book_asks[ask]


def compute_bbo_ofi(previous, current):
    if previous is None or current is None:
        return 0.0
    pb, qb, pa, qa = previous
    cb, cq, ca, cqa = current

    # Best-quote OFI formula, in base-asset quantity units.
    flow = 0.0
    if cb > pb:
        flow += cq
    elif cb == pb:
        flow += cq - qb
    else:
        flow -= qb

    if ca < pa:
        flow -= cqa
    elif ca == pa:
        flow -= cqa - qa
    else:
        flow += qa
    return flow


def apply_depth_event(event, first=False):
    global book_update_id, book_last_event_ms
    previous_bbo = best_levels()
    update_levels(book_bids, event.get("b", []))
    update_levels(book_asks, event.get("a", []))
    current_bbo = best_levels()

    if not first and previous_bbo and current_bbo:
        flow = compute_bbo_ofi(previous_bbo, current_bbo)
        ofi_history.append((int(event.get("_received_ms", time.time() * 1000)), flow))

    book_update_id = int(event["u"])
    book_last_event_ms = int(event.get("_received_ms", time.time() * 1000))


def depth_reconnect_base_delay(attempt):
    """Exponential reconnect backoff, capped to avoid long recovery delays."""
    attempt = max(0, min(5, int(attempt)))
    return min(30.0, 2.0 ** attempt)


def depth_reconnect_delay(attempt):
    """Add bounded jitter so repeated reconnects do not synchronize."""
    base = depth_reconnect_base_delay(attempt)
    return min(30.0, base + random.uniform(0.0, min(1.0, base * 0.25)))


def invalidate_depth_stream(reason):
    """Immediately make depth-derived features unavailable and wake the book worker."""
    global book_synced

    book_synced = False
    ofi_history.clear()

    if depth_queue is None:
        return

    # None is an internal control marker; depth payloads are always dictionaries.
    try:
        depth_queue.put_nowait(None)
    except asyncio.QueueFull:
        # A full queue means its continuity cannot be trusted. Drop it and force
        # the synchronizer to rebuild from a fresh REST snapshot.
        dropped = 0
        while True:
            try:
                depth_queue.get_nowait()
                dropped += 1
            except asyncio.QueueEmpty:
                break
        depth_queue.put_nowait(None)
        log.warning(
            "Depth queue cleared after overflow: dropped=%s reason=%s",
            dropped, reason
        )


def require_depth_event(event):
    if event is None:
        raise RuntimeError("Depth stream disconnected; order-book resync required")
    return event


async def public_market_receiver():
    global depth_last_message_ms, depth_reconnects
    # Dedicated raw depth stream; bookTicker disabled.
    # Binance sends server pings; aiohttp autoping replies to them. Client
    # heartbeat also detects half-open mobile/network connections promptly.
    url = f"wss://fstream.binance.com/public/ws/{SYMBOL.lower()}@depth@100ms"
    reconnect_attempt = 0

    while running:
        connected_at = time.monotonic()
        depth_received = 0
        invalidated = False

        try:
            async with session.ws_connect(
                url,
                heartbeat=30,
                receive_timeout=90,
                autoping=True,
                autoclose=True
            ) as ws:
                log.info(
                    "Connected to Binance RAW depth stream "
                    "(heartbeat=30s, receive_timeout=90s)"
                )

                async for msg in ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        try:
                            data = json.loads(msg.data)
                            data = data.get("data", data)

                            if data.get("e") == "depthUpdate":
                                data["_received_ms"] = int(time.time() * 1000)
                                depth_last_message_ms = data["_received_ms"]
                                depth_received += 1
                                if depth_received <= 3 or depth_received % 100 == 0:
                                    log.info(
                                        "DEPTH RECEIVED: count=%s queue=%s U=%s u=%s pu=%s",
                                        depth_received, depth_queue.qsize(),
                                        data.get("U"), data.get("u"), data.get("pu")
                                    )
                                try:
                                    depth_queue.put_nowait(data)
                                except asyncio.QueueFull:
                                    log.error(
                                        "Depth queue full; invalidating stream and reconnecting"
                                    )
                                    invalidate_depth_stream("queue full")
                                    invalidated = True
                                    break

                        except Exception:
                            log.exception("Error parsing RAW depth message")

                    elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                        log.warning(
                            "RAW DEPTH TERMINATED: type=%s code=%r exception=%r",
                            msg.type, ws.close_code, ws.exception()
                        )
                        break

            uptime = time.monotonic() - connected_at
            if not invalidated:
                invalidate_depth_stream("socket closed")
            depth_reconnects += 1
            reconnect_attempt = 0 if uptime >= 60 else reconnect_attempt + 1
            delay = depth_reconnect_delay(reconnect_attempt)
            log.warning(
                "RAW DEPTH LOOP ENDED: close_code=%r exception=%r "
                "received=%s uptime=%.1fs reconnect_in=%.2fs",
                ws.close_code, ws.exception(), depth_received, uptime, delay
            )
            await asyncio.sleep(delay)

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            depth_reconnects += 1
            uptime = time.monotonic() - connected_at
            if not invalidated:
                invalidate_depth_stream("connection error")
            reconnect_attempt = 0 if uptime >= 60 else reconnect_attempt + 1
            delay = depth_reconnect_delay(reconnect_attempt)
            log.warning(
                "RAW depth connection error: %s: %s "
                "received=%s uptime=%.1fs reconnect_in=%.2fs",
                type(exc).__name__, str(exc) or "No error details",
                depth_received, uptime, delay
            )
            await asyncio.sleep(delay)


async def sync_local_order_book():
    global book_synced, book_update_id, book_last_event_ms, book_gap_count
    global last_depth_sync_ms, depth_sync_count

    while running:
        try:
            book_synced = False
            book_bids.clear()
            book_asks.clear()
            book_update_id = None

            buffered = []
            log.info("Waiting for depth stream before snapshot")

            # Start buffering before requesting the REST snapshot.
            first = require_depth_event(
                await asyncio.wait_for(depth_queue.get(), timeout=20)
            )
            buffered.append(first)

            synchronized = False

            while running and not synchronized:
                snapshot = await fetch_depth_snapshot()
                snapshot_id = int(snapshot["lastUpdateId"])

                # Collect events received while REST was responding.
                while True:
                    try:
                        event = depth_queue.get_nowait()
                        buffered.append(require_depth_event(event))
                    except asyncio.QueueEmpty:
                        break

                if len(buffered) > 50000:
                    raise RuntimeError("Depth buffer exceeded safe limit")

                # Discard events already covered by the snapshot.
                buffered = [
                    e for e in buffered
                    if int(e["u"]) >= snapshot_id
                ]

                bridge_index = next(
                    (
                        i for i, e in enumerate(buffered)
                        if int(e["U"]) <= snapshot_id <= int(e["u"])
                    ),
                    None
                )

                if bridge_index is None:
                    if buffered and int(buffered[0]["U"]) > snapshot_id:
                        log.info(
                            "Snapshot behind buffered stream; retrying snapshot"
                        )
                        await asyncio.sleep(0.25)
                        continue

                    event = require_depth_event(
                        await asyncio.wait_for(depth_queue.get(), timeout=15)
                    )
                    buffered.append(event)
                    continue

                # Initialize from the REST snapshot.
                book_bids.update({
                    float(price): float(qty)
                    for price, qty in snapshot["bids"]
                    if float(qty) > 0
                })
                book_asks.update({
                    float(price): float(qty)
                    for price, qty in snapshot["asks"]
                    if float(qty) > 0
                })

                # Apply the event bridging the snapshot.
                bridge = buffered[bridge_index]
                apply_depth_event(bridge, first=True)

                # Apply all subsequent buffered events in order.
                for event in buffered[bridge_index + 1:]:
                    final_id = int(event["u"])

                    if final_id <= book_update_id:
                        continue

                    if int(event.get("pu", -1)) != book_update_id:
                        raise RuntimeError(
                            f"Buffered sequence gap: "
                            f"pu={event.get('pu')} last={book_update_id}"
                        )

                    apply_depth_event(event)

                buffered.clear()
                book_synced = True
                synchronized = True
                last_depth_sync_ms = int(time.time() * 1000)
                depth_sync_count += 1

                log.info(
                    "Order book synchronized at update ID %s",
                    book_update_id
                )

            # Continue applying live events.
            while running and book_synced:
                event = require_depth_event(
                    await asyncio.wait_for(depth_queue.get(), timeout=30)
                )
                final_id = int(event["u"])

                if final_id <= book_update_id:
                    continue

                if int(event.get("pu", -1)) != book_update_id:
                    book_gap_count += 1
                    raise RuntimeError(
                        f"Live sequence gap: "
                        f"pu={event.get('pu')} last={book_update_id}"
                    )

                apply_depth_event(event)

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            book_synced = False
            log.warning(
                "Order-book invalid; resyncing: %s: %s",
                type(exc).__name__, str(exc) or "No error details"
            )
            await asyncio.sleep(1.0)


# ----------------------------- Market stream ----------------------------

def update_kline(data, interval_deque):
    k = data["k"]
    row = {
        "open_time": int(k["t"]),
        "open": float(k["o"]),
        "high": float(k["h"]),
        "low": float(k["l"]),
        "close": float(k["c"]),
        "volume": float(k["v"]),
        "close_time": int(k["T"]),
        "closed": bool(k["x"])
    }
    if interval_deque and interval_deque[-1]["open_time"] == row["open_time"]:
        interval_deque[-1] = row
    else:
        interval_deque.append(row)
    if row["closed"] and interval_deque is candles_5m:
        settle_prediction(row)


async def market_stream_receiver():
    global market_last_message_ms, market_reconnects
    # Regular market data belongs on /market (not /public).
    streams = "/".join([
        f"{SYMBOL.lower()}@aggTrade",
        f"{SYMBOL.lower()}@kline_5m",
        f"{SYMBOL.lower()}@kline_15m",
        f"{SYMBOL.lower()}@markPrice@1s",
        f"{SYMBOL.lower()}@forceOrder"
    ])
    url = f"{MARKET_WS}?streams={streams}"
    while running:
        try:
            async with session.ws_connect(url, heartbeat=30, receive_timeout=60) as ws:
                log.info("Connected to Binance /market stream")
                async for msg in ws:
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        if msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                            break
                        continue
                    try:
                        market_last_message_ms = int(time.time() * 1000)
                        payload = json.loads(msg.data)
                        data = payload.get("data", payload)
                        event_type = data.get("e")

                        if event_type == "aggTrade":
                            is_buyer_maker = bool(data.get("m", False))
                            # nq excludes RPI-involved quantity when present.
                            qty = float(data.get("nq", data.get("q", 0)))
                            price = float(data["p"])
                            quote = qty * price
                            signed = -quote if is_buyer_maker else quote
                            trade_history.append((int(data.get("T", time.time()*1000)), signed, price))

                        elif event_type == "kline":
                            interval = data.get("k", {}).get("i")
                            if interval == "5m":
                                update_kline(data, candles_5m)
                            elif interval == "15m":
                                update_kline(data, candles_15m)

                        elif event_type == "markPriceUpdate":
                            mark_data.update({
                                "mark": float(data["p"]),
                                "index": float(data["i"]),
                                "funding": float(data["r"]),
                                "next_funding_ms": int(data.get("T", 0)),
                                "time_ms": int(data.get("E", time.time()*1000))
                            })

                        elif event_type == "forceOrder":
                            order = data.get("o", {})
                            if order.get("s") == SYMBOL:
                                side = str(order.get("S", "")).upper()
                                qty = float(order.get("q", 0))
                                price = float(order.get("ap") or order.get("p") or 0)
                                notional = qty * price
                                liquidation_history.append((
                                    int(data.get("E", time.time()*1000)),
                                    side, notional
                                ))
                    except Exception:
                        log.exception("Error processing /market message")
            if running:
                market_reconnects += 1
                await asyncio.sleep(3)
        except asyncio.CancelledError:
            raise
        except Exception:
            market_reconnects += 1
            log.exception("Market WebSocket disconnected; reconnecting")
            await asyncio.sleep(3)


# ----------------------------- Signal engine ----------------------------

def make_arabic_report():
    global last_message, last_signal_target
    features = calc_features()
    now = time.time()
    target_open_ms = (int(now // 300) + 1) * 300_000
    local_clock = datetime.now().astimezone().strftime("%H:%M:%S")

    if not features or not features.get("ready"):
        # Candle-only fallback: every scheduled candle still receives a
        # directional estimate, explicitly labelled low-confidence.
        signal = candle_fallback(list(candles_5m), list(candles_15m))
        direction = signal.direction
        score = 0.0
        fallback = {
            "ready": False, "score": score, "fallback": True,
            "reason": "بيانات المؤشرات غير مكتملة؛ استُخدم سجل الشموع",
            "confidence": signal.confidence,
            "confidence_label": signal.confidence_label,
            "signal_basis": signal.basis,
            "basis": signal.basis,
            **signal.diagnostics()
        }
        direction_ar = "صعود 🟢" if direction == "UP" else "هبوط 🔴"
        message = (
            f"₿ BTC FUTURES AI V2 | {SYMBOL}\n"
            "Binance USDⓈ-M Perpetual | الفريم: 5m\n\n"
            f"توقع الشمعة القادمة: {direction_ar}\n"
            f"الثقة التقديرية: {signal.confidence} — {signal.confidence_label}\n"
            f"أساس الترجيح: {signal.basis}\n"
            "تنبيه: بيانات المؤشرات غير مكتملة؛ هذا ترجيح منخفض الاعتمادية وليس احتمالاً إحصائياً.\n"
            f"وقت الإرسال: {local_clock}\n"
            "التوقع لشمعة واحدة فقط؛ لا ينفذ البوت صفقات."
        )
        return target_open_ms, direction, score, message, fallback

    f = features
    signal = resolve_direction(
        f["score"], trend5=f["trend5"], trend15=f["trend15"],
        momentum_bps=price_return_bps(20),
        candle_body_bps=((candles_5m[-1]["close"] / candles_5m[-1]["open"] - 1.0) * 10000.0
                         if candles_5m and candles_5m[-1]["open"] else 0.0),
    )
    direction = signal.direction
    f["direction"] = direction
    f["confidence"] = signal.confidence
    f["confidence_label"] = signal.confidence_label
    f["signal_basis"] = signal.basis
    f.update(signal.diagnostics())
    direction_ar = "صعود 🟢" if direction == "UP" else "هبوط 🔴"

    # These are descriptive model-strength bands, NOT calibrated probabilities.
    bull_index = max(0.0, min(100.0, 50.0 + 50.0 * f["score"]))
    bear_index = 100.0 - bull_index

    trend5_ar = "صاعد" if f["trend5"] > 0 else ("هابط" if f["trend5"] < 0 else "محايد")
    trend15_ar = "صاعد" if f["trend15"] > 0 else ("هابط" if f["trend15"] < 0 else "محايد")
    pullback_ar = "تصحيح صاعد محتمل" if f["pullback"] > 0 else (
        "تصحيح هابط محتمل" if f["pullback"] < 0 else "لا يوجد تأكيد تصحيح"
    )
    absorption_ar = "امتصاص شراء محتمل" if f["absorption"] > 0 else (
        "امتصاص بيع محتمل" if f["absorption"] < 0 else "غير واضح"
    )
    oi_text = f"{f['oi60']:+.3f}%" if f["oi60"] is not None else "غير متاح"
    funding_text = f"{f['funding']*100:+.4f}%" if f["funding"] is not None else "غير متاح"
    long_liq = f"{f['long_liq']:,.0f} USDT"
    short_liq = f"{f['short_liq']:,.0f} USDT"
    book_status = "متاح ومتزامن" if f.get("book_ready") else "غير متاح؛ تم تجاهله"
    patterns_text = "، ".join(f.get("patterns") or []) or "لم يُرصد نموذج مكتمل"
    support_text = f"{f['support']:,.2f}" if f.get("support") is not None else "غير متاح"
    resistance_text = f"{f['resistance']:,.2f}" if f.get("resistance") is not None else "غير متاح"
    swing_high_text = f"{f['swing_high']:,.2f}" if f.get("swing_high") is not None else "غير متاح"
    swing_low_text = f"{f['swing_low']:,.2f}" if f.get("swing_low") is not None else "غير متاح"
    demand = f.get("demand_zone")
    supply = f.get("supply_zone")
    demand_text = f"{demand['low']:,.2f}–{demand['high']:,.2f}" if demand else "غير متاحة"
    supply_text = f"{supply['low']:,.2f}–{supply['high']:,.2f}" if supply else "غير متاحة"

    message = (
        f"₿ BTC FUTURES AI V2 | {SYMBOL}\n"
        "Binance USDⓈ-M Perpetual | شمعة الهدف: 5m\n\n"
        f"اتجاه الشمعة القادمة: {direction_ar}\n"
        f"قوة الترجيح: {signal.confidence} ({signal.confidence_label})\n"
        f"سبب الاختيار: {signal.basis}\n"
        f"مؤشر الميل الفني: صعود {bull_index:.0f}/100 | هبوط {bear_index:.0f}/100\n"
        "(المؤشر ودرجة الثقة ليسا احتمالاً إحصائياً معايراً)\n\n"
        f"السعر: {f['price']:,.2f} USDT\n"
        f"اتجاه 5m: {trend5_ar} | اتجاه 15m: {trend15_ar}\n"
        f"Pullback: {pullback_ar}\n"
        f"RSI: {f['rsi']:.1f} | ADX: {f['adx']:.1f}\n"
        f"VWAP: {'فوقه' if f['price'] > f['vwap'] else 'تحته'}\n"
        f"CVD proxy 20s: {f['delta']:+.2f}\n"
        f"دفتر الأوامر: {book_status}\n"
        f"OBI: {f['obi']:+.2f} | OFI: {f['ofi']:+.2f}\n"
        f"Microprice: {f['micro_bps']:+.2f} bps | Spread: {f['spread_bps']:.2f} bps\n"
        f"Open Interest change ~60s: {oi_text}\n"
        f"Funding: {funding_text} | Basis: {f['basis_bps']:+.2f} bps\n"
        f"امتصاص التدفق: {absorption_ar}\n"
        f"تصفيات 30s — Long: {long_liq} | Short: {short_liq}\n"
        f"النماذج الفنية: {patterns_text}\n"
        f"الدعم الأقرب: {support_text} | المقاومة الأقرب: {resistance_text}\n"
        f"قمة/قاع سوينغ: {swing_high_text} / {swing_low_text}\n"
        f"مناطق العرض/الطلب: عرض {supply_text} | طلب {demand_text}\n"
        f"الاختراق الكاذب/سحب السيولة: {f.get('false_breakout') or f.get('liquidity_sweep') or 'لا يوجد واضح'}\n"
        f"الاختراق: {f.get('breakout') or 'لا يوجد'} | إعادة الاختبار: {f.get('retest') or 'لا يوجد'}\n"
        f"درجة تحليل الهيكل: {f.get('structure_score', 0.0):+.2f}\n"
        f"ATR: {f['atr_pct']:.3f}% | Relative Volume: {f['relvol']:.2f}\n"
        f"وقت الإرسال: {local_clock}\n\n"
        "توقع واحد قبل الإغلاق لكل شمعة 5m. لا ينفذ البوت صفقات والنتيجة ليست ضماناً."
    )
    return target_open_ms, direction, f["score"], message, f


async def five_minute_scheduler():
    global last_message, last_signal_target
    global prediction_success_count, prediction_failure_count
    global missed_preclose_count, last_prediction_saved_ms, last_prediction_error
    while running:
        target_open_ms, fire_at = next_preclose_target(
            time.time(), ALERT_BEFORE_CLOSE, 300
        )
        await asyncio.sleep(max(0.1, fire_at - time.time()))

        # If Android suspended Termux past the candle boundary, do not send
        # a late "pre-close" alert for a candle that has already opened.
        if time.time() >= target_open_ms / 1000.0:
            missed_preclose_count += 1
            log.warning("Missed pre-close alert window for target=%s", target_open_ms)
            continue

        try:
            if last_signal_target == target_open_ms or prediction_exists(target_open_ms):
                last_signal_target = target_open_ms
                log.info("Prediction already exists for target=%s; duplicate suppressed", target_open_ms)
                continue
            generated_target_ms, direction, score, message, features = make_arabic_report()
            if generated_target_ms != target_open_ms:
                log.warning("Alert target changed during scheduling; expected=%s actual=%s",
                            target_open_ms, generated_target_ms)
                continue
            last_message = message
            save_prediction(target_open_ms, direction, score, features, message)
            last_signal_target = target_open_ms
            prediction_success_count += 1
            last_prediction_saved_ms = int(time.time() * 1000)
            last_prediction_error = ""
            delivered = await broadcast(message)
            log.info("5m directional alert processed: target=%s direction=%s score=%s delivered=%s",
                     target_open_ms, direction, score, delivered)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            prediction_failure_count += 1
            last_prediction_error = type(exc).__name__
            log.exception("5m prediction cycle failed")
            # Last-resort direction from candles; never broadcast a WAIT message.
            try:
                signal = candle_fallback(list(candles_5m), list(candles_15m))
                direction_ar = "صعود 🟢" if signal.direction == "UP" else "هبوط 🔴"
                fallback_message = (
                    f"₿ BTC FUTURES AI V2 | {SYMBOL}\n"
                    f"توقع الشمعة القادمة: {direction_ar}\n"
                    f"الثقة: {signal.confidence} — {signal.confidence_label}\n"
                    f"السبب: {signal.basis}\n"
                    "تنبيه احتياطي بسبب تعذر إكمال التحليل المعتاد؛ لا ينفذ البوت صفقات."
                )
                last_message = fallback_message
                fallback_features = {
                    "ready": False, "fallback": True,
                    "confidence": signal.confidence,
                    "signal_basis": signal.basis,
                    "reason": "تعذر إكمال دورة التحليل المعتادة"
                }
                if (time.time() < target_open_ms / 1000.0
                        and not prediction_exists(target_open_ms)):
                    save_prediction(
                        target_open_ms, signal.direction, 0.0,
                        fallback_features, fallback_message
                    )
                    last_signal_target = target_open_ms
                    prediction_success_count += 1
                    last_prediction_saved_ms = int(time.time() * 1000)
                    last_prediction_error = ""
                    delivered = await broadcast(fallback_message)
                    log.warning("Fallback alert processed for target=%s delivered=%s",
                                target_open_ms, delivered)
            except Exception:
                log.exception("Could not create or persist fallback directional alert")


# ----------------------------- Main -------------------------------------

async def main():
    global session, subscribers, depth_queue

    if not TOKEN or "ضع_رمز" in TOKEN or TOKEN.lower().startswith("your_"):
        raise SystemExit(
            "خطأ: ضع TELEGRAM_BOT_TOKEN في ملف .env الذي أنشأته من @BotFather."
        )
    if SYMBOL != "BTCUSDT":
        raise SystemExit("هذه النسخة مخصصة حصراً للزوج BTCUSDT.")

    database().close()
    subscribers = load_subscribers()
    depth_queue = asyncio.Queue(maxsize=30000)

    timeout = aiohttp.ClientTimeout(total=35, connect=15)
    connector = aiohttp.TCPConnector(limit=20, ttl_dns_cache=300)

    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as client:
        session = client
        try:
            await load_initial_klines()
        except Exception as exc:
            log.warning("Initial kline load failed; WebSocket may fill data: %s", exc)

        tasks = [
            asyncio.create_task(runtime_health_writer(), name="runtime-health"),
            asyncio.create_task(automatic_diagnostics_publisher(), name="automatic-diagnostics"),
            asyncio.create_task(telegram_polling(), name="telegram"),
            asyncio.create_task(public_market_receiver(), name="public-ws"),
            asyncio.create_task(market_stream_receiver(), name="market-ws"),
            asyncio.create_task(sync_local_order_book(), name="order-book"),
            asyncio.create_task(poll_futures_context(), name="futures-context"),
            asyncio.create_task(five_minute_scheduler(), name="five-minute-scheduler")
        ]

        log.info("BTC Futures AI V2 started. Public data only; no trading.")
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nتم إيقاف البوت.")