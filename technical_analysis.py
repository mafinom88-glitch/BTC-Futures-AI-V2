"""Price-structure analysis for BTCUSDT 5m candles.

All pattern and level decisions use completed candles only. The current live
price may be supplied for distance-to-level context, but never to confirm a
pattern. Heuristic detections are descriptive evidence, not guarantees.
"""
from __future__ import annotations

from math import isfinite


def _safe_float(value, default=0.0):
    try:
        value = float(value)
        return value if isfinite(value) else default
    except (TypeError, ValueError):
        return default


def _pivots(candles, left=2, right=2):
    """Find confirmed swing points, collapsing equal-price plateaus to one pivot.

    When adjacent candles share the same extreme, the rightmost candle in the
    plateau is selected. Requiring a strictly lower high (or higher low) on
    the right also keeps an unfinished plateau from being counted early.
    """
    highs, lows = [], []
    for i in range(left, len(candles) - right):
        high = candles[i]["high"]
        low = candles[i]["low"]
        left_range = range(i - left, i)
        right_range = range(i + 1, i + right + 1)
        high_neighbors = list(left_range) + list(right_range)
        low_neighbors = high_neighbors

        is_high = (
            all(high >= candles[j]["high"] for j in high_neighbors)
            and all(high > candles[j]["high"] for j in right_range)
        )
        is_low = (
            all(low <= candles[j]["low"] for j in low_neighbors)
            and all(low < candles[j]["low"] for j in right_range)
        )
        if is_high:
            highs.append((i, high))
        if is_low:
            lows.append((i, low))
    return highs, lows


def _clusters(values, tolerance):
    groups = []
    for index, price in values:
        placed = False
        for group in groups:
            center = sum(x[1] for x in group) / len(group)
            if abs(price - center) <= tolerance:
                group.append((index, price))
                placed = True
                break
        if not placed:
            groups.append([(index, price)])
    return [
        {"price": sum(x[1] for x in group) / len(group), "touches": len(group),
         "last_index": group[-1][0]}
        for group in groups
    ]


def _zone_before_impulse(candles, direction, atr):
    if len(candles) < 8 or not atr:
        return None
    end = len(candles) - 1
    for i in range(end - 2, max(-1, end - 12), -1):
        c = candles[i]
        following = candles[i+1:min(end+1, i+4)]
        if not following:
            continue
        if direction == 1 and c["close"] < c["open"]:
            move = max(x["high"] for x in following) - c["low"]
            if move >= 1.5 * atr:
                return {"low": c["low"], "high": max(c["open"], c["close"]),
                        "kind": "demand"}
        if direction == -1 and c["close"] > c["open"]:
            move = c["high"] - min(x["low"] for x in following)
            if move >= 1.5 * atr:
                return {"low": min(c["open"], c["close"]), "high": c["high"],
                        "kind": "supply"}
    return None


def analyze_market_structure(candles, current_price=None, atr=None):
    """Return structure levels, common patterns, sweeps, breakouts and a score."""
    bars = list(candles or [])[-180:]
    if len(bars) < 12:
        return {"ready": False, "score": 0.0, "patterns": [],
                "support": None, "resistance": None, "sweep": None,
                "breakout": None, "false_breakout": None, "retest": None,
                "demand": None, "supply": None, "swing_high": None, "swing_low": None}

    price = _safe_float(current_price, bars[-1]["close"])
    ranges = [max(0.0, b["high"] - b["low"]) for b in bars[-14:]]
    atr_value = _safe_float(atr, sum(ranges) / max(1, len(ranges)))
    atr_value = max(atr_value, price * 0.0001, 1e-9)
    highs, lows = _pivots(bars)
    tolerance = max(atr_value * 0.45, price * 0.00015)

    support_levels = _clusters(lows, tolerance)
    resistance_levels = _clusters(highs, tolerance)
    below = [x for x in support_levels if x["price"] <= price]
    above = [x for x in resistance_levels if x["price"] >= price]
    support = max(below, key=lambda x: x["price"]) if below else (
        max(support_levels, key=lambda x: x["price"]) if support_levels else None)
    resistance = min(above, key=lambda x: x["price"]) if above else (
        min(resistance_levels, key=lambda x: x["price"]) if resistance_levels else None)

    patterns = []
    recent_highs = highs[-6:]
    recent_lows = lows[-6:]
    shoulder_tol = max(atr_value * 1.25, price * 0.0007)
    bottom_tol = max(atr_value * 1.25, price * 0.0007)

    # Head-and-shoulders uses three pivot highs: a higher middle head and
    # two approximately equal shoulders.
    if len(recent_highs) >= 3:
        a, b, c = recent_highs[-3:]
        if (b[1] > a[1] + atr_value * 0.25 and
                b[1] > c[1] + atr_value * 0.25 and
                abs(a[1] - c[1]) <= shoulder_tol and
                a[0] < b[0] < c[0]):
            patterns.append("رأس وكتف")

    # A double top is two similar pivot highs separated by a confirmed
    # pivot low. Reject the shape if an intervening pivot high rises close
    # to or above the outer peaks (which may instead be a head-and-shoulders).
    if len(recent_highs) >= 2:
        first, last = recent_highs[:-1], recent_highs[-1]
        for a in reversed(first):
            if abs(a[1] - last[1]) > shoulder_tol:
                continue
            if last[0] <= a[0]:
                continue
            middle_highs = [x for x in recent_highs
                            if a[0] < x[0] < last[0]]
            if any(x[1] > min(a[1], last[1]) - atr_value * 0.25
                   for x in middle_highs):
                continue
            middle_lows = [x for x in lows if a[0] < x[0] < last[0]]
            if not middle_lows:
                continue
            valley = min(x[1] for x in middle_lows)
            if min(a[1], last[1]) - valley >= atr_value * 0.25:
                patterns.append("قمتان")
                break

    # Inverse head-and-shoulders uses three pivot lows: a lower middle head
    # and two approximately equal shoulders.
    if len(recent_lows) >= 3:
        a, b, c = recent_lows[-3:]
        if (b[1] < a[1] - atr_value * 0.25 and
                b[1] < c[1] - atr_value * 0.25 and
                abs(a[1] - c[1]) <= bottom_tol and
                a[0] < b[0] < c[0]):
            patterns.append("رأس وكتف مقلوب")

    # A double bottom is two similar pivot lows separated by a confirmed
    # pivot high. Reject the shape if an intervening pivot low makes a
    # materially lower low (the inverse head-and-shoulders case).
    if len(recent_lows) >= 2:
        first, last = recent_lows[:-1], recent_lows[-1]
        for a in reversed(first):
            if abs(a[1] - last[1]) > bottom_tol:
                continue
            if last[0] <= a[0]:
                continue
            middle_lows = [x for x in recent_lows
                           if a[0] < x[0] < last[0]]
            if any(x[1] < max(a[1], last[1]) + atr_value * 0.25
                   for x in middle_lows):
                continue
            middle_highs = [x for x in highs if a[0] < x[0] < last[0]]
            if not middle_highs:
                continue
            peak = max(x[1] for x in middle_highs)
            if peak - max(a[1], last[1]) >= atr_value * 0.25:
                patterns.append("قاعان")
                break

    # Triangle: converging recent pivot highs and lows.
    if len(recent_highs) >= 3 and len(recent_lows) >= 3:
        h_slope = (recent_highs[-1][1] - recent_highs[-3][1]) / max(
            1, recent_highs[-1][0] - recent_highs[-3][0])
        l_slope = (recent_lows[-1][1] - recent_lows[-3][1]) / max(
            1, recent_lows[-1][0] - recent_lows[-3][0])
        if h_slope < -atr_value * 0.015 and l_slope > atr_value * 0.015:
            patterns.append("مثلث متماثل")
        elif abs(h_slope) <= atr_value * 0.015 and l_slope > atr_value * 0.015:
            patterns.append("مثلث صاعد")
        elif h_slope < -atr_value * 0.015 and abs(l_slope) <= atr_value * 0.015:
            patterns.append("مثلث هابط")

    # Flag / pennant approximation: strong preceding impulse then compact pullback.
    if len(bars) >= 12:
        impulse = bars[-8]["close"] - bars[-12]["open"]
        recent_span = max(x["high"] for x in bars[-5:]) - min(x["low"] for x in bars[-5:])
        if abs(impulse) >= 2.5 * atr_value and recent_span <= 2.8 * atr_value:
            if impulse > 0:
                patterns.append("علم صاعد محتمل")
            else:
                patterns.append("علم هابط محتمل")

    previous = bars[-2]
    latest = bars[-1]
    prior_high = max(x["high"] for x in bars[-21:-2])
    prior_low = min(x["low"] for x in bars[-21:-2])
    sweep = None
    if latest["high"] > prior_high and latest["close"] < prior_high:
        sweep = "سحب سيولة أعلى القمة ثم إغلاق أسفلها"
    elif latest["low"] < prior_low and latest["close"] > prior_low:
        sweep = "سحب سيولة أسفل القاع ثم إغلاق أعلاه"

    breakout = None
    if latest["close"] > prior_high and previous["close"] <= prior_high:
        breakout = "اختراق صاعد"
    elif latest["close"] < prior_low and previous["close"] >= prior_low:
        breakout = "اختراق هابط"

    # A retest is only reported after a completed close beyond the level and
    # a later completed candle returning to it without closing back through.
    retest = None
    for i in range(max(1, len(bars)-5), len(bars)-1):
        level_hi = max(x["high"] for x in bars[max(0, i-20):i])
        level_lo = min(x["low"] for x in bars[max(0, i-20):i])
        base, test = bars[i], bars[i+1]
        if base["close"] > level_hi and test["low"] <= level_hi + tolerance and test["close"] > level_hi:
            retest = "إعادة اختبار صاعدة ناجحة"
        elif base["close"] < level_lo and test["high"] >= level_lo - tolerance and test["close"] < level_lo:
            retest = "إعادة اختبار هابطة ناجحة"

    demand = _zone_before_impulse(bars, 1, atr_value)
    supply = _zone_before_impulse(bars, -1, atr_value)
    score = 0.0
    if sweep and "أعلى القمة" in sweep:
        score -= 0.65
    elif sweep and "أسفل القاع" in sweep:
        score += 0.65
    if breakout == "اختراق صاعد":
        score += 0.45
    elif breakout == "اختراق هابط":
        score -= 0.45
    if retest and "صاعدة" in retest:
        score += 0.35
    elif retest and "هابطة" in retest:
        score -= 0.35
    bullish_patterns = {"قاعان", "رأس وكتف مقلوب", "مثلث صاعد", "علم صاعد محتمل"}
    bearish_patterns = {"قمتان", "رأس وكتف", "مثلث هابط", "علم هابط محتمل"}
    if any(pattern in bullish_patterns for pattern in patterns):
        score += 0.25
    if any(pattern in bearish_patterns for pattern in patterns):
        score -= 0.25
    if support and abs(price - support["price"]) <= tolerance:
        score += 0.12
    if resistance and abs(price - resistance["price"]) <= tolerance:
        score -= 0.12
    if demand and demand["low"] - tolerance <= price <= demand["high"] + tolerance:
        score += 0.12
    if supply and supply["low"] - tolerance <= price <= supply["high"] + tolerance:
        score -= 0.12
    score = max(-1.0, min(1.0, score))

    return {
        "ready": True, "score": score, "patterns": patterns,
        "support": support["price"] if support else None,
        "resistance": resistance["price"] if resistance else None,
        "swing_high": highs[-1][1] if highs else None,
        "swing_low": lows[-1][1] if lows else None,
        "sweep": sweep, "breakout": breakout, "false_breakout": sweep, "retest": retest,
        "demand": demand, "supply": supply,
    }
