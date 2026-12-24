"""Deterministic directional signal selection for the 5m BTCUSDT alert bot.

The score is a technical ranking, not a calibrated probability.  A direction is
always selected when the scheduler has a candle context; low-information cases
are explicitly labelled as very low confidence.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import isfinite


@dataclass(frozen=True)
class DirectionalSignal:
    direction: str
    confidence: str
    confidence_label: str
    basis: str
    decision_path: str = "composite"
    fallback_stage: str = "not_used"
    input_score: float = 0.0
    fallback_score: float = 0.0
    trend5_sign: int = 0
    trend15_sign: int = 0
    momentum_bps: float = 0.0
    momentum_sign: int = 0
    candle_body_bps: float = 0.0
    candle_body_sign: int = 0
    fallback_direction: int = 0

    def diagnostics(self):
        """Return JSON-safe decision trace without changing the chosen signal."""
        return {
            "resolver_decision_path": self.decision_path,
            "resolver_fallback_stage": self.fallback_stage,
            "resolver_input_score": self.input_score,
            "resolver_fallback_score": self.fallback_score,
            "resolver_trend5_sign": self.trend5_sign,
            "resolver_trend15_sign": self.trend15_sign,
            "resolver_momentum_bps": self.momentum_bps,
            "resolver_momentum_sign": self.momentum_sign,
            "resolver_candle_body_bps": self.candle_body_bps,
            "resolver_candle_body_sign": self.candle_body_sign,
            "resolver_last_nonflat_direction": self.fallback_direction,
        }



def completed_candles(candles):
    """Return only fully closed candles, preserving their original order."""
    return [candle for candle in candles if bool(candle.get("closed", False))]


def _sign(value: float, epsilon: float = 1e-12) -> int:
    if value > epsilon:
        return 1
    if value < -epsilon:
        return -1
    return 0


def resolve_direction(
    score: float,
    trend5: int = 0,
    trend15: int = 0,
    momentum_bps: float = 0.0,
    candle_body_bps: float = 0.0,
    fallback_direction: int = 0,
) -> DirectionalSignal:
    """Choose UP/DOWN from the live score, then a transparent fallback stack."""
    score = float(score) if isfinite(float(score)) else 0.0
    momentum_bps = float(momentum_bps) if isfinite(float(momentum_bps)) else 0.0
    candle_body_bps = float(candle_body_bps) if isfinite(float(candle_body_bps)) else 0.0

    trend5_sign = _sign(float(trend5))
    trend15_sign = _sign(float(trend15))
    momentum_sign = _sign(momentum_bps)
    candle_body_sign = _sign(candle_body_bps)
    fallback_score = (
        0.45 * trend5_sign +
        0.35 * trend15_sign +
        0.20 * momentum_sign
    )
    last_nonflat_sign = _sign(float(fallback_direction))

    if abs(score) >= 0.08:
        direction_sign = _sign(score)
        basis = "المحصلة الفنية متعددة العوامل"
        strength = abs(score)
        decision_path = "composite"
        fallback_stage = "not_used"
    else:
        # When the composite is nearly neutral, prefer aligned trend and
        # short-horizon momentum rather than forcing a high-confidence call.
        direction_sign = _sign(fallback_score)
        basis = "ترجيح الاتجاه والزخم بسبب حياد المحصلة"
        strength = abs(fallback_score) * 0.25
        decision_path = "fallback"
        fallback_stage = "trend_momentum"

        if direction_sign == 0 and abs(candle_body_bps) > 0.05:
            direction_sign = candle_body_sign
            basis = "اتجاه جسم الشمعة الحالية كحل احتياطي"
            strength = min(0.12, abs(candle_body_bps) / 10.0)
            fallback_stage = "candle_body"

        if direction_sign == 0 and fallback_direction:
            direction_sign = last_nonflat_sign
            basis = "اتجاه آخر شمعة غير مسطحة؛ ترجيح احتياطي ضعيف"
            strength = 0.0
            fallback_stage = "last_nonflat_candle"

        if direction_sign == 0:
            # The user-facing alert contract requires UP or DOWN even when
            # the feed contains no directional information. Make that forced
            # fallback explicit and keep its confidence at the minimum.
            direction_sign = 1
            basis = "اختيار اضطراري صعود بسبب غياب الإشارة؛ لا توجد أفضلية مثبتة"
            strength = 0.0
            fallback_stage = "forced_up_no_direction"

    if strength >= 0.32:
        confidence, confidence_label = "مرتفع نسبياً", "قوي نسبياً"
    elif strength >= 0.16:
        confidence, confidence_label = "متوسط", "متوسط"
    else:
        confidence, confidence_label = "منخفض", "ضعيف"

    return DirectionalSignal(
        direction="UP" if direction_sign > 0 else "DOWN",
        confidence=confidence,
        confidence_label=confidence_label,
        basis=basis,
        decision_path=decision_path,
        fallback_stage=fallback_stage,
        input_score=score,
        fallback_score=fallback_score,
        trend5_sign=trend5_sign,
        trend15_sign=trend15_sign,
        momentum_bps=momentum_bps,
        momentum_sign=momentum_sign,
        candle_body_bps=candle_body_bps,
        candle_body_sign=candle_body_sign,
        fallback_direction=last_nonflat_sign,
    )


def candle_fallback(candles5, candles15=()):
    """Derive a low-information direction from available candle history."""
    if not candles5:
        return resolve_direction(0.0)

    closes = [float(c["close"]) for c in candles5]
    current = candles5[-1]
    body = (
        (float(current["close"]) / float(current["open"]) - 1.0) * 10000.0
        if float(current["open"]) else 0.0
    )
    momentum = (
        (closes[-1] / closes[-4] - 1.0) * 10000.0
        if len(closes) >= 4 and closes[-4] else 0.0
    )

    def ema(values, period):
        if not values:
            return 0.0
        alpha = 2.0 / (period + 1.0)
        result = values[0]
        for value in values[1:]:
            result = alpha * value + (1.0 - alpha) * result
        return result

    trend5 = _sign(ema(closes[-80:], 9) - ema(closes[-80:], 21))
    closes15 = [float(c["close"]) for c in candles15]
    trend15 = (
        _sign(ema(closes15[-80:], 20) - ema(closes15[-80:], 50))
        if len(closes15) >= 50 else 0
    )
    last_nonflat = 0
    for candle in reversed(candles5):
        candle_open = float(candle.get("open", 0.0))
        candle_close = float(candle.get("close", 0.0))
        if candle_close > candle_open:
            last_nonflat = 1
            break
        if candle_close < candle_open:
            last_nonflat = -1
            break

    return resolve_direction(
        0.0, trend5=trend5, trend15=trend15,
        momentum_bps=momentum, candle_body_bps=body,
        fallback_direction=last_nonflat,
    )


def next_preclose_target(now_seconds: float, lead_seconds: int, interval_seconds: int = 300):
    """Return (target candle open in ms, alert wall-clock time in seconds)."""
    now_seconds = float(now_seconds)
    interval_seconds = int(interval_seconds)
    lead_seconds = max(1, min(interval_seconds - 1, int(lead_seconds)))
    target_open = (int(now_seconds // interval_seconds) + 1) * interval_seconds
    fire_at = target_open - lead_seconds
    if fire_at <= now_seconds:
        target_open += interval_seconds
        fire_at += interval_seconds
    return int(target_open * 1000), float(fire_at)
