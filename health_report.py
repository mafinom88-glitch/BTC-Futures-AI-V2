"""Operator-facing runtime health diagnostics for the Telegram bot.

This module only formats observed runtime facts. It does not change the signal
score or infer market direction from feed availability.
"""
from __future__ import annotations


def _age_seconds(timestamp_ms, now_ms):
    try:
        timestamp_ms = int(timestamp_ms or 0)
        now_ms = int(now_ms)
    except (TypeError, ValueError, OverflowError):
        return None
    if timestamp_ms <= 0:
        return None
    return max(0.0, (now_ms - timestamp_ms) / 1000.0)


def _age_label(age):
    return "غير متاح" if age is None else f"{age:.1f} ثانية"


def _is_fresh(age, limit_seconds):
    return age is not None and age <= limit_seconds


def _state_label(connected, fresh):
    return "سليم" if connected and fresh else "متأخر/غير متاح"


def _uptime_label(startup_ms, now_ms):
    age = _age_seconds(startup_ms, now_ms)
    if age is None:
        return "غير متاح"
    seconds = int(age)
    days, seconds = divmod(seconds, 86400)
    hours, seconds = divmod(seconds, 3600)
    minutes, seconds = divmod(seconds, 60)
    if days:
        return f"{days} يوم {hours} ساعة"
    if hours:
        return f"{hours} ساعة {minutes} دقيقة"
    if minutes:
        return f"{minutes} دقيقة {seconds} ثانية"
    return f"{seconds} ثانية"


def format_runtime_health(snapshot):
    """Format a privacy-safe Arabic health report from a runtime snapshot."""
    now_ms = int(snapshot.get("now_ms") or 0)
    market_age = _age_seconds(snapshot.get("last_market_message_ms"), now_ms)
    trade_age = _age_seconds(snapshot.get("last_agg_trade_ms"), now_ms)
    kline5_age = _age_seconds(snapshot.get("last_5m_kline_ms"), now_ms)
    kline15_age = _age_seconds(snapshot.get("last_15m_kline_ms"), now_ms)
    mark_age = _age_seconds(snapshot.get("last_mark_update_ms"), now_ms)
    oi_age = _age_seconds(snapshot.get("last_oi_update_ms"), now_ms)
    depth_age = _age_seconds(snapshot.get("last_depth_event_ms"), now_ms)

    market_ok = bool(snapshot.get("market_ws_connected")) and _is_fresh(market_age, 15)
    trade_ok = _is_fresh(trade_age, 15)
    kline5_ok = _is_fresh(kline5_age, 15)
    kline15_ok = _is_fresh(kline15_age, 45)
    mark_ok = _is_fresh(mark_age, 15)
    oi_ok = _is_fresh(oi_age, 35)
    book_ok = (
        bool(snapshot.get("book_synced"))
        and _is_fresh(depth_age, 2.5)
    )

    lines = [
        "🩺 فحص صحة BTC Futures AI V2",
        f"مدة التشغيل: {_uptime_label(snapshot.get('startup_ms'), now_ms)}",
        "",
        "اتصالات وتدفقات السوق:",
        f"WebSocket السوق: {_state_label(bool(snapshot.get('market_ws_connected')), _is_fresh(market_age, 15))} | آخر رسالة: {_age_label(market_age)}",
        f"AggTrades: {'سليم' if trade_ok else 'متأخر/غير متاح'} | آخر صفقة: {_age_label(trade_age)}",
        f"شموع 5m: {'سليم' if kline5_ok else 'متأخر/غير متاح'} | آخر تحديث: {_age_label(kline5_age)}",
        f"شموع 15m: {'سليم' if kline15_ok else 'متأخر/غير متاح'} | آخر تحديث: {_age_label(kline15_age)}",
        f"Mark Price: {'سليم' if mark_ok else 'متأخر/غير متاح'} | آخر تحديث: {_age_label(mark_age)}",
        f"Open Interest: {'سليم' if oi_ok else 'متأخر/غير متاح'} | آخر تحديث: {_age_label(oi_age)}",
        f"WebSocket العمق: {'متصل' if snapshot.get('public_ws_connected') else 'غير متصل'} | إعادة الاتصال: {int(snapshot.get('public_ws_reconnects') or 0)}",
        f"دفتر الأوامر: {'متزامن وحديث' if book_ok else 'غير متزامن أو قديم'} | آخر تحديث: {_age_label(depth_age)}",
        f"فجوات تسلسل الدفتر: {int(snapshot.get('book_gap_count') or 0)}",
        f"طابور العمق: {int(snapshot.get('depth_queue_size') or 0)} / {int(snapshot.get('depth_queue_capacity') or 0)}",
        "",
        "حجم البيانات المتاحة:",
        f"شموع محفوظة: 5m={int(snapshot.get('candles_5m_count') or 0)} | 15m={int(snapshot.get('candles_15m_count') or 0)}",
        f"صفقات AggTrades في الذاكرة: {int(snapshot.get('trade_samples') or 0)}",
        f"عينات Open Interest: {int(snapshot.get('oi_samples') or 0)}",
        f"المشتركون النشطون: {int(snapshot.get('subscriber_count') or 0)}",
    ]

    if snapshot.get("db_error"):
        lines.append("قاعدة البيانات: تعذر قراءة الإحصاءات")
    else:
        lines.append(
            "قاعدة البيانات 5m: "
            f"{int(snapshot.get('db_predictions_5m') or 0)} توقع | "
            f"{int(snapshot.get('db_pending_5m') or 0)} غير محسوم"
        )

    warnings = []
    if not snapshot.get("market_ws_connected"):
        warnings.append("اتصال WebSocket السوق غير نشط.")
    elif not _is_fresh(market_age, 15):
        warnings.append("رسائل WebSocket السوق قديمة.")
    if not trade_ok:
        warnings.append("تدفق AggTrades قديم أو لم تصل بياناته بعد.")
    if not kline5_ok:
        warnings.append("تحديث شموع 5m قديم؛ تحقق من تدفق السوق.")
    if not kline15_ok:
        warnings.append("تحديث شموع 15m قديم؛ سياق الفريم الأعلى قد لا يكون محدثاً.")
    if not mark_ok:
        warnings.append("Mark Price غير محدث.")
    if not oi_ok:
        warnings.append("Open Interest لم يُحدّث خلال المهلة المتوقعة.")
    if not snapshot.get("public_ws_connected"):
        warnings.append("اتصال دفتر الأوامر غير نشط.")
    if not book_ok:
        warnings.append("بيانات دفتر الأوامر غير متزامنة أو تجاوز عمرها 2.5 ثانية.")
    capacity = int(snapshot.get("depth_queue_capacity") or 0)
    queue_size = int(snapshot.get("depth_queue_size") or 0)
    if capacity > 0 and queue_size >= capacity * 0.8:
        warnings.append("طابور العمق يقترب من الامتلاء؛ راقب إعادة مزامنة الدفتر.")
    if snapshot.get("db_error"):
        warnings.append("تعذر قراءة إحصاءات SQLite.")
    if not snapshot.get("candles_ready"):
        warnings.append("عدد الشموع لا يكفي لتحليل المؤشرات الكامل؛ قد يُستخدم التحليل الاحتياطي.")

    lines += ["", "التقييم العام:"]
    if warnings:
        lines.append(f"يوجد {len(warnings)} تنبيه/تنبيهات:")
        lines.extend(f"• {item}" for item in warnings)
    else:
        lines.append("لا توجد مؤشرات تأخر في مصادر البيانات التي يراقبها هذا الفحص.")

    lines += [
        "",
        "ملاحظة: هذا فحص لصحة الاتصالات والبيانات فقط؛ لا يقيس دقة التوقع ولا يثبت الربحية.",
        "التداول الآلي: معطل.",
    ]
    return "\n".join(lines)
