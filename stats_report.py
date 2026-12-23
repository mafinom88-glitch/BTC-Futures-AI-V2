"""Formatting helpers for timeframe-specific prediction statistics."""


def format_prediction_stats(rows):
    """Format performance statistics for the active 5m signal strategy only.

    Rows are (direction, outcome, timeframe) tuples from the predictions table.
    Legacy records from other timeframes are deliberately excluded.
    """
    selected = [
        (str(direction).upper(), outcome)
        for direction, outcome, timeframe in rows
        if timeframe == "5m"
    ]

    total = sum(outcome is not None for _, outcome in selected)
    correct = sum(outcome == "correct" for _, outcome in selected)
    incorrect = sum(outcome == "incorrect" for _, outcome in selected)
    flat = sum(outcome == "flat" for _, outcome in selected)
    skipped = sum(outcome == "skipped" for _, outcome in selected)

    up_rows = [
        outcome for direction, outcome in selected
        if direction == "UP" and outcome in ("correct", "incorrect")
    ]
    down_rows = [
        outcome for direction, outcome in selected
        if direction == "DOWN" and outcome in ("correct", "incorrect")
    ]
    decided = len(up_rows) + len(down_rows)
    accuracy = f"{100 * correct / decided:.1f}%" if decided else "غير متاح"
    up_correct = sum(outcome == "correct" for outcome in up_rows)
    down_correct = sum(outcome == "correct" for outcome in down_rows)
    up_acc = f"{100 * up_correct / len(up_rows):.1f}%" if up_rows else "غير متاح"
    down_acc = f"{100 * down_correct / len(down_rows):.1f}%" if down_rows else "غير متاح"

    return (
        "📊 إحصائيات BTC Futures AI V2\n"
        "الإطار الزمني: 5m فقط\n"
        f"التوقعات المحسومة: {total}\n"
        f"صحيحة: {correct} | خاطئة: {incorrect}\n"
        f"شموع متعادلة: {flat} | انتظار: {skipped}\n"
        f"دقة إشارات الصعود والهبوط: {accuracy}\n"
        f"دقة الصعود: {up_acc} ({up_correct}/{len(up_rows)})\n"
        f"دقة الهبوط: {down_acc} ({down_correct}/{len(down_rows)})\n\n"
        "الإحصائيات تستبعد سجلات الفريمات القديمة الأخرى، وهي تقييم لاتجاه لون الشمعة فقط."
    )
