#!/usr/bin/env python3
"""Deeper, non-causal diagnostics for a joined BTC 5m prediction audit CSV.

The input CSV is produced by audit_history.py. This tool never changes that
input, never accesses exchange APIs, and never submits or simulates orders.
It reports associations and per-row context, not causal explanations.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

DIRECTIONAL = {"correct", "incorrect"}
NUMERIC_FEATURES = (
    "trend5", "trend15", "rsi", "adx", "delta", "ofi", "obi",
    "structure_score", "relvol", "atr_pct", "oi60", "pullback",
    "basis_bps", "micro_bps", "spread_bps", "flow_quote",
    "absorption", "liq_events", "long_liq", "short_liq",
    "resolver_input_score", "resolver_fallback_score",
    "resolver_trend5_sign", "resolver_trend15_sign",
    "resolver_momentum_bps", "resolver_momentum_sign",
    "resolver_candle_body_bps", "resolver_candle_body_sign",
    "resolver_last_nonflat_direction",
)


def finite_float(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def parse_features(value):
    try:
        decoded = json.loads(value or "{}")
    except (TypeError, ValueError, json.JSONDecodeError):
        return {}
    return decoded if isinstance(decoded, dict) else {}


def load_audit_csv(path):
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"Input audit CSV not found: {path}")
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        required = {"direction", "actual_candle", "audit_outcome", "score", "features_json"}
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise ValueError("Input CSV missing required columns: " + ", ".join(sorted(missing)))
        rows = []
        for raw in reader:
            row = dict(raw)
            row["direction"] = str(row.get("direction") or "").strip().upper()
            row["actual_candle"] = str(row.get("actual_candle") or "").strip().upper()
            row["audit_outcome"] = str(row.get("audit_outcome") or "").strip().lower()
            row["score_num"] = finite_float(row.get("score"))
            row["features"] = parse_features(row.get("features_json"))
            row["candle_change_pct_num"] = finite_float(row.get("candle_change_pct"))
            row["atr_pct_num"] = finite_float(row["features"].get("atr_pct"))
            row["atr_move"] = None
            if row["candle_change_pct_num"] is not None and row["atr_pct_num"] and row["atr_pct_num"] > 0:
                row["atr_move"] = abs(row["candle_change_pct_num"]) / row["atr_pct_num"]
            row["move_size"] = classify_move(row["atr_move"])
            row["trend_alignment"] = classify_trend_alignment(row)
            row["flow_alignment"] = classify_flow_alignment(row)
            rows.append(row)
    if not rows:
        raise ValueError("Input audit CSV contains no prediction rows.")
    if not any(row["audit_outcome"] in DIRECTIONAL for row in rows):
        raise ValueError("Input audit CSV contains no evaluated UP/DOWN predictions.")
    return rows


def classify_move(atr_move):
    if atr_move is None:
        return "unknown (ATR unavailable)"
    if atr_move < 0.10:
        return "tiny (<0.10 ATR)"
    if atr_move < 0.35:
        return "small (0.10-0.35 ATR)"
    if atr_move < 0.75:
        return "medium (0.35-0.75 ATR)"
    return "large (>=0.75 ATR)"


def sign_state(value):
    number = finite_float(value)
    if number is None:
        return "missing"
    if number > 0:
        return "up"
    if number < 0:
        return "down"
    return "neutral"


def classify_trend_alignment(row):
    direction = row["direction"]
    if direction not in ("UP", "DOWN"):
        return "not directional"
    expected = "up" if direction == "UP" else "down"
    states = [sign_state(row["features"].get(key)) for key in ("trend5", "trend15")]
    present = [state for state in states if state != "missing"]
    if not present:
        return "missing"
    aligned = sum(state == expected for state in present)
    opposed = sum(state in ("up", "down") and state != expected for state in present)
    if aligned == len(present):
        return "both/timeframes aligned" if len(present) == 2 else "available trend aligned"
    if opposed == len(present):
        return "both/timeframes opposed" if len(present) == 2 else "available trend opposed"
    return "mixed/neutral"


def classify_flow_alignment(row):
    direction = row["direction"]
    if direction not in ("UP", "DOWN"):
        return "not directional"
    expected_sign = 1 if direction == "UP" else -1
    values = [finite_float(row["features"].get(key)) for key in ("obi", "ofi", "delta")]
    present = [value for value in values if value is not None and value != 0]
    if not present:
        return "missing/neutral"
    aligned = sum((1 if value > 0 else -1) == expected_sign for value in present)
    if aligned == len(present):
        return "all available flow aligned"
    if aligned == 0:
        return "all available flow opposed"
    return "mixed flow"


def evaluated(rows):
    return [row for row in rows if row["audit_outcome"] in DIRECTIONAL and row["direction"] in ("UP", "DOWN")]


def hit_stats(group):
    n = len(group)
    correct = sum(row["audit_outcome"] == "correct" for row in group)
    incorrect = n - correct
    return n, correct, incorrect, (100.0 * correct / n if n else None)


def score_band(score):
    if score is None:
        return "missing"
    value = abs(score)
    if value < 0.10:
        return "0.00-0.10"
    if value < 0.20:
        return "0.10-0.20"
    if value < 0.30:
        return "0.20-0.30"
    if value < 0.40:
        return "0.30-0.40"
    if value < 0.50:
        return "0.40-0.50"
    return "0.50+"


def categorical_value(row, category):
    features = row["features"]
    if category == "predicted_direction":
        return row["direction"]
    if category == "score_band":
        return score_band(row["score_num"])
    if category == "decision_path":
        saved = features.get("resolver_decision_path")
        if saved:
            return str(saved)
        score = row["score_num"]
        return "fallback (legacy trace unavailable)" if score is not None and abs(score) < 0.08 else (
            "composite (>=0.08)" if score is not None else "missing score"
        )
    if category == "fallback_stage":
        saved = features.get("resolver_fallback_stage")
        if saved:
            return str(saved)
        score = row["score_num"]
        basis = str(features.get("signal_basis") or "")
        if score is not None and abs(score) >= 0.08:
            return "not_used (composite; legacy trace)"
        if "ترجيح الاتجاه والزخم بسبب حياد المحصلة" in basis:
            return "trend_momentum (legacy; component values not saved)"
        if "جسم الشمعة" in basis:
            return "candle_body (legacy; component values not saved)"
        if "آخر شمعة" in basis:
            return "last_nonflat_candle (legacy)"
        if "اضطراري" in basis:
            return "forced_up_no_direction (legacy)"
        return "legacy fallback stage unavailable"
    if category in ("trend_alignment", "flow_alignment", "move_size"):
        return row[category]
    if category == "signal_basis":
        return str(features.get("signal_basis") or "not saved")
    if category == "confidence":
        return str(features.get("confidence_label") or features.get("confidence") or "not saved")
    if category in ("liquidity_sweep", "breakout", "retest"):
        return str(features.get(category) or "none/not saved")
    raise ValueError(f"Unknown category: {category}")


def quantile_cutpoints(values, parts=5):
    clean = sorted(value for value in values if value is not None)
    if len(clean) < parts:
        return []
    cuts = []
    for index in range(1, parts):
        position = index * (len(clean) - 1) / parts
        lower = math.floor(position)
        upper = math.ceil(position)
        cut = clean[lower] + (clean[upper] - clean[lower]) * (position - lower)
        if not cuts or cut > cuts[-1]:
            cuts.append(cut)
    return cuts


def quantile_label(value, cuts):
    if value is None:
        return "missing"
    for index, cut in enumerate(cuts, start=1):
        if value <= cut:
            return f"Q{index}"
    return f"Q{len(cuts) + 1}"


def auc_probability(correct_values, incorrect_values):
    """P(correct value > incorrect value), with half credit for ties."""
    if not correct_values or not incorrect_values:
        return None
    wins = ties = 0
    for good in correct_values:
        for bad in incorrect_values:
            if good > bad:
                wins += 1
            elif good == bad:
                ties += 1
    return (wins + 0.5 * ties) / (len(correct_values) * len(incorrect_values))


def wilson_interval(successes, total, z=1.959963984540054):
    if total <= 0:
        return None
    proportion = successes / total
    denominator = 1.0 + (z * z / total)
    center = (proportion + z * z / (2.0 * total)) / denominator
    radius = (z * math.sqrt(
        proportion * (1.0 - proportion) / total + z * z / (4.0 * total * total)
    ) / denominator)
    return max(0.0, center - radius), min(1.0, center + radius)


def pearson(values, labels):
    if len(values) < 3:
        return None
    mean_x = statistics.mean(values)
    mean_y = statistics.mean(labels)
    dx = [value - mean_x for value in values]
    dy = [value - mean_y for value in labels]
    denom_x = math.sqrt(sum(value * value for value in dx))
    denom_y = math.sqrt(sum(value * value for value in dy))
    if not denom_x or not denom_y:
        return None
    return sum(x * y for x, y in zip(dx, dy)) / (denom_x * denom_y)


def group_rows(rows, key_fn):
    groups = defaultdict(list)
    for row in rows:
        groups[key_fn(row)].append(row)
    return groups


def build_diagnostics(rows):
    decided = evaluated(rows)
    if not decided:
        raise ValueError("No directional evaluated rows.")
    group_records = []
    lines = [
        "BTC FUTURES AI V2 — DEEP ERROR DIAGNOSTICS",
        "Associations only: this report does not establish causal reasons for errors.",
        f"Input rows: {len(rows)}",
        f"Evaluated directional rows: {len(decided)}",
    ]
    overall = hit_stats(decided)
    lines.append(f"Overall: n={overall[0]}, correct={overall[1]}, incorrect={overall[2]}, hit_rate={overall[3]:.2f}%")
    interval = wilson_interval(overall[1], overall[0])
    lines.append(f"95% Wilson interval for hit rate: {100*interval[0]:.2f}% to {100*interval[1]:.2f}%")
    predicted = Counter(row["direction"] for row in decided)
    actual = Counter(row["actual_candle"] for row in decided)
    lines += ["", "CONFUSION MATRIX (predicted rows by actual candle):"]
    for direction in ("UP", "DOWN"):
        lines.append(f"predicted {direction}: actual UP={sum(r['actual_candle']=='UP' for r in decided if r['direction']==direction)}, "
                     f"actual DOWN={sum(r['actual_candle']=='DOWN' for r in decided if r['direction']==direction)}")
    lines.append(f"Predicted mix: UP={predicted['UP']} ({100*predicted['UP']/len(decided):.1f}%), DOWN={predicted['DOWN']} ({100*predicted['DOWN']/len(decided):.1f}%)")
    lines.append(f"Actual candle mix: UP={actual['UP']}, DOWN={actual['DOWN']}")
    lines.append(f"Always-UP baseline on this sample: {100.0 * actual['UP'] / len(decided):.2f}%")
    lines.append(f"Always-DOWN baseline on this sample: {100.0 * actual['DOWN'] / len(decided):.2f}%")

    lines += ["", "ERRORS BY CANDLE MOVE SIZE (|candle body| / saved ATR):"]
    for label, group in sorted(group_rows(decided, lambda r: r["move_size"]).items()):
        n, good, bad, rate = hit_stats(group)
        lines.append(f"{label}: n={n}, correct={good}, incorrect={bad}, hit_rate={rate:.2f}%")
        group_records.append(("move_size", label, n, good, bad, rate))

    categorical = (
        "predicted_direction", "decision_path", "fallback_stage", "score_band",
        "trend_alignment", "flow_alignment", "signal_basis", "confidence",
        "liquidity_sweep", "breakout", "retest",
    )
    lines += ["", "CONTEXT GROUPS:"]
    for category in categorical:
        lines.append(f"[{category}]")
        groups = group_rows(decided, lambda row, c=category: categorical_value(row, c))
        for label, group in sorted(groups.items(), key=lambda item: item[0]):
            n, good, bad, rate = hit_stats(group)
            marker = " [small sample]" if n < 8 else ""
            lines.append(f"{label}: n={n}, correct={good}, incorrect={bad}, hit_rate={rate:.2f}%{marker}")
            group_records.append((category, label, n, good, bad, rate))

    lines += ["", "DIRECTION INTERACTIONS (each group is a subset; exploratory):"]
    for axis in ("trend_alignment", "flow_alignment", "move_size"):
        groups = group_rows(decided, lambda row, field=axis: (row["direction"], row[field]))
        for (direction, label), group in sorted(groups.items()):
            n, good, bad, rate = hit_stats(group)
            lines.append(f"{direction} + {label}: n={n}, correct={good}, incorrect={bad}, hit_rate={rate:.2f}%")
            group_records.append((f"direction_x_{axis}", f"{direction} + {label}", n, good, bad, rate))

    # Patterns overlap by design; do not sum their counts.
    pattern_groups = defaultdict(list)
    no_pattern = []
    for row in decided:
        patterns = row["features"].get("patterns")
        if not isinstance(patterns, (list, tuple, set)):
            no_pattern.append(row)
            continue
        names = sorted({str(item).strip() for item in patterns if str(item).strip()})
        if not names:
            no_pattern.append(row)
        for name in names:
            pattern_groups[name].append(row)
    lines += ["", "TECHNICAL PATTERNS (overlapping groups; small samples are exploratory):"]
    if no_pattern:
        n, good, bad, rate = hit_stats(no_pattern)
        lines.append(f"no detected pattern: n={n}, correct={good}, incorrect={bad}, hit_rate={rate:.2f}%")
        group_records.append(("pattern", "no detected pattern", n, good, bad, rate))
    for name, group in sorted(pattern_groups.items()):
        n, good, bad, rate = hit_stats(group)
        lines.append(f"{name}: n={n}, correct={good}, incorrect={bad}, hit_rate={rate:.2f}%" + (" [small sample]" if n < 8 else ""))
        group_records.append(("pattern", name, n, good, bad, rate))

    lines += ["", "NUMERIC FEATURE ASSOCIATIONS (univariate; not causal):"]
    feature_effects = []
    for key in NUMERIC_FEATURES:
        pairs = [(row["features"].get(key), row["audit_outcome"] == "correct") for row in decided]
        pairs = [(number, label) for value, label in pairs if (number := finite_float(value)) is not None]
        good_values = [value for value, is_good in pairs if is_good]
        bad_values = [value for value, is_good in pairs if not is_good]
        if len(pairs) < 10 or not good_values or not bad_values:
            continue
        auc = auc_probability(good_values, bad_values)
        correlation = pearson([value for value, _ in pairs], [1.0 if label else 0.0 for _, label in pairs])
        median_good = statistics.median(good_values)
        median_bad = statistics.median(bad_values)
        feature_effects.append((key, len(pairs), median_good, median_bad, auc, correlation))
        lines.append(f"{key}: n={len(pairs)}, median_correct={median_good:.6g}, median_incorrect={median_bad:.6g}, "
                     f"AUC(correct higher)={auc:.3f}, Pearson(feature,correct)={correlation if correlation is not None else 'n/a'}")
        cuts = quantile_cutpoints([value for value, _ in pairs], parts=5)
        if cuts:
            qgroups = group_rows(pairs, lambda pair: quantile_label(pair[0], cuts))
            for label, group in sorted(qgroups.items()):
                n = len(group)
                good = sum(is_good for _, is_good in group)
                bad = n - good
                rate = 100.0 * good / n if n else None
                lines.append(f"  {label}: n={n}, correct={good}, incorrect={bad}, hit_rate={rate:.2f}%")
                group_records.append((f"feature:{key}", label, n, good, bad, rate))
    feature_effects.sort(key=lambda item: abs(item[4] - 0.5), reverse=True)
    if feature_effects:
        lines += ["", "FEATURES WITH LARGEST UNIVARIATE SEPARATION (ranking only; not feature importance):"]
        for key, n, med_good, med_bad, auc, corr in feature_effects[:8]:
            lines.append(f"{key}: n={n}, AUC={auc:.3f}, median correct={med_good:.5g}, incorrect={med_bad:.5g}")

    lines += ["", "PAPER MODEL BY DIRECTIONAL OUTCOME (descriptive only):"]
    for outcome in ("correct", "incorrect"):
        group = [row for row in decided if row["audit_outcome"] == outcome]
        net = [finite_float(row.get("paper_trade_net_bps")) for row in group]
        net = [value for value in net if value is not None]
        reasons = Counter(str(row.get("paper_exit_reason") or "not recorded") for row in group)
        avg_net = statistics.mean(net) if net else None
        lines.append(f"{outcome}: n={len(group)}, paper rows with net={len(net)}, mean net bps={avg_net:.3f}" if avg_net is not None
                     else f"{outcome}: n={len(group)}, no numeric paper net values")
        lines.append("  exit reasons: " + ", ".join(f"{key}={value}" for key, value in sorted(reasons.items())))

    lines += ["", "DATA QUALITY / TIMING:"]
    targets = []
    for row in rows:
        raw = row.get("target_open_utc")
        try:
            targets.append(datetime.fromisoformat(raw.replace("Z", "+00:00")))
        except (AttributeError, TypeError, ValueError):
            continue
    if targets:
        sorted_targets = sorted(targets)
        duplicate_count = len(sorted_targets) - len(set(sorted_targets))
        unique_targets = sorted(set(sorted_targets))
        non_five_minute_gaps = sum(
            (right - left).total_seconds() != 300
            for left, right in zip(unique_targets, unique_targets[1:])
        )
        lines.append(f"unique target candles={len(unique_targets)}, duplicate target rows={duplicate_count}, non-5m gaps={non_five_minute_gaps}")
    else:
        lines.append("target timestamps unavailable")
    lines.append(f"flat rows={sum(row['audit_outcome']=='flat' for row in rows)}, pending rows={sum(row['audit_outcome']=='pending' for row in rows)}, missing candle rows={sum(row['audit_outcome']=='missing_candle' for row in rows)}")
    lines.append("Flags and groups are descriptive; no group result should be used as a new trading rule without a separate out-of-sample test.")

    return "\n".join(lines), group_records, decided


def write_outputs(rows, prefix):
    summary_path = Path(f"{prefix}.txt")
    groups_path = Path(f"{prefix}_groups.csv")
    wrong_path = Path(f"{prefix}_wrong_predictions.csv")
    destinations = (summary_path, groups_path, wrong_path)
    existing = [str(path) for path in destinations if path.exists()]
    if existing:
        raise FileExistsError("Refusing to overwrite existing output(s): " + ", ".join(existing))

    summary, group_records, decided = build_diagnostics(rows)
    wrong = [row for row in decided if row["audit_outcome"] == "incorrect"]
    with summary_path.open("w", encoding="utf-8") as handle:
        handle.write(summary + "\n")

    with groups_path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.writer(handle)
        writer.writerow(("group_type", "group", "n", "correct", "incorrect", "hit_rate_pct"))
        for record in group_records:
            writer.writerow(record)

    fields = [
        "target_open_utc", "created_utc", "direction", "actual_candle", "score",
        "candle_change_pct", "audit_outcome", "paper_trade_net_bps", "paper_exit_reason",
        "paper_hold_bars", "move_size", "atr_move", "decision_path", "trend_alignment",
        "flow_alignment", "signal_basis", "confidence", "patterns", "rsi", "adx",
        "trend5", "trend15", "obi", "ofi", "delta", "relvol", "atr_pct",
        "structure_score", "resolver_decision_path", "resolver_fallback_stage",
        "resolver_input_score", "resolver_fallback_score", "resolver_trend5_sign",
        "resolver_trend15_sign", "resolver_momentum_bps", "resolver_momentum_sign",
        "resolver_candle_body_bps", "resolver_candle_body_sign",
        "resolver_last_nonflat_direction", "report_text",
    ]
    with wrong_path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in wrong:
            features = row["features"]
            score = row["score_num"]
            output = dict(row)
            output["decision_path"] = "fallback" if score is not None and abs(score) < 0.08 else "composite"
            output["signal_basis"] = features.get("signal_basis", "")
            output["confidence"] = features.get("confidence_label", features.get("confidence", ""))
            output["resolver_decision_path"] = features.get("resolver_decision_path", "legacy/not saved")
            output["resolver_fallback_stage"] = categorical_value(row, "fallback_stage")
            output["patterns"] = " | ".join(str(value) for value in features.get("patterns", []) if str(value).strip()) if isinstance(features.get("patterns"), (list, tuple, set)) else ""
            for key in NUMERIC_FEATURES:
                output[key] = finite_float(features.get(key))
            output["atr_move"] = row["atr_move"]
            writer.writerow(output)
    return summary_path, groups_path, wrong_path


def main(argv=None):
    parser = argparse.ArgumentParser(description="Deep diagnostics for audit_history.py joined CSV")
    parser.add_argument("--input", default="audit_joined.csv", help="Input CSV from audit_history.py")
    parser.add_argument("--prefix", default="error_diagnostics", help="Unique output filename prefix; existing files are never overwritten")
    args = parser.parse_args(argv)
    rows = load_audit_csv(args.input)
    summary, groups, wrong = write_outputs(rows, args.prefix)
    incorrect_count = sum(row["audit_outcome"] == "incorrect" for row in evaluated(rows))
    print(f"Loaded {len(rows)} rows; evaluated {len(evaluated(rows))}; incorrect {incorrect_count}.")
    print(f"Saved: {summary}")
    print(f"Saved: {groups}")
    print(f"Saved: {wrong}")
    print("Input CSV was not modified. Results describe associations, not causes or live profitability.")


if __name__ == "__main__":
    main()
