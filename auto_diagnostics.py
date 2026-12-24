#!/usr/bin/env python3
"""Generate privacy-filtered diagnostics and publish them on a dedicated Git branch."""
from __future__ import annotations

import argparse
import csv
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DEFAULT_REPORTS_BRANCH = "bot-diagnostics-reports"
SENSITIVE_COLUMNS = {
    "report_text", "chat_id", "telegram_chat_id", "token", "api_key",
    "secret", "password", "authorization",
}
HEALTH_FIELDS = {
    "schema_version", "generated_at_utc", "symbol", "uptime_seconds",
    "candles_5m", "candles_15m", "market_last_message_age_seconds",
    "market_reconnects", "depth_last_message_age_seconds",
    "depth_reconnects", "book_synced", "book_update_age_seconds",
    "book_gap_count", "depth_queue_size", "depth_sync_count",
    "oi_last_success_age_seconds", "prediction_success_count",
    "prediction_failure_count", "missed_preclose_count",
    "last_prediction_age_seconds", "last_prediction_error",
}


def load_env_file(path: Path) -> None:
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def safe_health_snapshot(path: Path) -> dict:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"health_snapshot_available": False}
    if not isinstance(data, dict):
        return {"health_snapshot_available": False}
    safe = {key: data[key] for key in HEALTH_FIELDS if key in data}
    safe["health_snapshot_available"] = True
    return safe


def health_summary(snapshot: dict) -> str:
    if not snapshot.get("health_snapshot_available"):
        return (
            "## حالة التشغيل\n\n"
            "لم يتوفر ملف حالة التشغيل وقت إنشاء التقرير. لا يمكن استنتاج أن البوت "
            "متوقف؛ قد تكون نسخة التشغيل لا تحتوي بعد على كاتب الحالة الدورية.\n"
        )
    warnings = []
    market_age = snapshot.get("market_last_message_age_seconds")
    if isinstance(market_age, (int, float)) and market_age > 60:
        warnings.append(f"تدفق السوق لم يسجل رسالة منذ {market_age:.0f} ثانية.")
    if snapshot.get("book_synced") is False:
        warnings.append("دفتر الأوامر غير متزامن حالياً.")
    depth_age = snapshot.get("depth_last_message_age_seconds")
    if isinstance(depth_age, (int, float)) and depth_age > 10:
        warnings.append(f"آخر رسالة عمق أقدم من {depth_age:.0f} ثانية.")
    prediction_age = snapshot.get("last_prediction_age_seconds")
    if isinstance(prediction_age, (int, float)) and prediction_age > 600:
        warnings.append(f"مر أكثر من {prediction_age / 60:.1f} دقيقة منذ آخر توقع محفوظ.")
    if snapshot.get("prediction_failure_count", 0):
        warnings.append(f"أخطاء دورات التوقع المسجلة: {snapshot.get('prediction_failure_count')}.")
    if snapshot.get("missed_preclose_count", 0):
        warnings.append(f"نوافذ توقع فائتة: {snapshot.get('missed_preclose_count')}.")

    lines = [
        "## حالة التشغيل", "",
        f"- الزوج: {snapshot.get('symbol', 'غير متاح')}",
        f"- مدة التشغيل: {snapshot.get('uptime_seconds', 'غير متاح')} ثانية",
        f"- شموع 5m / 15m: {snapshot.get('candles_5m', '?')} / {snapshot.get('candles_15m', '?')}",
        f"- عمر آخر رسالة سوق: {snapshot.get('market_last_message_age_seconds', 'غير متاح')} ثانية",
        f"- عمر آخر رسالة عمق: {snapshot.get('depth_last_message_age_seconds', 'غير متاح')} ثانية",
        f"- دفتر الأوامر متزامن: {snapshot.get('book_synced', 'غير متاح')}",
        f"- مرات إعادة اتصال السوق / العمق: {snapshot.get('market_reconnects', 0)} / {snapshot.get('depth_reconnects', 0)}",
        f"- مرات مزامنة دفتر الأوامر: {snapshot.get('depth_sync_count', 0)}",
        f"- فجوات تسلسل الدفتر: {snapshot.get('book_gap_count', 0)}",
        f"- توقعات محفوظة: {snapshot.get('prediction_success_count', 0)}",
        f"- دورات توقع فاشلة: {snapshot.get('prediction_failure_count', 0)}",
        f"- نوافذ توقع فائتة: {snapshot.get('missed_preclose_count', 0)}", "",
    ]
    if warnings:
        lines += ["### تنبيهات", ""] + [f"- {item}" for item in warnings] + [""]
    else:
        lines += ["لم تظهر مؤشرات تحذير ضمن الحقول المتاحة وقت أخذ اللقطة.", ""]
    lines.append("هذه لقطة لحظية وليست ضماناً لاستمرار الاتصال بعد وقت التقرير.")
    return "\n".join(lines) + "\n"


def sanitize_csv(source: Path, destination: Path) -> None:
    with source.open("r", newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        fields = [
            field for field in (reader.fieldnames or [])
            if field.casefold() not in SENSITIVE_COLUMNS
            and not field.casefold().endswith(("_token", "_secret", "_password", "_api_key"))
        ]
        with destination.open("w", newline="", encoding="utf-8-sig") as output:
            writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            for row in reader:
                writer.writerow({key: row.get(key, "") for key in fields})


def sanitize_audit_summary(source: Path, destination: Path) -> None:
    lines = source.read_text(encoding="utf-8").splitlines()
    cleaned = [
        "Database: [local SQLite database; not uploaded]"
        if line.startswith("Database:") else line
        for line in lines
    ]
    destination.write_text("\n".join(cleaned) + "\n", encoding="utf-8")


def allocate_run_directory(outbox: Path, timestamp: str) -> Path:
    parent = outbox / timestamp[:8]
    parent.mkdir(parents=True, exist_ok=True)
    candidate = parent / f"run_{timestamp}"
    suffix = 1
    while candidate.exists():
        candidate = parent / f"run_{timestamp}_{suffix}"
        suffix += 1
    candidate.mkdir()
    return candidate


def run_command(args: list[str], cwd: Path) -> subprocess.CompletedProcess:
    return subprocess.run(
        args, cwd=str(cwd), text=True, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, check=False,
    )


def generate_bundle(db_path: Path, health_file: Path, outbox: Path) -> Path:
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_dir = allocate_run_directory(outbox, timestamp)
    health = safe_health_snapshot(health_file)
    audit_ok = False
    analyzer_ok = False
    notes = []

    with tempfile.TemporaryDirectory(prefix="btc_ai_audit_") as name:
        temp = Path(name)
        audit = run_command(
            [sys.executable, str(ROOT / "audit_history.py"), "--db", str(db_path)],
            cwd=temp,
        )
        audit_ok = audit.returncode == 0 and (temp / "audit_summary.txt").is_file()
        if audit_ok:
            sanitize_audit_summary(temp / "audit_summary.txt", run_dir / "audit_summary.txt")
            if (temp / "audit_joined.csv").is_file():
                sanitize_csv(temp / "audit_joined.csv", run_dir / "audit_joined.csv")
            else:
                notes.append("ملف CSV الناتج من التدقيق غير موجود.")

            analyzer = run_command(
                [
                    sys.executable, str(ROOT / "analyze_prediction_errors.py"),
                    "--input", str(temp / "audit_joined.csv"),
                    "--prefix", "automatic_error_diagnostics",
                ],
                cwd=temp,
            )
            analyzer_ok = (
                analyzer.returncode == 0
                and (temp / "automatic_error_diagnostics.txt").is_file()
            )
            if analyzer_ok:
                shutil.copy2(
                    temp / "automatic_error_diagnostics.txt",
                    run_dir / "error_diagnostics.txt",
                )
                for filename in (
                    "automatic_error_diagnostics_groups.csv",
                    "automatic_error_diagnostics_wrong_predictions.csv",
                ):
                    source = temp / filename
                    if source.is_file():
                        target = filename.replace("automatic_error_diagnostics", "error_diagnostics")
                        sanitize_csv(source, run_dir / target)
            else:
                notes.append("تعذر إنشاء التحليل التفصيلي لهذه الدورة.")
        else:
            notes.append("تعذر إكمال التدقيق التاريخي؛ تحقق من قاعدة البيانات واتصال Binance.")

    (run_dir / "runtime_health.json").write_text(
        json.dumps(health, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    health_md = health_summary(health)
    (run_dir / "runtime_health.md").write_text(health_md, encoding="utf-8")
    manifest = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "audit_completed": audit_ok,
        "deep_diagnostics_completed": analyzer_ok,
        "runtime_health_snapshot_available": bool(health.get("health_snapshot_available")),
        "generation_notes": notes,
    }
    (run_dir / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    readme = [
        "# BTC Futures AI V2 — Automatic diagnostics", "",
        f"- Generated UTC: {manifest['generated_at_utc']}",
        f"- Historical audit completed: {audit_ok}",
        f"- Deep error diagnostics completed: {analyzer_ok}",
        f"- Runtime health snapshot available: {manifest['runtime_health_snapshot_available']}", "",
        "## Privacy", "",
        "The bundle excludes the SQLite database, .env, Telegram tokens, subscriber "
        "identifiers, and raw debug logs. Report-text columns are removed from CSV exports.", "",
        "## Interpretation", "",
        "Candle hit rate is not a calibrated probability or proof of a trading edge. "
        "Paper execution metrics are hypothetical, not live fills.", "",
        health_md,
    ]
    if notes:
        readme += ["## Generation notes", ""] + [f"- {item}" for item in notes] + [""]
    (run_dir / "README.md").write_text("\n".join(readme), encoding="utf-8")
    return run_dir


def publish_bundle(bundle_dir: Path, repo_root: Path, branch: str, remote: str = "origin") -> str:
    if not re.fullmatch(r"[A-Za-z0-9._/-]+", branch) or branch.startswith("/") or ".." in branch:
        raise ValueError("Invalid diagnostics branch name.")
    root_result = run_command(["git", "rev-parse", "--show-toplevel"], repo_root)
    if root_result.returncode != 0:
        raise RuntimeError("Current folder is not inside a Git repository.")
    root = Path(root_result.stdout.strip()).resolve()
    fetch = run_command(
        ["git", "fetch", "--no-tags", remote,
         f"refs/heads/{branch}:refs/remotes/{remote}/{branch}"],
        root,
    )
    if fetch.returncode != 0:
        raise RuntimeError(
            "Could not fetch the report branch. Confirm that it exists and Git authentication works."
        )

    destination_rel = Path("reports") / "diagnostics" / bundle_dir.parent.name / bundle_dir.name
    # Android Termux may expose /tmp as read-only. Keep the temporary worktree
    # under the verified-writable repository directory instead.
    temporary_parent = Path(tempfile.mkdtemp(
        prefix=".btc_ai_report_worktree_", dir=str(root)
    ))
    worktree = temporary_parent / "worktree"
    safe_worktree = str(worktree.resolve())
    added = False
    try:
        add = run_command(
            ["git", "worktree", "add", "--detach", str(worktree),
             f"refs/remotes/{remote}/{branch}"],
            root,
        )
        if add.returncode != 0:
            raise RuntimeError("Could not create an isolated temporary Git worktree.")
        added = True
        destination = worktree / destination_rel
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(bundle_dir, destination)

        # Force-add the sanitized bundle: user/global ignore rules on Android may
        # otherwise reject report files even though they are intentionally publishable.
        staged = run_command(
            ["git", "-c", f"safe.directory={safe_worktree}",
             "add", "--force", "--", destination_rel.as_posix()], worktree
        )
        if staged.returncode != 0:
            raise RuntimeError("Could not stage diagnostics files.")
        changed = run_command(
            ["git", "-c", f"safe.directory={safe_worktree}",
             "diff", "--cached", "--quiet"], worktree
        )
        if changed.returncode == 0:
            return "already-published"
        if changed.returncode != 1:
            raise RuntimeError("Could not inspect staged changes.")

        commit = run_command(
            ["git", "-c", f"safe.directory={safe_worktree}",
             "-c", "user.name=BTC Futures AI Diagnostics",
             "-c", "user.email=diagnostics@users.noreply.github.com",
             "commit", "-m", f"Add automatic diagnostics {bundle_dir.name}"],
            worktree,
        )
        if commit.returncode != 0:
            raise RuntimeError("Git could not commit the diagnostics bundle.")
        push = run_command(
            ["git", "-c", f"safe.directory={safe_worktree}",
             "push", remote, f"HEAD:refs/heads/{branch}"], worktree
        )
        if push.returncode != 0:
            raise RuntimeError(
                "GitHub push failed; the report remains in diagnostics_outbox for retry."
            )
        return "published"
    finally:
        if added:
            run_command(["git", "worktree", "remove", "--force", str(worktree)], root)
            run_command(["git", "worktree", "prune"], root)
        shutil.rmtree(temporary_parent, ignore_errors=True)


def publish_existing(outbox: Path, repo_root: Path, branch: str) -> list[tuple[str, str]]:
    results = []
    if not outbox.is_dir():
        return results
    for date_dir in sorted(path for path in outbox.iterdir() if path.is_dir()):
        for bundle in sorted(path for path in date_dir.iterdir() if path.is_dir()):
            marker = bundle / ".published"
            if marker.exists():
                results.append((bundle.name, "already-published"))
                continue
            try:
                status = publish_bundle(bundle, repo_root, branch)
                results.append((bundle.name, status))
                if status in ("published", "already-published"):
                    marker.write_text(
                        datetime.now(timezone.utc).isoformat(),
                        encoding="utf-8",
                    )
            except Exception as exc:
                results.append((bundle.name, f"failed: {type(exc).__name__}: {exc}"))
    return results


def run_diagnostics(
    db_path: str | Path | None = None,
    health_file: str | Path | None = None,
    outbox: str | Path | None = None,
    publish: bool = True,
    reports_branch: str | None = None,
) -> dict:
    load_env_file(ROOT / ".env")
    db = Path(db_path or os.getenv("DB_PATH", "btc_futures_ai_v2.sqlite3")).expanduser()
    if not db.is_absolute():
        db = ROOT / db
    health = Path(health_file or os.getenv("RUNTIME_HEALTH_PATH", "runtime_health.json")).expanduser()
    if not health.is_absolute():
        health = ROOT / health
    output = Path(outbox or os.getenv("AUTO_DIAGNOSTICS_OUTBOX", "diagnostics_outbox")).expanduser()
    if not output.is_absolute():
        output = ROOT / output
    output.mkdir(parents=True, exist_ok=True)

    bundle = generate_bundle(db.resolve(), health.resolve(), output.resolve())
    result = {"bundle": str(bundle), "published": False, "publish_status": "skipped"}
    if publish:
        branch = reports_branch or os.getenv("BOT_REPORTS_BRANCH", DEFAULT_REPORTS_BRANCH)
        try:
            statuses = publish_existing(output, ROOT, branch)
            current = next((status for name, status in statuses if name == bundle.name), "not-attempted")
            result["publish_status"] = current
            result["published"] = current in ("published", "already-published")
        except Exception as exc:
            result["publish_status"] = f"failed: {type(exc).__name__}: {exc}"
    return result


def main(argv: list[str] | None = None) -> int:
    load_env_file(ROOT / ".env")
    parser = argparse.ArgumentParser(
        description="Create privacy-filtered bot diagnostics and optionally publish them to GitHub."
    )
    parser.add_argument("--db", default=None)
    parser.add_argument("--health-file", default=None)
    parser.add_argument("--outbox", default=None)
    parser.add_argument("--branch", default=None)
    parser.add_argument("--no-publish", action="store_true")
    parser.add_argument("--publish-existing", action="store_true")
    args = parser.parse_args(argv)

    branch = args.branch or os.getenv("BOT_REPORTS_BRANCH", DEFAULT_REPORTS_BRANCH)
    outbox = Path(args.outbox or os.getenv("AUTO_DIAGNOSTICS_OUTBOX", "diagnostics_outbox"))
    if not outbox.is_absolute():
        outbox = ROOT / outbox
    try:
        if args.publish_existing:
            results = publish_existing(outbox, ROOT, branch)
            for name, status in results:
                print(f"{name}: {status}")
            return 2 if any(status.startswith("failed:") for _, status in results) else 0
        result = run_diagnostics(
            db_path=args.db, health_file=args.health_file, outbox=outbox,
            publish=not args.no_publish, reports_branch=branch,
        )
        print(f"Report bundle: {result['bundle']}")
        print(f"GitHub publication: {result['publish_status']}")
        return 0 if args.no_publish or result["published"] else 2
    except Exception as exc:
        print(f"Automatic diagnostics failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
