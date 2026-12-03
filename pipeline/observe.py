"""Жизненный цикл прогона, JSON-логи, метрики попыток и надёжная доставка алертов."""
from __future__ import annotations

import datetime as dt
import json
import os
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from zoneinfo import ZoneInfo
from urllib.parse import urlsplit, urlunsplit

import httpx
import psycopg

from . import store
from .contracts import EmptyInput, SourceUnavailable


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds")


def log(ctx, event, **fields):
    row = {"ts": now(), "event": event, "run_id": ctx["run_id"], "environment": ctx["environment"], **fields}
    line = json.dumps(row, ensure_ascii=False, default=str)
    print(line, flush=True)
    with (Path(ctx["directory"]) / "events.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(line + "\n")


def state(ctx):
    return store.read(Path(ctx["directory"]) / "state.json")


def save(ctx, value):
    store.artifact(ctx, "state", value)


def persist(ctx, operation, *args):
    try:
        operation(*args)
    except psycopg.Error as exc:
        # Файловая копия не зависит от доступности PostgreSQL и остаётся в volume.
        log(ctx, "operational_store_unavailable", error=type(exc).__name__)


def execute(ctx, name, function, previous=None):
    current = state(ctx)
    attempt = 1 + sum(s["task"] == name for s in current["steps"])
    wall, cpu = time.monotonic(), time.process_time()
    log(ctx, "task_started", task=name, attempt=attempt, owner=current["owner"])
    result, error = None, None
    try:
        result = function(ctx, previous)
        return result
    except Exception as exc:
        error = exc
        raise
    finally:
        step = {"task": name, "attempt": attempt, "status": "FAILED" if error else "SUCCESS",
                "rows_in": (result or {}).get("rows_in"), "rows_out": (result or {}).get("rows_out"),
                "duration_s": round(time.monotonic() - wall, 6), "cpu_s": round(time.process_time() - cpu, 6),
                "owner": current["owner"], "error": f"{type(error).__name__}: {error}" if error else None}
        step.update({k: v for k, v in (result or {}).items() if k != "path"})
        current["steps"].append(step)
        current["last_task"] = name
        save(ctx, current)
        persist(ctx, store.save_step, ctx, step)
        log(ctx, "task_failed" if error else "task_finished", **step)


def retryable(error):
    return isinstance(error, (SourceUnavailable, psycopg.OperationalError, TimeoutError))


def retry_condition(task, task_run, task_state):
    try:
        task_state.result()
    except Exception as exc:
        return retryable(exc)
    return False


def send_alert(ctx, severity, reason):
    path = Path(ctx["directory"]) / "alert.json"
    alert = store.read(path) if path.exists() else {
        "run_id": ctx["run_id"], "severity": severity, "reason": reason, "status": "PENDING", "attempts": 0}
    if alert["status"] == "DELIVERED":
        return alert
    current = state(ctx)
    title = f"[{severity}] Музыкальная витрина: {current['status']}"
    message = (f"run_id: {ctx['run_id']}\nЗадача: {current.get('last_task', 'startup')}\n"
               f"Причина: {reason}\nВладелец: {current['owner']}\nОтчёт: {current['report_url']}")
    for delay in (0, 1, 2):
        if delay:
            time.sleep(delay)
        alert["attempts"] += 1
        try:
            token = (store.data_root() / "gotify-token").read_text().strip()
            response = httpx.post(os.environ["GOTIFY_URL"].rstrip("/") + "/message",
                headers={"X-Gotify-Key": token}, json={"title": title, "message": message, "priority": 8 if severity == "P1" else 3}, timeout=5)
            response.raise_for_status()
            identifier = response.json().get("id")
            if type(identifier) is not int:
                raise ValueError("Gotify не подтвердил идентификатор сообщения")
            alert.update(status="DELIVERED", message_id=identifier, delivered_at=now())
            alert.pop("last_error", None)
            break
        except (httpx.HTTPError, OSError, ValueError, KeyError) as exc:
            alert["last_error"] = type(exc).__name__
        finally:
            store.write(path, alert)
    log(ctx, "alert_delivery", **{k: v for k, v in alert.items() if k != "run_id"})
    return alert


def setup_gotify():
    store.data_root().mkdir(parents=True, exist_ok=True)
    auth = ("operator", os.environ["GOTIFY_PASSWORD"])
    url = os.environ["GOTIFY_URL"].rstrip("/")
    for attempt in range(60):
        try:
            with httpx.Client(base_url=url, auth=auth, timeout=5) as client:
                response = client.get("/application")
                response.raise_for_status()
                application = next((a for a in response.json() if a["name"] == "Музыкальная витрина"), None)
                target = store.data_root() / "gotify-token"
                # Gotify 3 возвращает токен только при создании/ротации, не в списке.
                if application is not None and target.exists() and target.read_text().strip():
                    print("Существующий канал уведомлений готов", flush=True)
                    return
                if application is None:
                    response = client.post("/application", json={"name": "Музыкальная витрина", "description": "Алерты практики 9"})
                    response.raise_for_status()
                    token = response.json()["token"]
                else:
                    response = client.put(f"/application/{application['id']}/security", json={"regenerateToken": True})
                    response.raise_for_status()
                    token = response.json()["regenerateToken"]["token"]
                target.write_text(token, encoding="utf-8")
                target.chmod(0o600)
                print("Канал уведомлений подготовлен", flush=True)
                return
        except (httpx.HTTPError, KeyError):
            if attempt == 59:
                raise
            time.sleep(2)


@contextmanager
def managed_run(run_id=None, business_date=None, environment=None, source_url=None, source_timeout_s=None):
    cfg = store.config()
    environment = environment or os.environ.get("PIPELINE_ENV", "demo")
    if environment not in cfg["environments"]:
        raise ValueError(f"Неизвестное окружение {environment}")
    day = business_date or dt.datetime.now(ZoneInfo(cfg["schedule"]["timezone"])).date().isoformat()
    dt.date.fromisoformat(day)
    run_id = str(uuid.UUID(str(run_id))) if run_id else str(uuid.uuid4())
    folder = store.data_root() / "runs" / run_id
    folder.mkdir(parents=True, exist_ok=False)
    ctx = {"run_id": run_id, "business_date": day, "environment": environment, "directory": str(folder),
           "config": cfg, "source_url": source_url, "source_timeout_s": source_timeout_s}
    current = {"run_id": run_id, "business_date": day, "environment": environment, "owner": cfg["owner"],
               "started_at": now(), "status": "RUNNING", "steps": [],
               "report_url": os.environ.get("REPORT_BASE_URL", "http://localhost:8080").rstrip("/") + f"/runs/{run_id}.html"}
    if source_url:
        parts = urlsplit(source_url)
        current["source"] = urlunsplit((parts.scheme, parts.netloc.rsplit("@", 1)[-1], parts.path, "", ""))
    else:
        current["source"] = cfg["source"]["path"]
    save(ctx, current)
    persist(ctx, store.save_run, current)
    wall, cpu = time.monotonic(), time.process_time()
    log(ctx, "run_started", business_date=day, source=current["source"])
    error = None
    try:
        with store.lease(ctx):
            yield ctx
    except BaseException as exc:
        error = exc
        raise
    finally:
        current = state(ctx)
        current.update(finished_at=now(), status="EMPTY" if isinstance(error, EmptyInput) else "FAILED" if error else "SUCCESS",
                       error=f"{type(error).__name__}: {error}" if error else None,
                       duration_s=round(time.monotonic() - wall, 6), cpu_s=round(time.process_time() - cpu, 6))
        warnings = next((s.get("quality", {}).get("warnings", []) for s in current["steps"] if s["task"] == "enrich" and s["status"] == "SUCCESS"), [])
        current["warnings"] = warnings
        current["cost_rub"] = round(current["cpu_s"] / 3600 * cfg["cost"]["cpu_hour_rub"], 8)
        current["artifact_bytes"] = sum(p.stat().st_size for p in folder.rglob("*") if p.is_file())
        current["storage_month_rub"] = round(current["artifact_bytes"] / 1024**3 * cfg["cost"]["storage_gib_month_rub"], 8)
        save(ctx, current)
        if error or warnings:
            current["alert"] = send_alert(ctx, "P1" if error else "P3", current["error"] or "; ".join(warnings))
            save(ctx, current)
        persist(ctx, store.save_run, current)
        from .report import render
        render(ctx, publish_latest=True)
        log(ctx, "run_finished", status=current["status"], duration_s=current["duration_s"], cpu_s=current["cpu_s"])


def resend_alerts():
    for path in (store.data_root() / "runs").glob("*/alert.json"):
        alert = store.read(path)
        if alert["status"] == "PENDING":
            current = store.read(path.parent / "state.json")
            ctx = {"run_id": current["run_id"], "environment": current["environment"], "directory": str(path.parent)}
            current["alert"] = send_alert(ctx, alert["severity"], alert["reason"])
            save(ctx, current)
            persist(ctx, store.save_run, current)
            from .report import render
            render(ctx)
