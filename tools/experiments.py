"""Проверки через настоящий deployment Prefect, PostgreSQL и HTTP-приёмник Gotify."""
from __future__ import annotations

import asyncio
import datetime as dt
import json
import os
import time
import uuid
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
import psycopg

from pipeline import store
from pipeline.run import deployment, trigger


async def main():
    day = dt.datetime.now(ZoneInfo(store.config()["schedule"]["timezone"])).date().isoformat()
    scope = "test", day
    results = []
    test_id = uuid.uuid4().hex[:8]

    def record(name, expected, actual, ok, run_id=None):
        row = {"check": name, "expected": expected, "actual": actual, "passed": bool(ok), "run_id": run_id}
        results.append(row)
        print(json.dumps(row, ensure_ascii=False), flush=True)
        store.write(store.data_root() / "reports" / "experiments.json", results)

    def message_received(run):
        response = httpx.get(os.environ["GOTIFY_URL"].rstrip("/") + "/message", params={"limit": 200},
                            auth=("operator", os.environ["GOTIFY_PASSWORD"]), timeout=10)
        response.raise_for_status()
        messages = [m for m in response.json()["messages"] if run["run_id"] in m["message"]]
        return (len(messages) == 1 and run.get("alert", {}).get("status") == "DELIVERED"
                and run["alert"]["message_id"] == messages[0]["id"])

    async def execute(scenario=None, timeout=None):
        parameters = {"environment": "test", "business_date": day}
        if scenario:
            parameters["source_url"] = ("http://fault-source:9999/unreachable" if scenario == "network"
                                        else f"http://fault-source:8090/{scenario}?case={test_id}")
        if timeout:
            parameters["source_timeout_s"] = timeout
        identifier, success = await trigger(parameters)
        current = store.read(store.data_root() / "runs" / identifier / "state.json")
        return identifier, success, current

    target = await deployment()
    schedules = [{"active": s.active, "schedule": s.schedule.model_dump(mode="json")} for s in target.schedules]
    record("Расписание", "Активный cron 03:00 Asia/Yekaterinburg", str(schedules),
           any(s["active"] and s["schedule"].get("cron") == "0 3 * * *" and s["schedule"].get("timezone") == "Asia/Yekaterinburg" for s in schedules))

    identifier, success, current = await execute()
    baseline = store.fingerprint(*scope)
    record("Успешный прогон", "6 задач завершены; данные опубликованы", str(baseline["counts"]),
           success and len(current["steps"]) == 6 and all(s["status"] == "SUCCESS" for s in current["steps"])
           and baseline["counts"]["listens"] == 2349 and baseline["counts"]["recommendations"] == 1900, identifier)
    identifier, success, current = await execute()
    repeated = store.fingerprint(*scope)
    record("Повторный запуск", "Количество и SHA256 бизнес-данных не изменились", str(repeated),
           success and baseline == repeated, identifier)

    for scenario, task, expected_state, attempts, title in [
        ("missing-field", "clean", "FAILED", 1, "Удалено поле plays"),
        ("wrong-type", "clean", "FAILED", 1, "Число заменено строкой"),
        ("timeout", "collect", "FAILED", 4, "HTTP timeout = 1 с"),
        ("network", "collect", "FAILED", 4, "Источник недоступен"),
        ("empty", "clean", "EMPTY", 1, "Пустой массив данных"),
        ("empty-file", "collect", "EMPTY", 1, "Пустой файл")]:
        before = store.fingerprint(*scope)
        started = time.monotonic()
        identifier, success, current = await execute(scenario, 1 if scenario == "timeout" else None)
        tried = [s for s in current["steps"] if s["task"] == task]
        delivered = message_received(current)
        preserved = before == store.fingerprint(*scope)
        report = (store.data_root() / "reports" / "runs" / f"{identifier}.html").read_text(encoding="utf-8")
        actual = f"{current['status']}; {task}: {len(tried)} попыток; Gotify={delivered}; данные сохранены={preserved}; {time.monotonic()-started:.1f} с; {current.get('error')}"
        record(title, f"{expected_state}, {attempts} попыток, доставленный алерт, прежние данные сохранены", actual,
               success is False and current["status"] == expected_state and len(tried) == attempts and delivered and preserved
               and current["run_id"] in report and "ДОСТАВЛЕНО" in report, identifier)

    identifier, success, current = await execute("mixed")
    clean = next(s for s in current["steps"] if s["task"] == "clean")
    counts = store.fingerprint(*scope)["counts"]
    record("Смесь данных и дубли", "2357 = 2349 корректных + 6 в карантине + 2 дубля",
           f"rows_in={clean['rows_in']}; rows_out={clean['rows_out']}; quarantine={clean['quarantined']}; duplicates={clean['duplicates']}",
           success and clean["rows_in"] == clean["rows_out"] + clean["quarantined"] + clean["duplicates"]
           and counts["quarantine"] == 6 and clean["duplicates"] == 2, identifier)

    identifier, success, current = await execute("recovery")
    tried = [s for s in current["steps"] if s["task"] == "collect"]
    record("Восстановление источника", "Две ошибки HTTP 503; третья попытка успешна; алерт не отправляется",
           f"attempts={len(tried)}, statuses={[s['status'] for s in tried]}, alert={'alert' in current}",
           success and [s["status"] for s in tried] == ["FAILED", "FAILED", "SUCCESS"] and "alert" not in current, identifier)

    before = store.fingerprint(*scope)
    rolled_back = False
    try:
        with store.connect() as db:
            db.execute("DELETE FROM listens WHERE environment=%s AND business_date=%s", scope)
            db.execute("INSERT INTO listens VALUES (%s,%s,1,1,-1)", scope)
    except psycopg.errors.CheckViolation:
        rolled_back = True
    record("Откат транзакции", "После DELETE и ошибочного INSERT сохранены прежние данные", "CheckViolation, сравнение полного SHA256",
           rolled_back and before == store.fingerprint(*scope))

    # Временное дополнительное расписание проверяет именно планировщик.
    # Основной ежедневный cron не меняем; временное расписание удаляем в finally.
    from prefect.client.orchestration import get_client
    from prefect.client.schemas.actions import DeploymentScheduleCreate
    from prefect.client.schemas.schedules import IntervalSchedule
    from prefect.client.schemas.filters import DeploymentFilter, DeploymentFilterId
    marker = f"http://fault-source:8090/healthy?case=schedule-{test_id}"
    scheduled_run, removed = None, False
    async with get_client() as client:
        temporary = (await client.create_deployment_schedules(target.id, schedules=[DeploymentScheduleCreate(
            schedule=IntervalSchedule(interval=dt.timedelta(seconds=30), anchor_date=dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=10)),
            active=True, max_scheduled_runs=1, parameters={"environment": "test", "business_date": day, "source_url": marker},
            slug=f"check-{test_id}")]))[0]
        try:
            deadline = time.monotonic() + 300
            while time.monotonic() < deadline:
                runs = await client.read_flow_runs(deployment_filter=DeploymentFilter(id=DeploymentFilterId(any_=[target.id])), limit=200)
                matches = [r for r in runs if r.parameters.get("source_url") == marker and r.auto_scheduled]
                started = [r for r in matches if r.state and (r.state.is_running() or r.state.is_final())]
                if started:
                    scheduled_run = started[0]
                    if not removed:
                        await client.delete_deployment_schedule(target.id, temporary.id)
                        removed = True
                    if scheduled_run.state.is_final():
                        break
                await asyncio.sleep(3)
        finally:
            if not removed:
                await client.delete_deployment_schedule(target.id, temporary.id)
        remaining = await client.read_deployment_schedules(target.id)
    record("Запуск планировщиком", "Автоматический запуск по временному расписанию; ежедневный cron сохранён",
           f"auto_scheduled={getattr(scheduled_run, 'auto_scheduled', None)}; state={getattr(scheduled_run, 'state_name', None)}; schedules={len(remaining)}",
           scheduled_run is not None and scheduled_run.state.is_completed() and any(getattr(s.schedule, 'cron', None) == '0 3 * * *' for s in remaining),
           str(scheduled_run.id) if scheduled_run else None)

    lines = ["# Результаты экспериментов", "", f"Стенд: Docker Compose, Prefect, PostgreSQL, Gotify. Дата: {day}.", "",
             "Проверки выполнялись через deployment `music-daily/daily`. Доставка подтверждалась чтением сообщения из API Gotify.", "",
             "| Проверка | Ожидание | Получено | Итог |", "|---|---|---|---|"]
    for r in results:
        actual = r["actual"].replace("|", "/").replace("\n", " ")
        if r["run_id"]:
            actual += f"; run_id: `{r['run_id']}`"
        lines.append(f"| {r['check']} | {r['expected']} | {actual} | {'PASS' if r['passed'] else 'FAIL'} |")
    path = store.data_root() / "reports" / "experiments.md"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"CHECKS: {sum(r['passed'] for r in results)}/{len(results)}", flush=True)
    return 0 if all(r["passed"] for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
