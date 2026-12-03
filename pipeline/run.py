"""Команды запуска, проверки готовности и повторной доставки уведомлений."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import time

import httpx

from . import observe, store


async def deployment():
    from prefect.client.orchestration import get_client
    async with get_client() as client:
        for attempt in range(120):
            try:
                return await client.read_deployment_by_name("music-daily/daily")
            except Exception:
                if attempt == 119:
                    raise
                await asyncio.sleep(2)


async def trigger(parameters, wait=True, idempotency_key=None):
    # Команда запуска использует публичный API без загрузки движка Prefect в клиенте.
    api = os.environ["PREFECT_API_URL"].rstrip("/")
    async with httpx.AsyncClient(timeout=30) as client:
        for attempt in range(120):
            try:
                response = await client.get(api + "/deployments/name/music-daily/daily")
                response.raise_for_status()
                target = response.json()
                break
            except httpx.HTTPError:
                if attempt == 119:
                    raise
                await asyncio.sleep(2)
        body = {"parameters": parameters, "state": {"type": "SCHEDULED", "name": "Scheduled"}}
        if idempotency_key is not None:
            body["idempotency_key"] = idempotency_key
        response = await client.post(api + f"/deployments/{target['id']}/create_flow_run", json=body)
        response.raise_for_status()
        identifier = str(response.json()["id"])
        print(f"Prefect run_id: {identifier}", flush=True)
        if not wait:
            return identifier, None
        deadline = time.monotonic() + 1200
        while time.monotonic() < deadline:
            response = await client.get(api + f"/flow_runs/{identifier}")
            response.raise_for_status()
            status = response.json().get("state_type")
            if status in {"COMPLETED", "FAILED", "CRASHED", "CANCELLED"}:
                return identifier, status == "COMPLETED"
            await asyncio.sleep(2)
        raise TimeoutError(f"Прогон {identifier} не завершился за 1200 секунд")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Музыкальная витрина")
    parser.add_argument("command", choices=["init", "trigger", "local", "resend-alerts", "fingerprint"])
    parser.add_argument("--date")
    parser.add_argument("--env", choices=["demo", "test", "prod"])
    parser.add_argument("--source-url")
    parser.add_argument("--wait", action="store_true")
    args = parser.parse_args(argv)
    parameters = {k: v for k, v in {"business_date": args.date, "environment": args.env, "source_url": args.source_url}.items() if v}
    if args.command == "init":
        store.initialize()
        observe.setup_gotify()
    elif args.command == "trigger":
        identifier, success = asyncio.run(trigger(parameters, args.wait))
        if args.wait:
            base = os.environ.get("REPORT_BASE_URL", "http://localhost:8080").rstrip("/")
            print(f"Отчёт прогона: {base}/runs/{identifier}.html")
            print(f"Последний отчёт: {base}/")
            print(f"Prefect: {os.environ.get('PREFECT_UI_URL', 'http://localhost:4200')}")
            print(f"Gotify: {os.environ.get('GOTIFY_BROWSER_URL', 'http://localhost:8081')}")
            print("Логин Gotify: operator. Пароль указан в GOTIFY_PASSWORD файла .env.")
        print(json.dumps({"run_id": identifier, "completed": success}))
        return 0 if success is not False else 1
    elif args.command == "local":
        from . import ranking, report, source, transform
        with observe.managed_run(**parameters) as ctx:
            result = None
            for name, function in [("collect", source.collect), ("clean", transform.clean), ("enrich", transform.enrich),
                                   ("recommend", ranking.recommend), ("publish", store.publish), ("report", report.report)]:
                for attempt in range(ctx["config"]["reliability"]["retries"] + 1):
                    try:
                        result = observe.execute(ctx, name, function, result)
                        break
                    except Exception as exc:
                        if not observe.retryable(exc) or attempt == ctx["config"]["reliability"]["retries"]:
                            raise
                        time.sleep(ctx["config"]["reliability"]["delays_s"][attempt])
            print(f"Отчёт прогона: {observe.state(ctx)['report_url']}")
    elif args.command == "resend-alerts":
        observe.resend_alerts()
    else:
        if not args.env or not args.date:
            parser.error("fingerprint требует --env и --date")
        print(json.dumps(store.fingerprint(args.env, args.date), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
