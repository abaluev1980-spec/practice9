"""Отчёт публикуется для каждой завершённой попытки, включая неуспешную."""
from __future__ import annotations

import os
from pathlib import Path

from jinja2 import Environment, FileSystemLoader, select_autoescape

from . import store


def render(ctx, *, publish_latest=False):
    folder = Path(ctx["directory"])
    current = store.read(folder / "state.json")
    features = store.read(folder / "features.json") if (folder / "features.json").exists() else {}
    result = store.read(folder / "recommendations.json") if (folder / "recommendations.json").exists() else {}
    quarantine = store.read(folder / "quarantine.json") if (folder / "quarantine.json").exists() else []
    names = {a["artist_id"]: a["name"] for a in features.get("artists", [])}
    example_user = min((r["user_id"] for r in result.get("recommendations", [])), default=None)
    recommendations = [{**r, "artist": names.get(r["artist_id"], str(r["artist_id"]))}
                       for r in result.get("recommendations", []) if r["user_id"] == example_user and r["model"] == "itemknn"]
    latest = {step["task"]: step for step in current["steps"]}
    tasks = [{"task": name, "status": "NOT_RUN", **latest.get(name, {})}
             for name in ("collect", "clean", "enrich", "recommend", "publish", "report")]
    history = []
    for path in (store.data_root() / "runs").glob("*/state.json"):
        r = store.read(path)
        history.append({k: r.get(k) for k in ("run_id", "status", "started_at", "environment", "business_date")})
    history.sort(key=lambda r: r["started_at"], reverse=True)
    env = Environment(loader=FileSystemLoader(store.ROOT / "templates"), autoescape=select_autoescape())
    page = env.get_template("report.html").render(run=current, tasks=tasks, quality=features.get("quality", {}),
        metrics=result.get("metrics", []), quarantine=quarantine[:10], recommendations=recommendations,
        example_user=example_user, history=history[:20], published=(folder / "published.json").exists())
    reports = store.data_root() / "reports"
    (reports / "runs").mkdir(parents=True, exist_ok=True)
    def atomic_text(path, text):
        temporary = path.with_name(path.name + f".{os.getpid()}.tmp")
        temporary.write_text(text, encoding="utf-8", newline="\n")
        os.replace(temporary, path)
    atomic_text(reports / "runs" / f"{current['run_id']}.html", page)
    store.write(reports / "runs" / f"{current['run_id']}.json", current)
    if publish_latest:
        # Главная ведёт на архив прогона. Повторная доставка меняет только сам архив.
        url = f"runs/{current['run_id']}.html"
        index = (f'<!doctype html><html lang="ru"><meta charset="utf-8">'
                 f'<meta http-equiv="refresh" content="0; url={url}">'
                 f'<title>Последний отчёт</title><a href="{url}">Открыть отчёт</a></html>')
        atomic_text(reports / "index.html", index)


def report(ctx, previous):
    render(ctx)
    return {"path": str(store.data_root() / "reports" / "runs" / f"{ctx['run_id']}.html"),
            "rows_in": previous["rows_out"], "rows_out": 1}
