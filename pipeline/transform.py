"""Нормализация Last.fm, учёт каждой строки и обогащение статистикой каталога."""
from __future__ import annotations

import re
from collections import Counter, defaultdict
from pathlib import Path

from . import store
from .contracts import EmptyInput, SchemaError, validate_clean, validate_source


def normalize(payload):
    validate_source(payload)
    catalogue = {}
    for artist in payload["artists"]:
        key = artist["artist_id"]
        if key in catalogue:
            raise SchemaError(f"Каталог содержит повтор artist_id={key}")
        catalogue[key] = re.sub(r"\s+", " ", artist["name"]).strip()
    accepted, rejected, duplicates = {}, [], 0
    for number, row in enumerate(payload["events"], 1):
        reason = None
        if not 0 < row["user_id"] <= 2_147_483_647 or not 0 < row["artist_id"] <= 2_147_483_647:
            reason = "id_out_of_range"
        elif not 0 < row["plays"] <= 2_147_483_647:
            reason = "plays_out_of_range"
        elif row["artist_id"] not in catalogue:
            reason = "unknown_artist"
        elif not catalogue[row["artist_id"]]:
            reason = "empty_artist_name"
        if reason:
            rejected.append({"row_no": number, "reason": reason, "payload": row})
            continue
        key = row["user_id"], row["artist_id"]
        if key in accepted:
            duplicates += 1
            # В снимке счётчик накопительный: выбираем максимум, не суммируем повтор.
            accepted[key] = max(accepted[key], row["plays"])
        else:
            accepted[key] = row["plays"]
    events = [{"user_id": u, "artist_id": a, "plays": n} for (u, a), n in sorted(accepted.items())]
    used = {r["artist_id"] for r in events}
    clean = {"schema_version": 1, "dataset": payload["dataset"],
             "artists": [{"artist_id": a, "name": catalogue[a]} for a in sorted(used)], "events": events}
    if len(payload["events"]) != len(events) + len(rejected) + duplicates:
        raise AssertionError("Нарушен баланс: вход != выход + карантин + дубли")
    return clean, rejected, duplicates


def clean(ctx, previous):
    raw = store.read(previous["path"])
    normalized, rejected, duplicates = normalize(raw)
    store.artifact(ctx, "quarantine", rejected)
    if not normalized["events"]:
        raise EmptyInput("EMPTY_OUTPUT: все записи отклонены; причины сохранены в карантине")
    validate_clean(normalized)
    path = store.artifact(ctx, "clean", normalized)
    return {"path": path, "source_sha256": previous["source_sha256"], "rows_in": len(raw["events"]),
            "rows_out": len(normalized["events"]), "quarantined": len(rejected), "duplicates": duplicates}


def enrich(ctx, previous):
    normalized = store.read(previous["path"])
    validate_clean(normalized)
    events = normalized["events"]
    listeners, plays = Counter(), Counter()
    histories = defaultdict(list)
    for row in events:
        listeners[row["artist_id"]] += 1
        plays[row["artist_id"]] += row["plays"]
        histories[row["user_id"]].append(row["artist_id"])
    artists = [{**r, "listeners": listeners[r["artist_id"]], "total_plays": plays[r["artist_id"]]}
               for r in normalized["artists"]]
    mean_plays = sum(r["plays"] for r in events) / len(events)
    warnings = []
    share = previous["quarantined"] / previous["rows_in"]
    if share > ctx["config"]["quality"]["max_quarantine_share"]:
        warnings.append("Доля карантина превышает порог")
    with store.connect() as db:
        prior = db.execute("""SELECT business_date,detail FROM quality WHERE environment=%s
            AND business_date<%s ORDER BY business_date DESC LIMIT 1""",
            (ctx["environment"], ctx["business_date"])).fetchone()
    change = None
    if prior and prior["detail"]["mean_plays"]:
        change = mean_plays / prior["detail"]["mean_plays"] - 1
        if abs(change) > ctx["config"]["quality"]["mean_plays_change"]:
            warnings.append("Изменилось среднее число прослушиваний относительно предыдущего дня")
    quality = {"rows_in": previous["rows_in"], "rows_clean": len(events),
               "quarantined": previous["quarantined"], "duplicates": previous["duplicates"],
               "quarantine_share": share, "users": len(histories), "artists": len(artists),
               "mean_plays": round(mean_plays, 6), "mean_plays_change": change,
               "comparison_date": str(prior["business_date"]) if prior else None, "warnings": warnings}
    result = {"clean_path": previous["path"], "source_sha256": previous["source_sha256"],
              "artists": artists, "histories": dict(histories), "quality": quality}
    path = store.artifact(ctx, "features", result)
    return {"path": path, "rows_in": len(events), "rows_out": len(artists), "quality": quality}
