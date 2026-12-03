"""Структурные ошибки останавливают партию; ошибки значений идут в карантин."""
from __future__ import annotations

import math


class SchemaError(ValueError):
    pass


class EmptyInput(ValueError):
    pass


class SourceUnavailable(RuntimeError):
    pass


class AlreadyRunning(RuntimeError):
    pass


EVENT_FIELDS = {"user_id": int, "artist_id": int, "plays": int}
ARTIST_FIELDS = {"artist_id": int, "name": str}


def fields(record: dict, expected: dict, where: str) -> None:
    if not isinstance(record, dict):
        raise SchemaError(f"{where}: ожидался объект")
    if set(record) != set(expected):
        missing, extra = sorted(set(expected) - set(record)), sorted(set(record) - set(expected))
        raise SchemaError(f"{where}: отсутствуют поля {missing}; лишние поля {extra}")
    for key, kind in expected.items():
        if type(record[key]) is not kind:
            raise SchemaError(f"{where}.{key}: ожидался {kind.__name__}, получен {type(record[key]).__name__}")


def validate_source(payload: dict) -> None:
    fields(payload, {"schema_version": int, "dataset": str, "artists": list, "events": list}, "источник")
    if payload["schema_version"] != 1 or payload["dataset"] != "hetrec2011-lastfm-2k":
        raise SchemaError("Неизвестная версия контракта или набор данных")
    # Даже одна подмена типа обнаруживается до записи в бизнес-таблицы.
    for i, artist in enumerate(payload["artists"]):
        fields(artist, ARTIST_FIELDS, f"artists[{i}]")
    for i, event in enumerate(payload["events"]):
        fields(event, EVENT_FIELDS, f"events[{i}]")
    if not payload["events"]:
        raise EmptyInput("EMPTY_INPUT: источник вернул пустой результат")


def validate_clean(payload: dict) -> None:
    validate_source(payload)
    artists = payload["artists"]
    ids = {x["artist_id"] for x in artists}
    if len(ids) != len(artists) or any(not 0 < x["artist_id"] <= 2_147_483_647 or not x["name"].strip() for x in artists):
        raise SchemaError("Выход clean: некорректный каталог исполнителей")
    seen = set()
    for row in payload["events"]:
        key = row["user_id"], row["artist_id"]
        if key in seen or not 0 < row["user_id"] <= 2_147_483_647 or row["artist_id"] not in ids or not 0 < row["plays"] <= 2_147_483_647:
            raise SchemaError("Выход clean: некорректная запись или повтор пары")
        seen.add(key)


def validate_recommendations(rows: list[dict], clean: dict, k: int) -> None:
    if not rows:
        raise EmptyInput("EMPTY_OUTPUT: нет рекомендаций для публикации")
    seen = {(r["user_id"], r["artist_id"]) for r in clean["events"]}
    artists = {r["artist_id"] for r in clean["artists"]}
    users = {r["user_id"] for r in clean["events"]}
    slots, items = set(), set()
    for i, r in enumerate(rows):
        fields(r, {"user_id": int, "artist_id": int, "model": str, "rank": int}, f"recommendations[{i}]")
        slot = r["user_id"], r["model"], r["rank"]
        item = r["user_id"], r["model"], r["artist_id"]
        if (r["user_id"] not in users or r["artist_id"] not in artists or r["model"] not in {"popular", "itemknn"}
                or not 1 <= r["rank"] <= k or slot in slots or item in items
                or (r["user_id"], r["artist_id"]) in seen):
            raise SchemaError(f"Выход recommend: нарушен контракт записи {i}")
        slots.add(slot)
        items.add(item)


def validate_metrics(metrics: list[dict]) -> None:
    if {r["model"] for r in metrics} != {"popular", "itemknn"}:
        raise SchemaError("Нет метрик обеих моделей")
    for r in metrics:
        for key in ("precision", "recall", "map", "ndcg", "coverage"):
            value = r[key]
            if not isinstance(value, (int, float)) or not math.isfinite(value) or not 0 <= value <= 1:
                raise SchemaError(f"Некорректная метрика {key}")
        if r["evaluated_users"] < 1:
            raise SchemaError("Нет пользователей с доступным отложенным объектом")
