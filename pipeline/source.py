"""Сбор из файла или HTTP; архив raw неизменяем и адресуется SHA256."""
from __future__ import annotations

import hashlib
import json
import os
import time
from pathlib import Path

import httpx

from . import store
from .contracts import EmptyInput, SchemaError, SourceUnavailable


def collect(ctx, previous=None):
    options = ctx["config"]["source"]
    url = ctx.get("source_url")
    limit = options["max_bytes"]
    if url:
        timeout = ctx.get("source_timeout_s") or options["timeout_s"]
        try:
            with httpx.stream("GET", url, timeout=timeout, follow_redirects=True) as response:
                if response.status_code == 429:
                    # Уважение Retry-After; повтор выполняет оркестратор, а не второй цикл retry.
                    try:
                        delay = min(30.0, max(0.0, float(response.headers.get("Retry-After", "1"))))
                    except ValueError:
                        delay = 1.0
                    time.sleep(delay)
                response.raise_for_status()
                chunks, size = [], 0
                for block in response.iter_bytes():
                    size += len(block)
                    if size > limit:
                        raise SchemaError(f"Источник больше лимита {limit} байт")
                    chunks.append(block)
                body = b"".join(chunks)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 429 or exc.response.status_code >= 500:
                raise SourceUnavailable(f"Источник временно недоступен: HTTP {exc.response.status_code}") from exc
            raise SchemaError(f"Источник вернул HTTP {exc.response.status_code}") from exc
        except httpx.TransportError as exc:
            raise SourceUnavailable(f"Сетевой сбой источника: {type(exc).__name__}") from exc
    else:
        source = Path(options["path"])
        source = source if source.is_absolute() else store.ROOT / source
        body = source.read_bytes()
        if len(body) > limit:
            raise SchemaError(f"Источник больше лимита {limit} байт")
    digest = hashlib.sha256(body).hexdigest()
    raw = store.data_root() / "raw" / f"{digest}.json"
    raw.parent.mkdir(parents=True, exist_ok=True)
    # Публикуем полностью записанный файл через hard link: существующий raw не меняем.
    temporary = raw.with_name(f"{digest}.{ctx['run_id']}.tmp")
    temporary.write_bytes(body)
    try:
        os.link(temporary, raw)
    except FileExistsError:
        if hashlib.sha256(raw.read_bytes()).hexdigest() != digest:
            raise SchemaError("Повреждён существующий raw-артефакт")
    finally:
        temporary.unlink(missing_ok=True)
    store.artifact(ctx, "source", {"sha256": digest, "bytes": len(body), "raw_path": str(raw),
                                  "mode": "http" if url else "fixture"})
    if not body.strip():
        raise EmptyInput("EMPTY_INPUT: получен пустой файл")
    try:
        payload = json.loads(body)
    except (ValueError, UnicodeDecodeError) as exc:
        raise SchemaError("Источник не является корректным JSON") from exc
    n = len(payload.get("events", [])) if isinstance(payload, dict) and isinstance(payload.get("events"), list) else 0
    return {"path": str(raw), "source_sha256": digest, "rows_in": n, "rows_out": n, "bytes": len(body)}
