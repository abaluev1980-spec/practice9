"""Конфигурация, атомарные артефакты и транзакционные партиции PostgreSQL."""
from __future__ import annotations

import hashlib
import json
import os
from contextlib import contextmanager
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
import yaml

from .contracts import AlreadyRunning

ROOT = Path(__file__).resolve().parents[1]


def config() -> dict:
    cfg = yaml.safe_load(Path(os.environ.get("PIPELINE_CONFIG", ROOT / "config.yaml")).read_text(encoding="utf-8"))
    cfg["owner"] = os.environ.get("PIPELINE_OWNER", cfg["owner"])
    return cfg


def data_root() -> Path:
    return Path(os.environ.get("DATA_ROOT", ROOT / "runtime"))


def read(path) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write(path, obj) -> str:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    temp = target.with_name(target.name + f".{os.getpid()}.tmp")
    temp.write_text(json.dumps(obj, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8", newline="\n")
    os.replace(temp, target)
    return str(target)


def artifact(ctx: dict, name: str, obj) -> str:
    return write(Path(ctx["directory"]) / f"{name}.json", obj)


def connect(*, autocommit=False):
    return psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=5, row_factory=dict_row, autocommit=autocommit)


DDL = """
CREATE TABLE IF NOT EXISTS ops_runs (
 run_id text PRIMARY KEY, environment text NOT NULL, business_date date NOT NULL,
 started_at timestamptz NOT NULL, finished_at timestamptz, status text NOT NULL,
 owner text NOT NULL, detail jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS ops_steps (
 run_id text REFERENCES ops_runs, task text, attempt integer,
 status text NOT NULL, rows_in integer, rows_out integer, duration_s double precision,
 cpu_s double precision, detail jsonb NOT NULL, PRIMARY KEY(run_id,task,attempt));
CREATE TABLE IF NOT EXISTS listens (
 environment text, business_date date, user_id integer, artist_id integer, plays integer CHECK(plays>0),
 PRIMARY KEY(environment,business_date,user_id,artist_id));
CREATE TABLE IF NOT EXISTS artists (
 environment text, business_date date, artist_id integer, name text NOT NULL,
 listeners integer NOT NULL, total_plays bigint NOT NULL,
 PRIMARY KEY(environment,business_date,artist_id));
CREATE TABLE IF NOT EXISTS recommendations (
 environment text, business_date date, user_id integer, model text, rank integer CHECK(rank>0), artist_id integer,
 PRIMARY KEY(environment,business_date,user_id,model,rank),
 UNIQUE(environment,business_date,user_id,model,artist_id));
CREATE TABLE IF NOT EXISTS quality (
 environment text, business_date date, run_id text NOT NULL, detail jsonb NOT NULL,
 PRIMARY KEY(environment,business_date));
CREATE TABLE IF NOT EXISTS quarantine (
 environment text, business_date date, row_no integer, reason text NOT NULL, payload jsonb NOT NULL,
 PRIMARY KEY(environment,business_date,row_no));
"""


def initialize() -> None:
    with connect() as db:
        db.execute(DDL)


@contextmanager
def lease(ctx):
    # Защищает также ручной запуск без Prefect; соединение живёт до конца прогона.
    with connect(autocommit=True) as db:
        key = f"music-pipeline:{ctx['environment']}"
        locked = db.execute("SELECT pg_try_advisory_lock(hashtextextended(%s,0)) AS locked", (key,)).fetchone()["locked"]
        if not locked:
            raise AlreadyRunning("В этом окружении уже выполняется другой прогон")
        try:
            yield
        finally:
            db.execute("SELECT pg_advisory_unlock(hashtextextended(%s,0))", (key,))


def save_run(state):
    with connect() as db:
        db.execute("""INSERT INTO ops_runs VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT(run_id) DO UPDATE SET finished_at=EXCLUDED.finished_at,
            status=EXCLUDED.status,detail=EXCLUDED.detail""",
            (state["run_id"], state["environment"], state["business_date"], state["started_at"],
             state.get("finished_at"), state["status"], state["owner"], Jsonb(state)))


def save_step(ctx, step):
    with connect() as db:
        db.execute("""INSERT INTO ops_steps VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT(run_id,task,attempt) DO UPDATE SET status=EXCLUDED.status,
            rows_in=EXCLUDED.rows_in, rows_out=EXCLUDED.rows_out, duration_s=EXCLUDED.duration_s,
            cpu_s=EXCLUDED.cpu_s,detail=EXCLUDED.detail""",
            (ctx["run_id"], step["task"], step["attempt"], step["status"], step.get("rows_in"),
             step.get("rows_out"), step["duration_s"], step["cpu_s"], Jsonb(step)))


def publish(ctx, previous):
    from .contracts import validate_clean, validate_metrics, validate_recommendations
    result = read(previous["path"])
    clean = read(result["clean_path"])
    features = read(result["features_path"])
    validate_clean(clean)
    validate_recommendations(result["recommendations"], clean, ctx["config"]["recommendations"]["k"])
    validate_metrics(result["metrics"])
    rejected = read(Path(ctx["directory"]) / "quarantine.json")
    scope = ctx["environment"], ctx["business_date"]
    quality = {**features["quality"], "metrics": result["metrics"], "source_sha256": result["source_sha256"]}
    # DELETE и все INSERT составляют ОДНУ транзакцию. Ошибка откатывает партицию целиком.
    with connect() as db:
        for table in ("listens", "artists", "recommendations", "quality", "quarantine"):
            db.execute(f"DELETE FROM {table} WHERE environment=%s AND business_date=%s", scope)
        with db.cursor() as cur:
            cur.executemany("INSERT INTO listens VALUES (%s,%s,%s,%s,%s)",
                [(*scope, r["user_id"], r["artist_id"], r["plays"]) for r in clean["events"]])
            cur.executemany("INSERT INTO artists VALUES (%s,%s,%s,%s,%s,%s)",
                [(*scope, r["artist_id"], r["name"], r["listeners"], r["total_plays"]) for r in features["artists"]])
            cur.executemany("INSERT INTO recommendations VALUES (%s,%s,%s,%s,%s,%s)",
                [(*scope, r["user_id"], r["model"], r["rank"], r["artist_id"]) for r in result["recommendations"]])
            cur.executemany("INSERT INTO quarantine VALUES (%s,%s,%s,%s,%s)",
                [(*scope, r["row_no"], r["reason"], Jsonb(r["payload"])) for r in rejected])
        db.execute("INSERT INTO quality VALUES (%s,%s,%s,%s)", (*scope, ctx["run_id"], Jsonb(quality)))
        actual = db.execute("SELECT count(*) AS n FROM recommendations WHERE environment=%s AND business_date=%s",scope).fetchone()["n"]
        if actual != len(result["recommendations"]):
            raise RuntimeError("Контроль количества опубликованных рекомендаций не сошёлся")
    path = artifact(ctx, "published", {"rows": actual, "quality": quality, "result_path": previous["path"]})
    return {"path": path, "rows_in": len(result["recommendations"]), "rows_out": actual,
            "listens": len(clean["events"]), "quarantined": len(rejected)}


def fingerprint(environment, day):
    counts, digest = {}, hashlib.sha256()
    with connect() as db:
        for table, order in (("listens", "user_id,artist_id"), ("artists", "artist_id"),
                             ("recommendations", "user_id,model,rank"), ("quarantine", "row_no")):
            rows = db.execute(f"SELECT * FROM {table} WHERE environment=%s AND business_date=%s ORDER BY {order}", (environment, day)).fetchall()
            counts[table] = len(rows)
            digest.update(json.dumps(rows, sort_keys=True, default=str).encode())
        quality = db.execute("SELECT detail FROM quality WHERE environment=%s AND business_date=%s", (environment, day)).fetchone()
        if quality:
            digest.update(json.dumps(quality["detail"], sort_keys=True).encode())
    return {"counts": counts, "sha256": digest.hexdigest()}
