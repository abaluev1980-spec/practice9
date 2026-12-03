"""Только граф, параметры исполнения и расписание. Логика находится в pipeline/."""
from prefect import flow, task
from prefect.runtime import flow_run
from prefect.schedules import Cron
from prefect.cache_policies import NO_CACHE

from pipeline import observe, ranking, report, source, store, transform

cfg = store.config()


def step(name, function):
    @task(name=name, retries=cfg["reliability"]["retries"],
          retry_delay_seconds=cfg["reliability"]["delays_s"], retry_condition_fn=observe.retry_condition,
          timeout_seconds=cfg["reliability"]["max_task_seconds"], cache_policy=NO_CACHE,
          persist_result=False, tags=[f"owner:{cfg['owner']}"])
    def invoke(ctx, previous=None):
        return observe.execute(ctx, name, function, previous)
    return invoke


collect = step("collect", source.collect)
clean = step("clean", transform.clean)
enrich = step("enrich", transform.enrich)
recommend = step("recommend", ranking.recommend)
publish = step("publish", store.publish)
make_report = step("report", report.report)


@flow(name="music-daily", retries=0, timeout_seconds=900, persist_result=False)
def daily(business_date: str | None = None, environment: str | None = None,
          source_url: str | None = None, source_timeout_s: float | None = None):
    with observe.managed_run(flow_run.id, business_date, environment, source_url, source_timeout_s) as ctx:
        raw = collect(ctx)
        normalized = clean(ctx, raw)
        enriched = enrich(ctx, normalized)
        ranked = recommend(ctx, enriched)
        loaded = publish(ctx, ranked)
        make_report(ctx, loaded)
        return ctx["run_id"]


if __name__ == "__main__":
    daily.serve(name="daily", schedule=Cron(cfg["schedule"]["cron"], timezone=cfg["schedule"]["timezone"]),
                global_limit=1, limit=1, pause_on_shutdown=False, tags=["practice9", "lastfm"])
