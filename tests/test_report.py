from pipeline import report, store


def test_resending_an_alert_preserves_the_latest_report(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    def completed(run_id, status, hour):
        ctx = {"directory": str(tmp_path / "runs" / run_id)}
        store.artifact(ctx, "state", {"run_id": run_id, "status": status, "steps": [],
                       "owner": "student", "environment": "test", "business_date": "2026-12-03",
                       "started_at": f"2026-12-03T{hour}:00:00Z"})
        report.render(ctx, publish_latest=True)
        return ctx

    old = completed("old", "FAILED", "08")
    latest = completed("new", "SUCCESS", "09")
    index = tmp_path / "reports" / "index.html"
    expected = index.read_text(encoding="utf-8")
    assert 'href="runs/new.html"' in expected

    for ctx, name in [(old, "old"), (latest, "new")]:
        state = store.read(tmp_path / "runs" / name / "state.json")
        state["alert"] = {"status": "DELIVERED", "message_id": 123}
        store.artifact(ctx, "state", state)
        report.render(ctx)
        page = (tmp_path / "reports" / "runs" / f"{name}.html").read_text(encoding="utf-8")
        assert "ДОСТАВЛЕНО" in page
        assert index.read_text(encoding="utf-8") == expected
