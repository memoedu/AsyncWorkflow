from datetime import datetime, timedelta, timezone
import json
from urllib.parse import urlsplit

import httpx
from prefect.runner import Runner
from prefect.settings import PREFECT_API_URL
from prefect.testing.utilities import prefect_test_harness

from async_workflow.command_inbox import deployments
from async_workflow.core import Settings


def test_runner_reconnect_preserves_queued_scans(tmp_path, monkeypatch):
    cfg = Settings(root=tmp_path, artifacts=tmp_path / "artifacts",
                   ffprobe=tmp_path / "ffprobe", codex=tmp_path / "codex")
    monkeypatch.setattr(Settings, "load", classmethod(lambda cls: cfg))
    monkeypatch.setenv("PREFECT_SERVER_ANALYTICS_ENABLED", "false")
    config_path = tmp_path / "command-inbox.json"
    config = dict(document_id="fixture", inbox_id="inbox", archive_id="archive", cwd=str(tmp_path),
                  approved_rules_hash="fixture", enabled=True, interval_seconds=1800)
    config_path.write_text(json.dumps(config), encoding="utf-8")

    with prefect_test_harness(server_startup_timeout=90):
        url = PREFECT_API_URL.value()
        address = urlsplit(url)
        assert address.hostname == "127.0.0.1" and address.port != 4200
        with httpx.Client(base_url=url.rstrip("/") + "/", trust_env=False, timeout=20) as api:
            def register():
                return str(Runner(pause_on_shutdown=False).add_deployment(deployments()[0]))

            deployment_id = register()
            path = f"deployments/{deployment_id}"

            def definition():
                return api.get(path).raise_for_status().json()

            def queued():
                query = {"deployments": {"id": {"any_": [deployment_id]}},
                         "flow_runs": {"state": {"type": {"any_": ["SCHEDULED"]}}}}
                data = api.post("flow_runs/filter", json=query).raise_for_status().json()
                return {v["id"]: v["expected_start_time"] for v in data if v["auto_scheduled"]}

            start = datetime.now(timezone.utc) + timedelta(minutes=1)
            api.post(f"{path}/schedule", json={
                "start_time": start.isoformat(), "end_time": (start + timedelta(hours=3)).isoformat(),
                "min_runs": 3, "max_runs": 3,
            }).raise_for_status()
            original = definition()["schedules"][0]
            original_runs = queued()
            assert len(original_runs) >= 3
            assert register() == deployment_id
            assert str(deployments()[0].apply()) == deployment_id
            assert definition()["schedules"][0]["id"] == original["id"]
            assert definition()["schedules"][0]["schedule"] == original["schedule"]
            assert original_runs.items() <= queued().items()

            config.update(interval_seconds=3600, enabled=False)
            config_path.write_text(json.dumps(config), encoding="utf-8")
            assert register() == deployment_id
            updated = definition()
            assert updated["paused"] is True
            assert updated["schedules"][0]["id"] == original["id"]
            assert updated["schedules"][0]["schedule"]["interval"] == 3600
            assert updated["schedules"][0]["schedule"]["anchor_date"] == original["schedule"]["anchor_date"]

            api.post(f"{path}/schedules", json=[{
                "slug": "extra", "active": False, "schedule": {"cron": "0 10 * * *", "timezone": "UTC"},
            }]).raise_for_status()
            ids = {s["id"] for s in definition()["schedules"]}
            assert len(ids) == 2
            assert register() == deployment_id
            config["enabled"] = True
            config_path.write_text(json.dumps(config), encoding="utf-8")
            assert register() == deployment_id
            resumed = definition()
            assert resumed["paused"] is False
            assert {s["id"] for s in resumed["schedules"]} == ids

            revised = deployments()[0]
            revised.description = "Updated scan description"
            assert str(revised.apply()) == deployment_id
            assert str(revised.apply()) == deployment_id
            assert definition()["description"] == revised.description
            assert {s["id"] for s in definition()["schedules"]} == ids
