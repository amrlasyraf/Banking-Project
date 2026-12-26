"""Failure alerts must report the facts and must never raise."""
import json
import urllib.error
from types import SimpleNamespace

from bank_pipeline import alerts

CONTEXT = {
    "task_instance": SimpleNamespace(dag_id="d", task_id="t", run_id="r", try_number=3),
    "exception": ValueError("boom"),
}


def test_alert_names_the_failed_task_and_error():
    alert = alerts.build_alert(CONTEXT)
    assert (alert["dag_id"], alert["task_id"], alert["run_id"], alert["try_number"]) == ("d", "t", "r", 3)
    assert alert["error"] == "boom"


def test_no_webhook_means_no_network_call(monkeypatch):
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    monkeypatch.setattr(alerts.urllib.request, "urlopen", lambda *a, **k: 1 / 0)
    alerts.notify_failure(CONTEXT)


def test_webhook_receives_a_slack_style_message(monkeypatch):
    sent = []

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    def fake_urlopen(request, timeout):
        sent.append(json.loads(request.data))
        return Response()

    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://hooks.test/x")
    monkeypatch.setattr(alerts.urllib.request, "urlopen", fake_urlopen)
    alerts.notify_failure(CONTEXT)
    assert "d.t" in sent[0]["text"]


def test_webhook_failure_does_not_raise(monkeypatch):
    def broken(*args, **kwargs):
        raise urllib.error.URLError("down")

    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://hooks.test/x")
    monkeypatch.setattr(alerts.urllib.request, "urlopen", broken)
    alerts.notify_failure(CONTEXT)
