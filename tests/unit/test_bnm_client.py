"""BNM client behaviour, using recorded response shapes and no network access."""
import json
import subprocess
from datetime import date

import pytest

from bank_pipeline import bnm_client
from bank_pipeline.bnm_client import (
    ACCEPT_HEADER,
    BnmApiError,
    BnmClient,
    FxRate,
    HttpResponse,
    TransportError,
    curl_fetch,
    parse_curl_output,
)
from bank_pipeline.extract_fx import fetch_rates, fetch_start, months_between

BASE = "https://bnm.test/public"
USD_URL = f"{BASE}/exchange-rate/USD/year/2026/month/10?session=1700&quote=rm"
JPY_URL = f"{BASE}/exchange-rate/JPY/year/2026/month/10?session=1700&quote=rm"

USD_MONTH = {
    "data": {
        "currency_code": "USD",
        "unit": 1,
        "rate": [
            {"date": "2026-10-01", "buying_rate": 4.10, "selling_rate": 4.20, "middle_rate": 4.15},
            {"date": "2026-10-02", "buying_rate": 4.11, "selling_rate": 4.21, "middle_rate": None},
        ],
    },
    "meta": {"quote": "rm", "session": "1700", "last_updated": "2026-10-02 17:00:00", "total_result": 2},
}
JPY_MONTH = {
    "data": {
        "currency_code": "JPY",
        "unit": 100,
        "rate": [{"date": "2026-10-01", "buying_rate": 2.70, "selling_rate": 2.80, "middle_rate": 2.75}],
    },
    "meta": {"quote": "rm", "session": "1700", "last_updated": "2026-10-01 17:00:00", "total_result": 1},
}


class FakeBnm:
    """Stands in for curl: answers each URL from a queue of responses or errors."""

    def __init__(self):
        self.answers = {}
        self.calls = []

    def reply(self, url, *answers):
        self.answers.setdefault(url, []).extend(answers)

    def __call__(self, url, headers, timeout_seconds):
        self.calls.append((url, headers))
        answer = self.answers[url].pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def ok(payload):
    return HttpResponse(200, {"content-type": "application/json"}, json.dumps(payload))


def status(code, headers=None):
    return HttpResponse(code, headers or {}, "")


@pytest.fixture
def waits():
    return []


@pytest.fixture
def bnm():
    return FakeBnm()


@pytest.fixture
def client(bnm, waits):
    return BnmClient(BASE, max_attempts=3, backoff_seconds=2, sleep=waits.append, fetch=bnm)


def test_sends_the_required_header_and_closing_session(client, bnm):
    bnm.reply(USD_URL, ok(USD_MONTH))
    client.get_month("USD", 2026, 10)
    url, headers = bnm.calls[0]
    assert headers["Accept"] == ACCEPT_HEADER
    assert "session=1700" in url
    assert "quote=rm" in url


def test_parses_a_month_of_rates(client, bnm):
    bnm.reply(USD_URL, ok(USD_MONTH))
    rates = client.get_month("USD", 2026, 10)
    assert rates[0] == FxRate("USD", 1, "2026-10-01", 4.10, 4.20, 4.15, "1700", "2026-10-02 17:00:00")
    assert rates[1].middle_rate is None


def test_keeps_the_per_100_unit_for_jpy(client, bnm):
    bnm.reply(JPY_URL, ok(JPY_MONTH))
    assert client.get_month("JPY", 2026, 10)[0].unit == 100


def test_empty_month_returned_as_a_list_gives_no_rates(client, bnm):
    bnm.reply(USD_URL, ok({"data": [], "meta": {"total_result": 0}}))
    assert client.get_month("USD", 2026, 10) == []


def test_404_means_no_data_and_is_not_retried(client, bnm, waits):
    bnm.reply(USD_URL, HttpResponse(404, {}, '{"message": "No records found.", "code": 404}'))
    assert client.get_month("USD", 2026, 10) == []
    assert len(bnm.calls) == 1
    assert waits == []


@pytest.mark.parametrize("code", [429, 500, 502, 503, 504])
def test_temporary_errors_are_retried_until_success(client, bnm, waits, code):
    bnm.reply(USD_URL, status(code), ok(USD_MONTH))
    assert len(client.get_month("USD", 2026, 10)) == 2
    assert waits == [2]


def test_timeouts_are_retried_with_doubling_waits(client, bnm, waits):
    bnm.reply(USD_URL, TransportError("curl exit code 28: timed out"), TransportError("curl exit code 7: refused"))
    bnm.reply(USD_URL, ok(USD_MONTH))
    assert len(client.get_month("USD", 2026, 10)) == 2
    assert waits == [2, 4]


def test_retry_after_header_is_honoured(client, bnm, waits):
    bnm.reply(USD_URL, status(429, {"retry-after": "7"}), ok(USD_MONTH))
    client.get_month("USD", 2026, 10)
    assert waits == [7]


def test_raises_after_the_last_attempt(client, bnm):
    bnm.reply(USD_URL, status(503), status(503), status(503))
    with pytest.raises(BnmApiError, match="after 3 attempts"):
        client.get_month("USD", 2026, 10)
    assert len(bnm.calls) == 3


@pytest.mark.parametrize("code", [400, 403])
def test_a_client_error_fails_immediately(client, bnm, waits, code):
    bnm.reply(USD_URL, status(code))
    with pytest.raises(BnmApiError, match=f"HTTP {code}"):
        client.get_month("USD", 2026, 10)
    assert waits == []


def test_a_body_that_is_not_json_fails_clearly(client, bnm):
    bnm.reply(USD_URL, HttpResponse(200, {}, "<!DOCTYPE html>"))
    with pytest.raises(BnmApiError, match="not JSON"):
        client.get_month("USD", 2026, 10)


def test_parses_curl_headers_and_body():
    response = parse_curl_output('HTTP/2 429\r\nServer: cloudflare\r\nRetry-After: 7\r\n\r\n{"a": 1}')
    assert response == HttpResponse(429, {"server": "cloudflare", "retry-after": "7"}, '{"a": 1}')


def test_uses_the_last_header_block_after_a_proxy():
    output = 'HTTP/1.1 200 Connection established\r\n\r\nHTTP/2 200\r\ncontent-type: application/json\r\n\r\n{"a": 1}'
    response = parse_curl_output(output)
    assert response.status_code == 200
    assert json.loads(response.body) == {"a": 1}


def test_output_without_a_status_line_is_a_transport_error():
    with pytest.raises(TransportError):
        parse_curl_output("")


def test_curl_is_called_with_the_header_and_time_limit(monkeypatch):
    seen = {}

    def fake_run(command, **kwargs):
        seen["command"] = command
        return subprocess.CompletedProcess(command, 0, b"HTTP/2 200\r\n\r\n{}", b"")

    monkeypatch.setattr(bnm_client.subprocess, "run", fake_run)
    assert curl_fetch(USD_URL, {"Accept": ACCEPT_HEADER}, 30).status_code == 200
    command = seen["command"]
    assert command[0] == "curl"
    assert "--http1.1" in command
    assert command[command.index("--max-time") + 1] == "30"
    assert f"Accept: {ACCEPT_HEADER}" in command
    assert command[-1] == USD_URL


def test_a_failed_curl_run_is_a_transport_error(monkeypatch):
    def fake_run(command, **kwargs):
        return subprocess.CompletedProcess(command, 28, b"", b"curl: (28) Operation timed out")

    monkeypatch.setattr(bnm_client.subprocess, "run", fake_run)
    with pytest.raises(TransportError, match="exit code 28"):
        curl_fetch(USD_URL, {"Accept": ACCEPT_HEADER}, 30)


def test_months_between_crosses_a_year_end():
    assert months_between(date(2026, 11, 20), date(2027, 1, 5)) == [(2026, 11), (2026, 12), (2027, 1)]


def test_first_run_reaches_past_the_history():
    assert fetch_start(None, date(2026, 11, 18), 7) == date(2026, 11, 1)


def test_later_runs_look_back_from_the_newest_rate_held():
    assert fetch_start(date(2026, 11, 13), date(2026, 11, 18), 7) == date(2026, 11, 3)


def test_fetch_rates_keeps_only_dates_in_range(client, bnm):
    bnm.reply(USD_URL, ok(USD_MONTH))
    rates = fetch_rates(client, ("USD",), date(2026, 10, 2), date(2026, 10, 31))
    assert [rate.rate_date for rate in rates] == ["2026-10-02"]
