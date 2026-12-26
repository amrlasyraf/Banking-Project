"""Client for the Bank Negara Malaysia (BNM) OpenAPI exchange-rate endpoints.

Facts confirmed against the BNM specification and live calls:
- The Accept header below is required. Without it the API returns an HTML 404.
- No API key is needed, and no rate limit is documented.
- Session 1700 is the closing rate. At session 1130, middle_rate can be null.
- JPY is quoted per 100 units, so `unit` must always be used in conversions.
- A month with no rates returns `"data": []`. A missing record returns 404.

Requests go through the curl program, not Python's `requests` library. On 5 Dec 2026
BNM's Cloudflare answered Python's `requests` with a 403 "Just a moment..." challenge, even
with curl's headers, while curl from the same pod got the data. On 26 Dec 2026 it also blocked
curl over HTTP/2, and answered the same request over HTTP/1.1, so curl is told to use HTTP/1.1.
"""
from __future__ import annotations

import json
import logging
import subprocess
import time
from collections.abc import Callable
from dataclasses import dataclass
from urllib.parse import urlencode

log = logging.getLogger(__name__)

ACCEPT_HEADER = "application/vnd.BNM.API.v1+json"
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class BnmApiError(RuntimeError):
    """BNM could not provide a usable answer."""


class TransportError(RuntimeError):
    """No HTTP answer at all: timeout, DNS failure, refused connection."""


@dataclass(frozen=True)
class HttpResponse:
    status_code: int
    headers: dict[str, str]  # names in lower case
    body: str


Fetch = Callable[[str, dict[str, str], float], HttpResponse]


def parse_curl_output(output: str) -> HttpResponse:
    """Splits `curl --dump-header -` output into status, headers and body.

    A proxy adds its own header block before the real one, so the last block is used.
    """
    text = output.replace("\r\n", "\n")
    status, headers = None, {}
    while text.startswith("HTTP/"):
        block, _, text = text.partition("\n\n")
        lines = block.split("\n")
        status = int(lines[0].split()[1])
        headers = {}
        for line in lines[1:]:
            name, _, value = line.partition(":")
            if name:
                headers[name.strip().lower()] = value.strip()
    if status is None:
        raise TransportError("curl output had no HTTP status line")
    return HttpResponse(status, headers, text)


def curl_fetch(url: str, headers: dict[str, str], timeout_seconds: float) -> HttpResponse:
    """GETs one URL with the curl program."""
    command = ["curl", "--silent", "--show-error", "--http1.1", "--max-time", str(timeout_seconds)]
    command += ["--dump-header", "-"]
    for name, value in headers.items():
        command += ["--header", f"{name}: {value}"]
    command.append(url)
    try:
        result = subprocess.run(command, capture_output=True, timeout=timeout_seconds + 10, check=False)
    except subprocess.TimeoutExpired as exc:
        raise TransportError(f"curl did not finish within {timeout_seconds + 10:.0f}s") from exc
    if result.returncode != 0:
        problem = result.stderr.decode("utf-8", errors="replace").strip()
        raise TransportError(f"curl exit code {result.returncode}: {problem}")
    return parse_curl_output(result.stdout.decode("utf-8", errors="replace"))


@dataclass(frozen=True)
class FxRate:
    currency_code: str
    unit: int
    rate_date: str
    buying_rate: float | None
    selling_rate: float | None
    middle_rate: float | None
    session: str
    last_updated: str | None


class BnmClient:
    def __init__(
        self,
        base_url: str = "https://api.bnm.gov.my/public",
        timeout_seconds: float = 30,
        max_attempts: int = 5,
        backoff_seconds: float = 2,
        sleep: Callable[[float], None] = time.sleep,
        fetch: Fetch = curl_fetch,
    ):
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_attempts = max_attempts
        self.backoff_seconds = backoff_seconds
        self.sleep = sleep
        self.fetch = fetch

    def _wait_time(self, attempt: int, response: HttpResponse | None) -> float:
        """Honours BNM's Retry-After header when present, otherwise doubles each time."""
        retry_after = response.headers.get("retry-after") if response is not None else None
        if retry_after and retry_after.isdigit():
            return float(retry_after)
        return self.backoff_seconds * 2 ** (attempt - 1)

    def _get(self, path: str, params: dict) -> dict | None:
        """Returns parsed JSON, or None when BNM has no record. Retries only temporary failures."""
        url = f"{self.base_url}{path}"
        full_url = f"{url}?{urlencode(params)}" if params else url
        last_problem = ""
        for attempt in range(1, self.max_attempts + 1):
            response = None
            try:
                response = self.fetch(full_url, {"Accept": ACCEPT_HEADER}, self.timeout_seconds)
            except TransportError as exc:
                last_problem = str(exc)
            else:
                if response.status_code == 404:
                    return None
                if response.status_code not in RETRYABLE_STATUS:
                    if 200 <= response.status_code < 300:
                        try:
                            return json.loads(response.body)
                        except ValueError as exc:
                            raise BnmApiError(f"BNM returned a body that is not JSON for {url}") from exc
                    raise BnmApiError(f"BNM returned HTTP {response.status_code} for {url}")
                last_problem = f"HTTP {response.status_code}"

            if attempt < self.max_attempts:
                wait = self._wait_time(attempt, response)
                log.warning("BNM attempt %d failed (%s). Retrying in %.0fs", attempt, last_problem, wait)
                self.sleep(wait)
        raise BnmApiError(f"BNM failed after {self.max_attempts} attempts: {last_problem}")

    def get_month(self, currency: str, year: int, month: int, session: str = "1700") -> list[FxRate]:
        """All business-day rates for one currency and month, quoted in MYR."""
        payload = self._get(
            f"/exchange-rate/{currency}/year/{year}/month/{month}",
            {"session": session, "quote": "rm"},
        )
        # An empty month is returned as a list rather than an object.
        data = payload.get("data") if payload else None
        if not data:
            return []

        meta = payload.get("meta") or {}
        return [
            FxRate(
                currency_code=data["currency_code"],
                unit=int(data["unit"]),
                rate_date=item["date"],
                buying_rate=item.get("buying_rate"),
                selling_rate=item.get("selling_rate"),
                middle_rate=item.get("middle_rate"),
                session=str(meta.get("session", session)),
                last_updated=meta.get("last_updated"),
            )
            for item in data.get("rate", [])
        ]
