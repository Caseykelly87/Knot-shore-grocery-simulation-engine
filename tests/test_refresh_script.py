"""
Tests for the retry wrapper in scripts/refresh_economic_fixtures.py.

The wrapper must not leak the API key (requests puts the request URL, key
included, in its error text) and must not retry client errors. HTTP is
stubbed; nothing here touches the network or reads .env.
"""

from __future__ import annotations

import importlib.util
import json
import logging
from pathlib import Path
from types import ModuleType

import pytest

requests = pytest.importorskip("requests")

SECRET = "k3y-0123456789abcdef"
FRED_URL = f"https://api.stlouisfed.org/fred/series/observations?series_id=UNRATE&api_key={SECRET}"
GOOD_FRED = {"observations": [{"date": "2024-01-01", "value": "3.7"}]}


@pytest.fixture(scope="module")
def script() -> ModuleType:
    path = Path(__file__).resolve().parents[1] / "scripts" / "refresh_economic_fixtures.py"
    spec = importlib.util.spec_from_file_location("refresh_economic_fixtures_under_test", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(autouse=True)
def no_sleep_no_env_keys(script, monkeypatch):
    sleeps: list[float] = []
    monkeypatch.setattr(script.time, "sleep", sleeps.append)
    monkeypatch.delenv("FRED_API_KEY", raising=False)
    monkeypatch.delenv("BLS_API_KEY", raising=False)
    return sleeps


def _response(status: int, body: dict | None = None) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status
    resp.url = FRED_URL
    resp.reason = "Stub"
    resp._content = json.dumps(body or {}).encode()
    return resp


class _StubGet:
    """Stands in for requests.get: replays a script of responses or exceptions."""

    def __init__(self, *outcomes):
        self.outcomes = list(outcomes)
        self.calls = 0

    def __call__(self, url, params=None, timeout=None):
        self.calls += 1
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def _everything_logged_and_raised(caplog, exc) -> str:
    parts = [str(exc), repr(exc), repr(exc.__cause__), repr(exc.__context__)]
    for record in caplog.records:
        parts.append(record.getMessage())
        parts.append(json.dumps(record.__dict__, default=str))
    return "\n".join(parts)


def test_redact_secrets_masks_key_parameters(script):
    text = f"401 for url: https://x/y?series_id=A&api_key={SECRET}&file_type=json"
    out = script.redact_secrets(text)
    assert SECRET not in out
    assert "api_key=REDACTED&file_type=json" in out
    assert script.redact_secrets("registrationkey=abc123") == "registrationkey=REDACTED"


def test_redact_secrets_masks_configured_key_anywhere(script, monkeypatch):
    monkeypatch.setenv("BLS_API_KEY", "bls-secret-value")
    assert "bls-secret-value" not in script.redact_secrets("echoed: bls-secret-value")


def test_client_error_fails_at_once_without_the_key(script, caplog, no_sleep_no_env_keys):
    stub = _StubGet(_response(401), _response(200, GOOD_FRED))
    with pytest.MonkeyPatch.context() as mp, caplog.at_level(logging.DEBUG):
        mp.setattr(requests, "get", stub)
        with pytest.raises(requests.exceptions.HTTPError) as info:
            script.fetch_fred_series("unemployment_rate", "UNRATE", SECRET)

    assert stub.calls == 1, "a 4xx must not be retried"
    assert no_sleep_no_env_keys == []
    assert "401" in str(info.value)
    assert SECRET not in _everything_logged_and_raised(caplog, info.value)


def test_not_found_is_also_not_retried(script):
    stub = _StubGet(_response(404))
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(requests, "get", stub)
        with pytest.raises(requests.exceptions.HTTPError):
            script.fetch_fred_series("unemployment_rate", "UNRATE", SECRET)
    assert stub.calls == 1


def test_server_error_is_retried_then_raised_without_the_key(
    script, caplog, no_sleep_no_env_keys
):
    stub = _StubGet(_response(503), _response(503), _response(503))
    with pytest.MonkeyPatch.context() as mp, caplog.at_level(logging.DEBUG):
        mp.setattr(requests, "get", stub)
        with pytest.raises(requests.exceptions.HTTPError) as info:
            script.fetch_fred_series("unemployment_rate", "UNRATE", SECRET)

    assert stub.calls == 3
    assert no_sleep_no_env_keys == [1, 2]
    assert SECRET not in _everything_logged_and_raised(caplog, info.value)


def test_connection_error_text_is_redacted(script, caplog):
    boom = requests.exceptions.ConnectionError(f"Max retries exceeded with url: {FRED_URL}")
    stub = _StubGet(boom, boom, boom)
    with pytest.MonkeyPatch.context() as mp, caplog.at_level(logging.DEBUG):
        mp.setattr(requests, "get", stub)
        with pytest.raises(requests.exceptions.ConnectionError) as info:
            script.fetch_fred_series("unemployment_rate", "UNRATE", SECRET)

    assert stub.calls == 3
    assert SECRET not in _everything_logged_and_raised(caplog, info.value)
    assert "api_key=REDACTED" in str(info.value)


def test_transient_failure_then_success_returns_data(script):
    stub = _StubGet(_response(502), _response(200, GOOD_FRED))
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(requests, "get", stub)
        frame = script.fetch_fred_series("unemployment_rate", "UNRATE", SECRET)

    assert stub.calls == 2
    assert frame["value"].tolist() == [3.7]
    assert frame["series_name"].tolist() == ["unemployment_rate"]


def test_bls_client_error_is_not_retried_and_logs_no_key(script, caplog):
    calls = []

    def stub_post(url, json=None, headers=None, timeout=None):
        calls.append(url)
        resp = _response(403)
        resp.url = f"{url}?registrationkey={SECRET}"
        return resp

    with pytest.MonkeyPatch.context() as mp, caplog.at_level(logging.DEBUG):
        mp.setattr(requests, "post", stub_post)
        with pytest.raises(requests.exceptions.HTTPError) as info:
            script.fetch_bls_batch({"avg_wages": "CES0500000003"}, SECRET)

    assert len(calls) == 1
    assert SECRET not in _everything_logged_and_raised(caplog, info.value)


def test_bls_error_payload_echoing_the_key_does_not_leak(script, monkeypatch, caplog):
    monkeypatch.setenv("BLS_API_KEY", SECRET)
    body = {"status": "REQUEST_NOT_PROCESSED", "message": [f"bad key {SECRET}"]}

    def stub_post(url, json=None, headers=None, timeout=None):
        return _response(200, body)

    monkeypatch.setattr(requests, "post", stub_post)
    with caplog.at_level(logging.DEBUG), pytest.raises(RuntimeError) as info:
        script.fetch_bls_batch({"avg_wages": "CES0500000003"}, SECRET)

    assert "BLS API error" in str(info.value)
    assert SECRET not in _everything_logged_and_raised(caplog, info.value)


def test_fred_malformed_payload_error_does_not_leak_a_key_in_the_series_id(
    script, monkeypatch, caplog
):
    monkeypatch.setenv("FRED_API_KEY", SECRET)
    stub = _StubGet(_response(200, {"error_message": f"api_key={SECRET}"}))
    monkeypatch.setattr(requests, "get", stub)

    with caplog.at_level(logging.DEBUG), pytest.raises(RuntimeError) as info:
        script.fetch_fred_series("unemployment", f"UNRATE-{SECRET}", SECRET)

    assert SECRET not in _everything_logged_and_raised(caplog, info.value)
