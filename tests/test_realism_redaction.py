"""
test_realism_redaction.py

A database URL carries credentials. When the realism layer fails to connect,
load a series or probe the schema, the failure is logged; the log line must
name the exception class and must not contain the URL's password.
"""

from __future__ import annotations

from typing import Any

import pytest

import knot_shore.realism as realism

PASSWORD = "S3cretPassw0rd"
DB_URL = f"postgresql://realism_user:{PASSWORD}@db.example.invalid:5432/economic"


class _RecordingLogger:
    """Stand-in for the module logger that keeps every event it receives."""

    def __init__(self) -> None:
        self.events: list[tuple[str, str, dict[str, Any]]] = []

    def _record(self, level: str, event: str, **fields: Any) -> None:
        self.events.append((level, event, fields))

    def warning(self, event: str, **fields: Any) -> None:
        self._record("warning", event, **fields)

    def info(self, event: str, **fields: Any) -> None:
        self._record("info", event, **fields)

    def rendered(self) -> str:
        return " ".join(f"{lvl} {ev} {fields}" for lvl, ev, fields in self.events)

    def find(self, event: str) -> dict[str, Any]:
        matches = [fields for _, ev, fields in self.events if ev == event]
        assert matches, f"no {event!r} event logged; got: {self.rendered()}"
        return matches[0]


@pytest.fixture
def recorder(monkeypatch):
    rec = _RecordingLogger()
    monkeypatch.setattr(realism, "logger", rec)
    return rec


@pytest.fixture(autouse=True)
def _fresh_state():
    realism.clear_cache()
    yield
    realism.clear_cache()


class _LeakyError(RuntimeError):
    """An error whose message embeds the connection URL, as driver errors can."""


def test_connect_failure_log_has_class_and_no_password(monkeypatch, recorder):
    pytest.importorskip("sqlalchemy")
    import sqlalchemy

    monkeypatch.setenv("KNOT_SHORE_DB_URL", DB_URL)

    def fail(url, **_kwargs):
        raise _LeakyError(f"could not connect using {url}")

    monkeypatch.setattr(sqlalchemy, "create_engine", fail)

    assert realism._get_engine() is None

    fields = recorder.find("realism_db_connect_failed")
    assert fields["error_type"] == "_LeakyError"
    assert "could not connect" in fields["error"]
    assert PASSWORD not in recorder.rendered()


def test_connect_failure_log_hides_password_containing_at_sign(monkeypatch, recorder):
    pytest.importorskip("sqlalchemy")
    import sqlalchemy

    tricky = "p@ss/w0rd"
    url = f"postgresql://realism_user:{tricky}@db.example.invalid/economic"
    monkeypatch.setenv("KNOT_SHORE_DB_URL", url)

    def fail(u, **_kwargs):
        raise _LeakyError(f"bad url {u}")

    monkeypatch.setattr(sqlalchemy, "create_engine", fail)

    realism._get_engine()

    rendered = recorder.rendered()
    assert tricky not in rendered
    assert "p@ss" not in rendered
    assert "w0rd" not in rendered


def test_series_load_failure_log_has_class_and_no_password(monkeypatch, recorder):
    monkeypatch.setenv("KNOT_SHORE_DB_URL", DB_URL)

    class _Engine:
        def connect(self):
            raise _LeakyError(f"connection to {DB_URL} refused")

    frame = realism._load_series_from_db(_Engine(), "UNRATE")

    assert list(frame.columns) == ["date", "value"]
    assert frame.empty
    fields = recorder.find("realism_db_load_failed")
    assert fields["series"] == "UNRATE"
    assert fields["error_type"] == "_LeakyError"
    assert PASSWORD not in recorder.rendered()


def test_series_probe_failure_log_has_class_and_no_password(monkeypatch, recorder):
    monkeypatch.setenv("KNOT_SHORE_DB_URL", DB_URL)

    class _Engine:
        def connect(self):
            raise _LeakyError(f"connection to {DB_URL} refused")

    monkeypatch.setattr(realism, "_get_engine", lambda: _Engine())

    assert realism._resolve_source() == "bundled_fixture"

    fields = recorder.find("realism_db_series_probe_failed")
    assert fields["error_type"] == "_LeakyError"
    assert PASSWORD not in recorder.rendered()


def test_redaction_keeps_the_rest_of_the_message():
    msg = realism._redact_credentials(
        f"FATAL: password authentication failed for {DB_URL} (attempt 2)"
    )
    assert PASSWORD not in msg
    assert "realism_user" not in msg
    assert "db.example.invalid:5432/economic" in msg
    assert "password authentication failed" in msg
    assert "(attempt 2)" in msg


def test_redaction_handles_password_query_parameter():
    msg = realism._redact_credentials(
        "dsn: host=db.example.invalid password=hunter2 user=x"
    )
    assert "hunter2" not in msg
    assert "host=db.example.invalid" in msg
