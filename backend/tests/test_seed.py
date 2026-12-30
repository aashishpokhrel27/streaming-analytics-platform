"""Tests for the seed data generator (app.seed).

The generator is only useful if its output is always valid: every event it
produces must pass the same schema validation the API applies, and the
same seed must always produce the same events (reproducible demos).
"""

import json
import random

import pytest

from app.schemas import validate_event
from app.seed import (
    TYPE_WEIGHTS,
    generate_event,
    generate_events,
    main,
    parse_args,
    send_events,
)


def test_same_seed_gives_same_events():
    assert generate_events(50, seed=42) == generate_events(50, seed=42)


def test_different_seeds_give_different_events():
    assert generate_events(50, seed=1) != generate_events(50, seed=2)


def test_every_generated_event_passes_schema_validation():
    for seed in range(5):
        for event in generate_events(200, seed=seed):
            # Must not raise; the validated payload equals what was sent.
            assert validate_event(
                event["event_type"], event["payload"], event["schema_version"]
            ) == event["payload"]


def test_generated_events_cover_all_types_with_page_views_dominant():
    events = generate_events(2000, seed=7)
    counts = {event_type: 0 for event_type in TYPE_WEIGHTS}
    for event in events:
        counts[event["event_type"]] += 1
    assert all(count > 0 for count in counts.values())
    assert counts["page_view"] > counts["click"] > counts["purchase"]
    # Roughly the configured weights (0.55 / 0.25 / 0.08 / 0.12).
    assert 0.45 < counts["page_view"] / 2000 < 0.65
    assert 0.04 < counts["purchase"] / 2000 < 0.12


def test_types_filter_limits_generated_types():
    events = generate_events(100, seed=1, event_types=["purchase"])
    assert events and all(event["event_type"] == "purchase" for event in events)


def test_generate_event_has_required_fields():
    event = generate_event(random.Random(3))
    assert set(event) == {"event_type", "source", "payload", "schema_version"}
    assert event["schema_version"] == 1
    assert event["source"] in ("web", "mobile", "api")


class _FakeResponse:
    def __init__(self, status_code):
        self.status_code = status_code
        self.text = "" if status_code == 202 else "Unprocessable Entity"


class _FakeClient:
    def __init__(self, status_codes):
        self.status_codes = status_codes
        self.posts = []

    def post(self, path, json=None):
        self.posts.append((path, json))
        code = self.status_codes.pop(0) if self.status_codes else 202
        return _FakeResponse(code)

    def close(self):
        pass


def test_send_events_counts_accepted_and_rejected():
    events = generate_events(3, seed=5)
    client = _FakeClient([202, 422, 202])
    result = send_events(events, "http://localhost:8000", rate_per_second=0, client=client)
    assert result == {"accepted": 2, "rejected": 1}
    assert len(client.posts) == 3
    assert client.posts[0] == ("/events", events[0])


def test_dry_run_prints_valid_json_without_sending(capsys):
    assert main(["--count", "5", "--seed", "9", "--dry-run"]) == 0
    events = json.loads(capsys.readouterr().out)
    assert len(events) == 5
    assert events == generate_events(5, seed=9)


def test_main_sends_events_and_reports_counts(monkeypatch, capsys):
    client = _FakeClient([202] * 4)
    monkeypatch.setattr("app.seed.httpx.Client", lambda **kwargs: client)
    assert main(["--count", "4", "--rate", "0"]) == 0
    out = capsys.readouterr().out
    assert "4 accepted, 0 rejected" in out
    assert len(client.posts) == 4


def test_main_returns_nonzero_when_backend_unreachable(monkeypatch):
    import httpx

    def _raise(**kwargs):
        raise httpx.ConnectError("refused", request=None)

    monkeypatch.setattr("app.seed.httpx.Client", _raise)
    assert main(["--count", "2", "--rate", "0"]) == 1


def test_parse_args_defaults():
    args = parse_args([])
    assert args.count == 100
    assert args.rate == 10.0
    assert args.seed is None
    assert args.types is None
    assert args.api_url == "http://localhost:8000"
    assert args.dry_run is False


def test_parse_args_rejects_unknown_type():
    with pytest.raises(SystemExit):
        parse_args(["--types", "page_view,bogus"])


def test_parse_args_rejects_negative_count():
    with pytest.raises(SystemExit):
        parse_args(["--count", "-1"])
