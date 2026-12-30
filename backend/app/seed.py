"""Seed data generator: realistic events for demos.

Generates events that look like real product traffic and sends them to the
running backend (``POST /events``), so the dashboard has something to show
without manual curl calls. Every generated payload is built from the
registered Pydantic models in :mod:`app.schemas`, so the seed data always
passes the same validation the API applies to real producers.

Usage (from the repo root, with the stack up)::

    python -m app.seed --count 200 --rate 20
    python -m app.seed --count 50 --seed 42 --dry-run   # print, don't send

Or as a one-shot Compose service (profile ``tools``)::

    docker compose --profile tools run --rm seed

Options:
  --count N       how many events to generate (default 100)
  --rate R        events per second to send (default 10)
  --seed N        random seed; the same seed always produces the same events
  --types T       comma-separated event types to include, e.g. page_view,click
  --api-url URL   backend base URL (default $SEED_API_URL or http://localhost:8000)
  --dry-run       print the events as JSON instead of sending them
"""

import argparse
import json
import os
import random
import sys
import time
from typing import Any

import httpx

from .schemas import (
    ClickPayloadV1,
    PageViewPayloadV1,
    PurchasePayloadV1,
    SignupPayloadV1,
)

DEFAULT_API_URL = "http://localhost:8000"
DEFAULT_COUNT = 100
DEFAULT_RATE = 10.0

# Realistic pools the generator draws from. Weighted picks keep the mix
# close to what a small product sees: mostly page views, then clicks,
# a few signups, and occasional purchases.
PAGES = [
    "/",
    "/pricing",
    "/features",
    "/docs/getting-started",
    "/docs/api",
    "/blog/streaming-101",
    "/blog/kafka-vs-polling",
    "/search",
    "/dashboard",
    "/settings",
    "/checkout",
]
REFERRERS = ["https://google.com", "https://github.com", "https://x.com", None]
SOURCES = ["web", "mobile", "api"]
SOURCE_WEIGHTS = [0.7, 0.2, 0.1]
ELEMENTS = [
    "signup-button",
    "nav-pricing-link",
    "hero-cta",
    "docs-sidebar-link",
    "checkout-submit",
    "search-box",
    "dashboard-refresh",
]
PLANS = ["free", "pro", "team"]
CURRENCIES = ["USD", "EUR", "GBP"]
TYPE_WEIGHTS = {
    "page_view": 0.55,
    "click": 0.25,
    "purchase": 0.08,
    "signup": 0.12,
}


def _maybe(rng: random.Random, value: Any, probability: float = 0.7) -> Any:
    """Return ``value`` with the given probability, else None."""
    return value if rng.random() < probability else None


def _user_id(rng: random.Random) -> str:
    return f"user-{rng.randint(1, 500):04d}"


def _page_view_payload(rng: random.Random) -> dict[str, Any]:
    return PageViewPayloadV1(
        page=rng.choice(PAGES),
        referrer=_maybe(rng, rng.choice([r for r in REFERRERS if r])),
        user_id=_maybe(rng, _user_id(rng)),
    ).model_dump(exclude_none=True)


def _click_payload(rng: random.Random) -> dict[str, Any]:
    return ClickPayloadV1(
        element=rng.choice(ELEMENTS),
        page=_maybe(rng, rng.choice(PAGES)),
        user_id=_maybe(rng, _user_id(rng)),
    ).model_dump(exclude_none=True)


def _purchase_payload(rng: random.Random) -> dict[str, Any]:
    return PurchasePayloadV1(
        order_id=f"order-{rng.randint(10000, 99999)}",
        amount=round(rng.uniform(5.0, 250.0), 2),
        currency=rng.choice(CURRENCIES),
        items=_maybe(rng, rng.randint(1, 5)),
    ).model_dump(exclude_none=True)


def _signup_payload(rng: random.Random) -> dict[str, Any]:
    return SignupPayloadV1(
        user_id=_user_id(rng),
        plan=_maybe(rng, rng.choice(PLANS)),
        referral_code=_maybe(rng, f"REF-{rng.randint(1000, 9999)}", 0.3),
    ).model_dump(exclude_none=True)


_PAYLOAD_BUILDERS = {
    "page_view": _page_view_payload,
    "click": _click_payload,
    "purchase": _purchase_payload,
    "signup": _signup_payload,
}


def generate_event(
    rng: random.Random, event_types: list[str] | None = None
) -> dict[str, Any]:
    """Generate one realistic event dict, ready to POST to ``/events``."""
    types = event_types or list(TYPE_WEIGHTS)
    weights = [TYPE_WEIGHTS[event_type] for event_type in types]
    event_type = rng.choices(types, weights=weights, k=1)[0]
    return {
        "event_type": event_type,
        "source": rng.choices(SOURCES, weights=SOURCE_WEIGHTS, k=1)[0],
        "payload": _PAYLOAD_BUILDERS[event_type](rng),
        "schema_version": 1,
    }


def generate_events(
    count: int, seed: int | None = None, event_types: list[str] | None = None
) -> list[dict[str, Any]]:
    """Generate ``count`` events. The same ``seed`` always gives the same list."""
    rng = random.Random(seed)
    return [generate_event(rng, event_types) for _ in range(count)]


def send_events(
    events: list[dict[str, Any]],
    api_url: str,
    rate_per_second: float = DEFAULT_RATE,
    client: httpx.Client | None = None,
) -> dict[str, int]:
    """POST each event to ``{api_url}/events`` at the requested rate.

    Returns ``{"accepted": N, "rejected": M}``. A connection failure raises
    :class:`httpx.HTTPError` so the caller can report it plainly; a 422
    from the API counts as rejected, not as a crash.
    """
    own_client = client is None
    client = client or httpx.Client(base_url=api_url, timeout=10.0)
    accepted = rejected = 0
    try:
        for index, event in enumerate(events):
            if index > 0 and rate_per_second > 0:
                time.sleep(1.0 / rate_per_second)
            response = client.post("/events", json=event)
            if response.status_code == 202:
                accepted += 1
            else:
                rejected += 1
                print(
                    f"Rejected event {index} ({event['event_type']}): "
                    f"{response.status_code} {response.text[:200]}",
                    file=sys.stderr,
                )
    finally:
        if own_client:
            client.close()
    return {"accepted": accepted, "rejected": rejected}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments (``argv`` is injectable for tests)."""
    parser = argparse.ArgumentParser(
        description="Generate realistic events and send them to the backend."
    )
    parser.add_argument("--count", type=int, default=DEFAULT_COUNT)
    parser.add_argument("--rate", type=float, default=DEFAULT_RATE)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--types", type=str, default=None)
    parser.add_argument(
        "--api-url",
        type=str,
        default=os.environ.get("SEED_API_URL", DEFAULT_API_URL),
    )
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.count < 0:
        parser.error("--count must be >= 0")
    if args.rate < 0:
        parser.error("--rate must be >= 0")
    if args.types is not None:
        unknown = sorted(set(args.types.split(",")) - set(TYPE_WEIGHTS))
        if unknown:
            parser.error(f"unknown event type(s): {', '.join(unknown)}")
    return args


def main(argv: list[str] | None = None) -> int:
    """Run the generator. Returns a process exit code."""
    args = parse_args(argv)
    event_types = args.types.split(",") if args.types else None
    events = generate_events(args.count, seed=args.seed, event_types=event_types)
    if args.dry_run:
        print(json.dumps(events, indent=2))
        return 0
    print(f"Sending {len(events)} events to {args.api_url} ...")
    try:
        result = send_events(events, args.api_url, rate_per_second=args.rate)
    except httpx.HTTPError as exc:
        print(f"Could not reach the backend at {args.api_url}: {exc}", file=sys.stderr)
        return 1
    print(f"Done: {result['accepted']} accepted, {result['rejected']} rejected.")
    return 0 if result["rejected"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
