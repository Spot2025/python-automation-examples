"""Fetch a paginated orders API and atomically publish a daily CSV report."""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import re
import sys
import tempfile
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from email.utils import parsedate_to_datetime
from importlib.resources import files
from pathlib import Path
from typing import Callable, Iterable

import httpx


class ReportError(Exception):
    """An expected API, input-data or report failure, safe to show in the CLI."""


@dataclass(frozen=True)
class Order:
    id: str
    day: date
    amount: Decimal
    currency: str
    status: str

    @classmethod
    def parse(cls, record: object) -> Order:
        if not isinstance(record, dict):
            raise ReportError("Order must be a JSON object")
        try:
            order_id = record["id"]
            day_text = record["date"]
            amount = record["amount"]
            currency = record["currency"]
            status = record["status"]
            if not isinstance(order_id, str) or not 1 <= len(order_id) <= 128:
                raise ValueError
            if not isinstance(day_text, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day_text):
                raise ValueError
            day = date.fromisoformat(day_text)
            # Decimal receives a string: money never passes through a float.
            if not isinstance(amount, str) or not re.fullmatch(r"(?:0|[1-9]\d{0,11})\.\d{2}", amount):
                raise ValueError
            if not isinstance(currency, str) or not re.fullmatch(r"[A-Z]{3}", currency):
                raise ValueError
            if status not in ("paid", "cancelled"):
                raise ValueError
        except (KeyError, ValueError, TypeError):
            raise ReportError("Invalid order: expected id, ISO date, amount string, currency and status") from None
        return cls(order_id, day, Decimal(amount), currency, status)


class OrdersClient:
    """GET-only client; retries are bounded and injected sleeping makes tests fast."""

    RETRYABLE = {429, 500, 502, 503, 504}

    def __init__(
        self,
        client: httpx.Client,
        *,
        attempts: int = 3,
        max_pages: int = 100,
        max_orders: int = 10_000,
        max_wait: float = 10.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if attempts < 1 or max_pages < 1 or max_orders < 1 or not math.isfinite(max_wait) or max_wait < 0:
            raise ValueError("Invalid client limits")
        self.client = client
        self.attempts = attempts
        self.max_pages = max_pages
        self.max_orders = max_orders
        self.max_wait = max_wait
        self.sleep = sleep

    def _delay(self, response: httpx.Response | None, attempt: int) -> float:
        delay = min(0.25 * 2**attempt, self.max_wait)
        header = response.headers.get("Retry-After") if response is not None else None
        if header is not None:
            try:
                delay = float(header)
            except ValueError:
                try:
                    until = parsedate_to_datetime(header)
                    if until.tzinfo is None:
                        until = until.replace(tzinfo=timezone.utc)
                    delay = max(0.0, (until - datetime.now(timezone.utc)).total_seconds())
                except (TypeError, ValueError, OverflowError):
                    raise ReportError("Invalid Retry-After header") from None
            if not math.isfinite(delay) or delay < 0:
                raise ReportError("Invalid Retry-After header")
            if delay > self.max_wait:
                # Do not retry earlier than the server permits.
                raise ReportError("Server requested a longer wait; run the report later")
        return delay

    def _page(self, cursor: str | None) -> dict:
        params = {"limit": "100"}
        if cursor is not None:
            params["cursor"] = cursor
        for attempt in range(self.attempts):
            response = None
            try:
                response = self.client.get("orders", params=params)
            except httpx.TransportError:
                if attempt == self.attempts - 1:
                    raise ReportError("API transport failed after bounded retries") from None
            else:
                if response.status_code == 200:
                    try:
                        page = response.json()
                    except ValueError:
                        raise ReportError("API returned invalid JSON") from None
                    if not isinstance(page, dict) or not isinstance(page.get("items"), list):
                        raise ReportError("API page must contain an items array")
                    if "next_cursor" not in page:
                        raise ReportError("API page must include next_cursor (string or null)")
                    return page
                if response.status_code not in self.RETRYABLE:
                    raise ReportError(f"API returned HTTP {response.status_code}; not retrying")
                if attempt == self.attempts - 1:
                    raise ReportError(f"API returned HTTP {response.status_code}; retry limit reached")
            self.sleep(self._delay(response, attempt))
        raise AssertionError("Unreachable")

    def fetch(self) -> list[Order]:
        orders: list[Order] = []
        seen_ids: set[str] = set()
        seen_cursors: set[str] = set()
        cursor = None
        for _ in range(self.max_pages):
            page = self._page(cursor)
            for record in page["items"]:
                order = Order.parse(record)
                if order.id in seen_ids:
                    raise ReportError("Duplicate order ID across pages; refusing to double-count")
                seen_ids.add(order.id)
                orders.append(order)
                if len(orders) > self.max_orders:
                    raise ReportError("Order limit exceeded")
            cursor = page["next_cursor"]
            if cursor is None:
                return orders
            if not isinstance(cursor, str) or not cursor or len(cursor) > 1024:
                raise ReportError("Invalid pagination cursor")
            if cursor in seen_cursors:
                raise ReportError("Repeated pagination cursor")
            seen_cursors.add(cursor)
        raise ReportError("Page limit exceeded")


def summarize(orders: Iterable[Order]) -> list[dict[str, str | int]]:
    totals: dict[tuple[date, str], Decimal] = defaultdict(Decimal)
    counts: dict[tuple[date, str], int] = defaultdict(int)
    for order in orders:
        if order.status == "paid":
            key = (order.day, order.currency)
            totals[key] += order.amount
            counts[key] += 1
    return [
        {"date": day.isoformat(), "currency": currency, "paid_orders": counts[(day, currency)],
         "total_amount": format(totals[(day, currency)], ".2f")}
        for day, currency in sorted(totals)
    ]


def write_report(rows: Iterable[dict], destination: Path) -> None:
    """Replace the old report only after the new file is fully written."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="", dir=destination.parent,
            prefix=f".{destination.name}.", suffix=".tmp", delete=False,
        ) as stream:
            temporary = Path(stream.name)
            writer = csv.DictWriter(stream, fieldnames=["date", "currency", "paid_orders", "total_amount"])
            writer.writeheader()
            writer.writerows(rows)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, destination)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def build_report(client: OrdersClient, destination: Path) -> tuple[int, int]:
    orders = client.fetch()
    rows = summarize(orders)
    write_report(rows, destination)
    return len(orders), len(rows)


def demo_transport() -> httpx.MockTransport:
    pages = json.loads(files("automation_examples").joinpath("fixtures/orders-pages.json").read_text())

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path != "/orders":
            return httpx.Response(404)
        cursor = request.url.params.get("cursor", "first")
        if cursor not in pages:
            return httpx.Response(400)
        return httpx.Response(200, json=pages[cursor])

    return httpx.MockTransport(respond)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--demo", action="store_true", help="Use bundled fake data; no network or keys")
    mode.add_argument("--base-url", help="API base URL ending in /; see the documented contract")
    parser.add_argument("--output", type=Path, default=Path("out/daily-report.csv"))
    args = parser.parse_args(argv)
    headers = {}
    if not args.demo and os.environ.get("REPORT_API_TOKEN"):
        headers["Authorization"] = "Bearer " + os.environ["REPORT_API_TOKEN"]
    try:
        with httpx.Client(
            base_url="https://demo.example/" if args.demo else args.base_url.rstrip("/") + "/",
            headers=headers, timeout=15, follow_redirects=False,
            transport=demo_transport() if args.demo else None,
        ) as http:
            count, rows = build_report(OrdersClient(http), args.output)
    except (ReportError, OSError, httpx.InvalidURL) as error:
        # Do not print API bodies, tokens or URLs from third-party exceptions.
        detail = str(error) if isinstance(error, ReportError) else type(error).__name__
        print(f"Report failed: {detail}", file=sys.stderr)
        return 1
    print(f"Read {count} orders; wrote {rows} rows to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
