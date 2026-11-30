import csv
import tempfile
import unittest
from pathlib import Path

import httpx

from automation_examples.api_report import (
    Order, OrdersClient, ReportError, build_report, demo_transport, summarize, write_report,
)


def order(order_id="1", amount="0.10", currency="RUB", status="paid"):
    return {"id": order_id, "date": "2026-11-01", "amount": amount, "currency": currency, "status": status}


def page(items=(), cursor=None):
    return httpx.Response(200, json={"items": list(items), "next_cursor": cursor})


class ApiReportTests(unittest.TestCase):
    def client(self, handler, **limits):
        http = httpx.Client(base_url="https://demo.example/", transport=httpx.MockTransport(handler))
        self.addCleanup(http.close)
        return OrdersClient(http, sleep=lambda _: None, **limits)

    def test_demo_creates_expected_report_from_both_pages(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "report.csv"
            with httpx.Client(base_url="https://demo.example/", transport=demo_transport()) as http:
                self.assertEqual(build_report(OrdersClient(http), output), (6, 3))
            with output.open(newline="") as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual(rows, [
                {"date": "2026-11-01", "currency": "RUB", "paid_orders": "2", "total_amount": "1600.00"},
                {"date": "2026-11-02", "currency": "RUB", "paid_orders": "2", "total_amount": "30.30"},
                {"date": "2026-11-02", "currency": "USD", "paid_orders": "1", "total_amount": "5.00"},
            ])

    def test_money_stays_exact_currencies_separate_cancelled_excluded(self):
        rows = summarize(map(Order.parse, [order("1"), order("2", "0.20"),
                         order("3", "1.00", "USD"), order("4", "9.00", status="cancelled")]))
        self.assertEqual([row["total_amount"] for row in rows], ["0.30", "1.00"])
        self.assertEqual([row["paid_orders"] for row in rows], [2, 1])

    def test_rate_limit_respects_retry_after_then_succeeds(self):
        calls, sleeps = [], []

        def handler(request):
            calls.append(request)
            return httpx.Response(429, headers={"Retry-After": "2"}) if len(calls) == 1 else page([order()])

        client = self.client(handler)
        client.sleep = sleeps.append
        self.assertEqual(len(client.fetch()), 1)
        self.assertEqual(sleeps, [2.0])
        self.assertEqual(len(calls), 2)

    def test_long_retry_after_stops_without_early_retry(self):
        calls = []

        def handler(request):
            calls.append(request)
            return httpx.Response(429, headers={"Retry-After": "3600"})

        with self.assertRaisesRegex(ReportError, "longer wait"):
            self.client(handler).fetch()
        self.assertEqual(len(calls), 1)

    def test_auth_error_is_not_retried(self):
        calls = []

        def handler(request):
            calls.append(request)
            return httpx.Response(401)

        with self.assertRaisesRegex(ReportError, "401"):
            self.client(handler).fetch()
        self.assertEqual(len(calls), 1)

    def test_transport_failure_is_bounded(self):
        calls = []

        def handler(request):
            calls.append(request)
            raise httpx.ReadTimeout("private-url-or-token-must-not-appear", request=request)

        with self.assertRaisesRegex(ReportError, "bounded retries") as raised:
            self.client(handler).fetch()
        self.assertNotIn("private-url", str(raised.exception))
        self.assertEqual(len(calls), 3)

    def test_server_errors_are_bounded(self):
        calls = []

        def handler(request):
            calls.append(request)
            return httpx.Response(503)

        with self.assertRaisesRegex(ReportError, "retry limit"):
            self.client(handler).fetch()
        self.assertEqual(len(calls), 3)

    def test_duplicate_order_id_is_not_silently_counted_twice(self):
        client = self.client(lambda request: page([order()], "next" if "cursor" not in request.url.params else None))
        with self.assertRaisesRegex(ReportError, "Duplicate order"):
            client.fetch()

    def test_pagination_loop_and_missing_end_marker_fail(self):
        with self.assertRaisesRegex(ReportError, "Repeated pagination"):
            self.client(lambda _: page(cursor="same")).fetch()
        with self.assertRaisesRegex(ReportError, "next_cursor"):
            self.client(lambda _: httpx.Response(200, json={"items": []})).fetch()

    def test_page_and_record_limits(self):
        with self.assertRaisesRegex(ReportError, "Page limit"):
            self.client(lambda _: page(cursor="next"), max_pages=1).fetch()
        with self.assertRaisesRegex(ReportError, "Order limit"):
            self.client(lambda _: page([order("1"), order("2")]), max_orders=1).fetch()

    def test_invalid_json_and_bad_records_fail(self):
        with self.assertRaisesRegex(ReportError, "invalid JSON"):
            self.client(lambda _: httpx.Response(200, text="<html>not JSON</html>")).fetch()
        for amount in [0.1, "NaN", "-1.00", "0.001", "1e2", "1000000000000.00"]:
            with self.subTest(amount=amount), self.assertRaises(ReportError):
                Order.parse(order(amount=amount))
        for field, value in [("date", "2026-02-30"), ("currency", "=SUM(A1)"), ("status", "refunded")]:
            with self.subTest(field=field), self.assertRaises(ReportError):
                Order.parse(order() | {field: value})

    def test_bad_later_page_preserves_previous_report(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "report.csv"
            output.write_text("previous report\n")
            client = self.client(lambda request: page([order()], "next") if "cursor" not in request.url.params else page([{"bad": True}]))
            with self.assertRaises(ReportError):
                build_report(client, output)
            self.assertEqual(output.read_text(), "previous report\n")

    def test_write_failure_preserves_report_and_removes_temporary_file(self):
        def broken_rows():
            yield {"date": "2026-11-01", "currency": "RUB", "paid_orders": 1, "total_amount": "1.00"}
            raise RuntimeError("simulated write failure")

        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "report.csv"
            output.write_text("previous report\n")
            with self.assertRaises(RuntimeError):
                write_report(broken_rows(), output)
            self.assertEqual(output.read_text(), "previous report\n")
            self.assertEqual(list(Path(folder).iterdir()), [output])

    def test_empty_api_still_writes_header(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "report.csv"
            self.assertEqual(build_report(self.client(lambda _: page()), output), (0, 0))
            self.assertEqual(output.read_text(), "date,currency,paid_orders,total_amount\n")


if __name__ == "__main__":
    unittest.main()
