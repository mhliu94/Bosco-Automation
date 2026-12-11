"""Open-only discovery and durable retirement after the first terminal report."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from bosco.api_trading import ApiTrading, OrderFailed
from bosco.config import Settings
from bosco.diagnostics import command_context
from bosco.order_status import OrderStatusPublisher, order_snapshot
from tests.test_api_trading import Broker, broker_order


class OrderPollingTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        self.settings = Settings({"bosco": {"backend": "api", "accountId": "TEST"}},
                                 root / "config.json", root)
        self.broker = Broker()
        self.api = self.restart()

    def restart(self):
        return ApiTrading(self.settings, client=self.broker, price_books=Mock(), sleeper=lambda _: None)

    def detail_reads(self):
        return [call for call in self.broker.calls if call[1] == "order_detail"]

    def test_cancel_detail_timestamp_does_not_block_another_fill(self):
        now = datetime.now(timezone.utc)
        created = (now - timedelta(seconds=10)).isoformat()
        first = order_snapshot(broker_order("11", submitted_at=created), self.settings,
                               observed_at=now, command_id="sell-11")
        cancel = dict(first, created_at=now.isoformat(), updated_at=now.isoformat(), status="CANCELED")
        second = order_snapshot(broker_order("12", status="FilledStatus", executed_qty="2",
                                             executed_price="2.3"), self.settings, observed_at=now)
        records = [{"order_id": "11", "command_id": "cancel:11", "order_snapshot": cancel},
                   {"order_id": "11", "command_id": "sell-11", "intent": True, "order_snapshot": first},
                   {"order_id": "12", "command_id": "sell-12", "intent": True, "order_snapshot": second}]
        with patch.object(self.api.journal, "records", return_value=records):
            result = self.api.poll_order_status()
        rows = {row["order_id"]: row for row in result["orders"]}
        self.assertEqual(result["orderStatusErrors"], 0)
        self.assertEqual((rows["11"]["status"], rows["11"]["created_at"], rows["11"]["command_id"]),
                         ("CANCELED", first["created_at"], "sell-11"))
        self.assertEqual(rows["12"]["status"], "FILLED")

    def test_terminal_receipts_seed_hundreds_of_retired_orders_without_polling_them(self):
        now = datetime.now(timezone.utc)
        snapshots = [order_snapshot(broker_order(str(1000 + index), status="FilledStatus", executed_qty="2",
                                                executed_price="2.3"), self.settings, observed_at=now)
                     for index in range(300)]
        publisher = OrderStatusPublisher(self.settings)
        publisher.publish(snapshots, lambda _: (0, 1))
        for _ in range(2):
            self.api = self.restart()
            result = self.api.query()
            self.assertEqual(len(result["orders"]), 300)
            self.assertEqual(result["orderStatusErrors"], 0)
            self.assertEqual(publisher.publish(result["orders"], lambda _: self.fail("Unchanged order published")), 0)
        self.assertEqual(self.detail_reads(), [])
        reads = [call for call in self.broker.calls if call[1] == "orders"]
        self.assertEqual(len(reads), 2)
        self.assertTrue(all(call[2]["status"] == 1 and call[2]["page"] == 1 for call in reads))

    def test_missing_open_order_requires_terminal_evidence_and_retries_after_read_failure(self):
        self.broker.orders["11"] = broker_order("11")
        self.api.query()
        self.broker.orders["11"].update(status="FilledStatus", executed_qty="2", executed_price="2.3")
        self.broker.fail_detail = True
        with self.assertLogs("bosco", level="ERROR"):
            failed = self.api.query()
        self.assertEqual(failed["orderStatusErrors"], 1)
        self.assertEqual(failed["orders"][0]["status"], "NEW")
        self.api = self.restart()
        self.broker.fail_detail = False
        confirmed = self.api.query()
        self.assertEqual(confirmed["orders"][0]["status"], "FILLED")
        reads = len(self.detail_reads())
        self.api.query()
        self.assertEqual(len(self.detail_reads()), reads)

    def test_partial_fill_and_terminal_change_publish_once_each(self):
        self.broker.orders["11"] = broker_order("11")
        publisher = OrderStatusPublisher(self.settings)
        sent = []

        def deliver(snapshot):
            sent.append(dict(snapshot))
            return 0, len(sent)

        for status, filled in (("NewStatus", "0"), ("PartialFilledStatus", "1"), ("PartialWithdrawal", "1")):
            self.broker.orders["11"].update(status=status, executed_qty=filled, executed_price="2.3")
            publisher.publish(self.api.query()["orders"], deliver)
            publisher.publish(self.api.query()["orders"], deliver)
        self.assertEqual([row["status"] for row in sent], ["NEW", "PARTIALLY_FILLED", "CANCELED"])
        self.assertEqual([row["sequence"] for row in sent], [0, 1, 2])
        self.assertEqual(len(self.detail_reads()), 1)

    def test_midnight_keeps_known_tickets_and_limits_discovery_to_today(self):
        now = datetime.now(timezone.utc)
        for identifier, offset in (("11", -1), ("12", 0), ("13", 1)):
            self.broker.orders[identifier] = broker_order(identifier,
                submitted_at=str(int((now + timedelta(days=offset)).timestamp())))
        result = self.api.query()
        self.assertEqual([row["order_id"] for row in result["orders"]], ["12"])
        tomorrow = now + timedelta(days=1)
        with patch("bosco.order_polling.datetime") as clock:
            clock.now.return_value = tomorrow
            result = self.api.query()
        self.assertCountEqual([row["order_id"] for row in result["orders"]], ["12", "13"])
        self.assertEqual(self.detail_reads(), [])
        state = json.loads((self.settings.work_dir / "api/order-polling.json").read_text())
        self.assertCountEqual(state["pending"], ["12", "13"])

    def test_cancel_after_midnight_preserves_first_creation_time_and_command(self):
        before = datetime.fromisoformat("2026-12-10T04:59:43+00:00")
        after = datetime.fromisoformat("2026-12-10T05:00:44+00:00")
        ticket = "BSL-123"
        row = broker_order(ticket, submitted_at=before.isoformat(), updated_at=before.isoformat())
        self.broker.orders[ticket] = row
        snap = order_snapshot(row, self.settings, observed_at=before, command_id="child")
        with patch("bosco.api_trading.time.time", return_value=before.timestamp()):
            self.api.journal.save("child", {"account": "TEST", "command_id": "child", "order_id": ticket,
                "intent": {"kill": False}, "sent_at": before.timestamp(), "phase": "finished", "order_snapshot": snap})
        sent = []

        def deliver(snapshot):
            sent.append(snapshot)
            return 0, len(sent)

        with patch("bosco.order_polling.datetime", wraps=datetime) as poll_clock, \
                patch("bosco.order_status.datetime", wraps=datetime) as publish_clock:
            poll_clock.now.return_value = publish_clock.now.return_value = before
            publisher = OrderStatusPublisher(self.settings)
            publisher.publish(self.api.poll_order_status()["orders"], deliver)
            poll_clock.now.return_value = publish_clock.now.return_value = after
            # The native final row can show the cancellation time as order_time.
            row.update(submitted_at=after.isoformat(), updated_at=after.isoformat())
            with patch("bosco.api_trading.time.time", return_value=after.timestamp()):
                self.api.cancel_order(ticket)
            for _ in range(2):
                worker = self.restart()
                worker.full_order_poll = True
                publisher.publish(worker.poll_order_status()["orders"], deliver)
        self.assertEqual([(r["status"], r["sequence"]) for r in sent], [("NEW", 0), ("CANCELED", 1)])
        self.assertEqual((sent[-1]["created_at"], sent[-1]["updated_at"]), (before.isoformat(), after.isoformat()))
        self.assertEqual((sent[-1]["command_id"], sent[-1]["filled_quantity"]), ("child", 0))
        self.assertEqual(len(self.broker.writes("withdraw")), 1)

    def test_upgrade_restores_missing_open_receipt_and_retries_detail_for_manual_order(self):
        now = datetime.now(timezone.utc)
        prior = now - timedelta(days=1)
        row = broker_order("BSL-101", submitted_at=prior.isoformat(), updated_at=prior.isoformat())
        self.broker.orders["BSL-101"] = row
        publisher = OrderStatusPublisher(self.settings)
        sent = []

        def deliver(snapshot):
            sent.append(snapshot)
            return 0, len(sent)

        with patch("bosco.order_status.datetime", wraps=datetime) as clock:
            clock.now.return_value = prior
            publisher.publish([order_snapshot(row, self.settings, observed_at=prior)], deliver)
        current = broker_order("BSL-102", submitted_at=now.isoformat())
        self.broker.orders["BSL-102"] = current
        path = self.settings.work_dir / "api/order-polling.json"
        path.write_text(json.dumps({"version": 1, "account_id": "TEST",
            "date": now.astimezone(publisher.zone).date().isoformat(),
            "snapshots": {"BSL-102": order_snapshot(current, self.settings, observed_at=now)},
            "pending": {"BSL-102": now.isoformat()}}))
        row.update(status="PartialFilledStatus", executed_qty="1", executed_price="2.3", updated_at=now.isoformat())
        publisher.publish(self.restart().poll_order_status()["orders"], deliver)
        self.assertEqual(json.loads(path.read_text())["version"], 2)
        row["status"] = "PartialWithdrawal"
        self.broker.fail_detail = True
        with self.assertLogs("bosco", level="ERROR"):
            failed = self.restart().poll_order_status()
        self.assertEqual(failed["orderStatusErrors"], 1)
        self.broker.fail_detail = False
        publisher.publish(self.restart().poll_order_status()["orders"], deliver)
        self.broker.calls.clear()
        publisher.publish(self.restart().poll_order_status()["orders"], deliver)
        self.assertEqual(self.detail_reads(), [])
        self.assertEqual([(r["status"], r["sequence"], r["filled_quantity"]) for r in sent if r["order_id"] == "BSL-101"],
                         [("NEW", 0, 0), ("PARTIALLY_FILLED", 1, 1), ("CANCELED", 2, 1)])

    def test_upgrade_skips_unverified_legacy_ids_and_closed_pairs_without_receipts(self):
        old = datetime.now(timezone.utc) - timedelta(days=12)
        row = broker_order("already-closed", submitted_at=old.isoformat())
        snap = order_snapshot(row, self.settings, observed_at=old, command_id="original")
        with patch("bosco.api_trading.time.time", return_value=old.timestamp()):
            self.api.journal.save("original", {"account": "TEST", "command_id": "original", "order_id": "already-closed",
                "sent_at": old.timestamp(), "intent": {"kill": False}, "order_snapshot": snap})
            self.api.journal.save("cancel:already-closed", {"account": "TEST", "command_id": "cancel:already-closed",
                "order_id": "already-closed", "order_snapshot": dict(snap, status="CANCELED")})
            self.api.journal.save("legacy", {"account": "TEST", "order_id": "legacy-123", "command_id": "legacy",
                "sent_at": old.timestamp(), "intent": {"kill": False}, "result": {"status": "NewStatus"}})
        self.assertEqual(self.restart().poll_order_status()["orders"], [])
        self.assertFalse(self.detail_reads())

    def test_first_poll_after_midnight_restores_open_broker_observation_without_receipt(self):
        now = datetime.now(timezone.utc)
        prior = now - timedelta(days=1)
        row = broker_order("BSL-42", submitted_at=prior.isoformat())
        with patch("bosco.api_trading.time.time", return_value=prior.timestamp()):
            self.api.journal.save("late", {"account": "TEST", "command_id": "late", "order_id": "BSL-42",
                "intent": {"kill": False}, "sent_at": prior.timestamp(), "phase": "finished",
                "order_snapshot": order_snapshot(row, self.settings, observed_at=prior, command_id="late")})
        self.broker.orders["BSL-42"] = dict(row, status="FilledStatus", executed_qty="2", executed_price="2.28")
        publisher = OrderStatusPublisher(self.settings)
        reports = self.restart().poll_order_status()["orders"]
        self.assertEqual(publisher.publish(reports, lambda _: (0, 1)), 1)
        self.assertEqual([(r["command_id"], r["status"], r["filled_quantity"]) for r in reports],
                         [("late", "FILLED", 2)])
        self.broker.calls.clear()
        with patch("bosco.order_polling.datetime", wraps=datetime) as clock:
            clock.now.return_value = now + timedelta(days=1)
            self.assertEqual(self.restart().poll_order_status()["orders"], [])
        self.assertFalse(self.detail_reads())

    def test_manual_order_cached_before_midnight_can_make_its_first_delivery_afterward(self):
        before = datetime.fromisoformat("2026-12-10T04:59:59+00:00")
        after = before + timedelta(seconds=2)
        self.broker.orders["manual"] = broker_order("manual", submitted_at=before.isoformat(),
                                                    updated_at=before.isoformat())
        sent = []

        def deliver(snapshot):
            sent.append(snapshot)
            return 0, len(sent)

        with patch("bosco.order_polling.datetime", wraps=datetime) as poll_clock, \
                patch("bosco.order_status.datetime", wraps=datetime) as pub_clock:
            poll_clock.now.return_value = pub_clock.now.return_value = before
            observed = self.api.poll_order_status()["orders"]
            poll_clock.now.return_value = pub_clock.now.return_value = after
            publisher = OrderStatusPublisher(self.settings)
            self.assertEqual(publisher.publish([dict(observed[0], symbol="OTHER")], deliver), 0)
            self.assertEqual(publisher.publish(observed, deliver), 1)
            self.broker.orders["manual"].update(status="CanceledStatus", updated_at=after.isoformat())
            publisher.publish(self.restart().poll_order_status()["orders"], deliver)
        self.assertEqual([(r["status"], r["sequence"]) for r in sent], [("NEW", 0), ("CANCELED", 1)])
        self.assertEqual(sent[1]["created_at"], before.isoformat())

    def test_fast_local_fill_uses_submit_confirmation_without_polling_a_terminal_order(self):
        original = self.broker.write

        def write(operation, body, **kwargs):
            response = original(operation, body, **kwargs)
            if operation == "submit":
                self.broker.orders[response["order_id_str"]].update(
                    status="FilledStatus", executed_qty=body["quantity"], executed_price=body["price"])
            return response

        self.broker.write = write
        token = command_context.set("fast-fill")
        try:
            self.api.limit_order("BIYA", "2.28", "2", "Buy")
        finally:
            command_context.reset(token)
        self.broker.calls.clear()
        self.api = self.restart()
        result = self.api.query()
        self.assertEqual(result["orders"][0]["status"], "FILLED")
        self.assertEqual(result["orders"][0]["command_id"], "fast-fill")
        self.assertEqual(self.detail_reads(), [])

    def test_confirmed_broker_rejection_is_cached_without_terminal_repoll(self):
        self.broker.initial_status = "RejectedStatus"
        token = command_context.set("broker-rejection")
        try:
            with self.assertRaises(OrderFailed):
                self.api.limit_order("BIYA", "2.28", "2", "Buy")
        finally:
            command_context.reset(token)
        self.broker.calls.clear()
        result = self.api.query()
        self.assertEqual(result["orders"][0]["status"], "REJECTED")
        self.assertEqual(self.detail_reads(), [])


if __name__ == "__main__":
    unittest.main()
