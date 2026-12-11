"""Discover today's orders and follow known tickets through their final report."""
from datetime import datetime, timezone
import json
from zoneinfo import ZoneInfo

from .api import save_session
from .order_status import TERMINAL_STATUSES, state_fields, timestamp

def valid_id(value):
    return isinstance(value,str) and bool(value) and value.strip()==value and len(value)<=256 and not value.startswith('local-rejection:')


class OrderPollingState:
    def __init__(self, settings, records=()):
        self.account = str(settings.require("bosco.accountId"))
        self.zone = ZoneInfo(settings.get("api.orderTimezone", "America/New_York"))
        self.today = datetime.now(timezone.utc).astimezone(self.zone).date()
        self.path = settings.work_dir / "api/order-polling.json"
        self.data = {"version": 2, "account_id": self.account, "date": self.today.isoformat(),
                     "snapshots": {}, "pending": {}}
        saved = {}
        if self.path.exists():
            saved = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(saved, dict) or saved.get("version") not in (1, 2) or saved.get("account_id") != self.account:
                raise ValueError("Order polling state belongs to another account or version.")
            if not isinstance(saved.get("snapshots"), dict) or not isinstance(saved.get("pending"), dict):
                raise ValueError("Order polling state is incomplete.")
            for identifier, snapshot in saved["snapshots"].items():
                if (not valid_id(identifier) or not isinstance(snapshot, dict)
                        or snapshot.get("order_id") != identifier or snapshot.get("account_id") != self.account
                        or self.day(snapshot.get("created_at")) > self.today or not snapshot.get("status")):
                    raise ValueError("Order polling snapshot is invalid; preserve it for recovery.")
            self.data["snapshots"] = saved["snapshots"]
            for identifier, created_at in saved["pending"].items():
                if not valid_id(identifier) or self.day(created_at) > self.today or self.terminal(identifier):
                    raise ValueError("Pending order polling identity or date is invalid.")
            self.data["pending"] = saved["pending"]
        self._saved = json.dumps(saved, sort_keys=True)
        # A v1 worker can already have discarded yesterday's IDs even with a
        # nonempty cache. Restore once on upgrade and at each date change.
        if saved.get("version") != 2 or saved.get("date") != self.data["date"]:
            self._restore_journal(records)
            self._restore_receipts(settings.work_dir / "api/order-status")

    def _restore_journal(self, records):
        # A separate, completed cancel can outlive its delivery files. Never
        # resurrect an old closed pair or a legacy journal ID without a broker row.
        opened, closed = {}, set()
        for record in records:
            snapshot = record.get("order_snapshot")
            identifier = record.get("order_id")
            if (not snapshot or not valid_id(identifier) or snapshot.get("order_id") != identifier
                    or snapshot.get("account_id") != self.account or not snapshot.get("status")):
                continue
            if snapshot["status"] in TERMINAL_STATUSES:
                if self.day(record.get("updated_at") or snapshot["updated_at"]) < self.today:
                    closed.add(identifier)
            elif record.get("intent") and record.get("sent_at"):
                opened[identifier] = snapshot["created_at"]
        for identifier in opened.keys() - closed:
            self.track(identifier, opened[identifier])

    def _restore_receipts(self, directory):
        for path in directory.glob("*.json"):
            receipt = json.loads(path.read_text(encoding="utf-8"))
            snapshot = receipt.get("pending") or receipt.get("published")
            if not snapshot or not valid_id(snapshot.get("order_id")):
                continue
            identifier = snapshot["order_id"]
            if (receipt.get("account_id") != self.account or snapshot.get("account_id") != self.account
                    or receipt.get("order_id") != identifier):
                raise ValueError("Order polling receipt identity mismatch.")
            created = self.day(snapshot["created_at"])
            if created > self.today:
                continue
            if created < self.today and snapshot["status"] in TERMINAL_STATUSES:
                # Delivery owns pending retries. A closed ticket needs no detail read.
                self.data["snapshots"].pop(identifier, None)
                self.data["pending"].pop(identifier, None)
            elif identifier not in self.data["snapshots"] or snapshot["status"] in TERMINAL_STATUSES:
                self.observe({key: value for key, value in snapshot.items() if key != "sequence"})

    def day(self, value):
        return timestamp(value).astimezone(self.zone).date()

    def accepts(self, identifier, created_at, *, recorded_at=None):
        created = self.day(created_at)
        if created >= self.today:
            return created == self.today
        # A submission or final confirmation can straddle the first poll.
        return identifier in self.data["pending"] or (recorded_at is not None and self.day(recorded_at) == self.today)

    def terminal(self, identifier):
        return self.data["snapshots"].get(identifier, {}).get("status") in TERMINAL_STATUSES

    def track(self, identifier, created_at):
        if not valid_id(identifier):
            raise ValueError("Order polling requires an exact broker order ID.")
        if self.day(created_at) <= self.today and not self.terminal(identifier):
            self.data["pending"].setdefault(identifier, timestamp(created_at).isoformat())

    def observe(self, snapshot):
        identifier = snapshot["order_id"]
        if snapshot["account_id"] != self.account:
            raise ValueError("Order polling account mismatch.")
        if self.day(snapshot["created_at"]) > self.today:
            return
        previous = self.data["snapshots"].get(identifier)
        if previous and previous["created_at"] != snapshot["created_at"]:
            # Bosco detail can return the terminal transition time as submitted_at.
            # Preserve the first published creation time for the same immutable ticket.
            identity = ("account_id", "order_id", "symbol", "side", "order_type", "quantity", "limit_price")
            if (snapshot["status"] not in TERMINAL_STATUSES
                    or any(previous.get(k) != snapshot.get(k) for k in identity)
                    or timestamp(snapshot["created_at"]) < timestamp(previous["created_at"])
                    or timestamp(snapshot["updated_at"]) < timestamp(previous["updated_at"])
                    or (previous.get("command_id") and snapshot.get("command_id")
                        and previous["command_id"] != snapshot["command_id"])):
                raise ValueError("Order creation time changed during polling.")
            snapshot = dict(snapshot, created_at=previous["created_at"])
        if previous:
            if (self.terminal(identifier) and snapshot["status"] not in TERMINAL_STATUSES
                    or snapshot["filled_quantity"] < previous["filled_quantity"]):
                return
            if previous.get("command_id") and not snapshot.get("command_id"):
                snapshot = dict(snapshot, command_id=previous["command_id"])
        if previous is None or state_fields(previous) != state_fields(snapshot):
            self.data["snapshots"][identifier] = snapshot
        if self.terminal(identifier):
            self.data["pending"].pop(identifier, None)
        else:
            self.track(identifier, snapshot["created_at"])

    def save(self):
        serialized = json.dumps(self.data, sort_keys=True)
        if serialized != self._saved:
            save_session(self.path, self.data)
            self._saved = serialized
