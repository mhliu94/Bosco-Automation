"""Direct order workflows. Financial requests are never retried blindly."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN
import copy
import hashlib
import json
import logging
from pathlib import Path
import time
import uuid

from .api import (ApiClient, ApiError, AuthenticationRequired, SessionError, TransportError,
                  cancel_ticket_identity, still_working_after_cancel, save_session)
from .diagnostics import command_context, error_detail, logged_workflow, workflow_attempt, workflow_retry, workflow_step
from .lock import OperationLock
from .orders import OrderAutomation
from .ticket_lane import AlreadyCancelling, TicketLane, check_submission_window, claim_managed_cancel

LOG = logging.getLogger("bosco")
TERMINAL = {"FilledStatus", "CanceledStatus", "PartialWithdrawal", "RejectedStatus", "ExpiredStatus"}
ACTIVE = {"NotReported", "ReplacedNotReported", "ProtectedNotReported", "VarietiesNotReported",
          "WaitToNew", "NewStatus", "WaitToReplace", "PendingReplaceStatus", "ReplacedStatus",
          "PartialFilledStatus", "WaitToCancel", "PendingCancelStatus"}


class OrderUncertain(RuntimeError):
    def __init__(self, message, *, submitted=False):
        self.submitted = submitted
        super().__init__(message)


class OrderFailed(RuntimeError):
    """A submitted order has a confirmed terminal failure at the broker."""
    def __init__(self, status):
        self.status = status
        self.submitted = True
        super().__init__(f"Broker order ended with {status}.")


def decimal(value, name="number") -> Decimal:
    try:
        number = Decimal(str(value))
        if not number.is_finite():
            raise InvalidOperation
        return number
    except (ValueError, InvalidOperation):
        raise ValueError(f"API returned an invalid {name}.") from None


def order_id(order: dict) -> str:
    value = order.get("order_id_str") or order.get("id")
    if not isinstance(value, str) or not value or value.strip() != value or len(value) > 256:
        raise ValueError("API response has no exact order ID.")
    return value


TradingApiClient = ApiClient


class OrderJournal:
    """Durable per-command intent, acknowledgment and outcome, under a shared lock."""
    def __init__(self, directory: Path, account: str, ioc_wait_seconds=1):
        self.directory = directory
        self.account = account
        self.ioc_wait_seconds = ioc_wait_seconds
        self._ioc_clock = None
        self._record_cache = {}
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)

    def path(self, key: str) -> Path:
        digest = hashlib.sha256((self.account + "\0" + key).encode()).hexdigest()
        return self.directory / (digest + ".json")

    def read(self, key: str):
        path = self.path(key)
        if not path.exists():
            return None
        try:
            record = json.loads(path.read_text())
            if not isinstance(record, dict) or record.get("account") != self.account or record.get("command_id") != key:
                raise ValueError
            # Existing journals already timestamp the write that stored the ID.
            # An unnumbered acceptance is never evidence of a known ticket.
            if record.get("order_id") and record.get("intent", {}).get("kill") and "ioc_cancel_due_at" not in record:
                self._stamp_ioc(record, record.get("updated_at") or path.stat().st_mtime)
            return record
        except (ValueError, OSError):
            raise OrderUncertain("Order journal is unreadable; inspect it before trading.") from None

    def _stamp_ioc(self, record, known_at):
        record["ticket_known_at"] = known_at
        # Missing on pre-upgrade intents. An explicit zero is an immediate IOC.
        delay = record["intent"].get("ioc_cancel_after_ms")
        seconds = self.ioc_wait_seconds if delay is None else delay / 1000
        record["ioc_cancel_due_at"] = known_at + seconds

    def ioc_remaining(self, record):
        due = record.get("ioc_cancel_due_at")
        if due is None:
            return 0
        key = (record["command_id"], record["order_id"], due)
        if self._ioc_clock is None or self._ioc_clock[0] != key:
            interval = due - record["ticket_known_at"]
            remaining = min(interval, max(0, due - time.time()))
            self._ioc_clock = key, time.monotonic() + remaining
        return max(0, self._ioc_clock[1] - time.monotonic())

    def save(self, key: str, record: dict):
        now = time.time()
        if record.get("order_id") and record.get("intent", {}).get("kill") and "ioc_cancel_due_at" not in record:
            self._stamp_ioc(record, now)
            self.ioc_remaining(record)
        record["updated_at"] = now
        save_session(self.path(key), record)

    def records(self):
        # Other processes replace journal files atomically. Validate each file's
        # identity on every scan, and parse only new or changed records.
        paths = sorted(self.directory.glob("*.json"))
        retained = {}
        for path in paths:
            try:
                info = path.stat()
                version = (info.st_ino, info.st_ctime_ns, info.st_mtime_ns, info.st_size)
                cached = self._record_cache.get(path)
                if cached is None or cached[0] != version:
                    with path.open(encoding="utf-8") as stream:
                        record = json.load(stream)
                    if not isinstance(record, dict):
                        raise ValueError
                    cached = (version, record)
                retained[path] = cached
            except (ValueError, OSError):
                raise OrderUncertain("Order journal is unreadable; inspect it before trading.") from None
            if cached[1].get("account") == self.account:
                yield copy.deepcopy(cached[1])
        self._record_cache = retained


class ApiTrading:
    def __init__(self, settings, *, client=None, price_books=None, sleeper=time.sleep):
        from .price_books import KafkaPriceBooks
        self.settings = settings
        self.client = client or TradingApiClient.from_settings(settings)
        self.price_books = price_books or KafkaPriceBooks(settings)
        self.sleeper = sleeper
        self.directory = settings.work_dir / "api"
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.journal = OrderJournal(self.directory / "orders", str(settings.require("bosco.accountId")),
                                    float(settings.get("api.fokWaitSeconds", 1)))

    def start_ticket_lane(self, on_failure=None):
        self.client.share_order_reads = True
        self.ticket_lane = TicketLane(self.directory / "ticket-work.sqlite3", self.journal.account, self._settle_ticket,
                                      on_failure=on_failure,blocked_error=OrderUncertain)
        # An accepted ticket or a pending cancellation can survive the runner.
        from .order_status import OrderStatusPublisher
        publisher = OrderStatusPublisher(self.settings)
        for record in self.journal.records():
            result = record.get("result") or {}
            ticket = record.get("order_id")
            if not ticket or result.get("status") not in ACTIVE:
                continue
            owner = self.ticket_lane.owner(ticket)
            if owner and owner[1] == "done":
                continue
            if owner is None:
                intent = record["intent"]
                self.ticket_lane.register(record["command_id"], ticket, intent["symbol"], intent["side"].upper(),
                                          intent["quantity"], record["request"].get("price"), resting_fill=result["filledQty"])
            report = publisher._read(ticket)
            latest = (report.get("queued") or [report.get("pending") or report.get("published")])[-1]
            if latest:
                self.ticket_lane.observe([latest])
        for item in self.ticket_lane.pending():
            self.ticket_lane.submit(item["command"])

    def stop_ticket_lane(self):
        lane = getattr(self, "ticket_lane", None)
        if lane is not None:
            lane.close()
            self.ticket_lane = None

    def refresh_prior_day_reservation(self):
        """Check one carried DAY ticket on the holdings timer using the shared account connection."""
        from zoneinfo import ZoneInfo
        from .order_status import order_snapshot, timestamp
        lane = getattr(self, "ticket_lane", None)
        if lane is None or lane.pending():
            return
        with lane.db() as db:
            carried = db.execute("""SELECT command,ticket FROM ticket_work WHERE account=? AND state='resting'
                ORDER BY command<=?,command""", (lane.account, getattr(self, "_last_history_command", ""))).fetchall()
        zone = ZoneInfo(self.settings.get("api.orderTimezone", "America/New_York"))
        now = datetime.now(timezone.utc)
        for key, ticket in carried:
            record = self.journal.read(key)
            if not record or record.get("order_id") != ticket or not record.get("sent_at"):
                continue
            sent = datetime.fromtimestamp(record["sent_at"], zone)
            if sent.date() >= now.astimezone(zone).date():
                continue
            self._last_history_command = key
            terminal = self._recorded_cancel_terminal(record)
            if terminal:
                lane.observe([terminal])
                if lane.owner(ticket)[1] == "done":
                    LOG.info("Carried order reservation released from confirmed cancellation status=%s", terminal["status"])
                    return
            # _reconcile validates the original signed order and account. This
            # branch is reachable only with the exact ticket already recorded.
            row = self._reconcile(record, key)
            snapshot = order_snapshot(row, self.settings, observed_at=now, command_id=key)
            created = timestamp(snapshot["created_at"])
            original = (record.get("order_snapshot") or {}).get("created_at")
            if (original and created != timestamp(original)) or (not original and abs((created-sent).total_seconds()) > 60):
                raise ValueError("Historical ticket creation time differs from the original reservation")
            lane.observe([snapshot])
            LOG.info("Carried order reservation checked status=%s", snapshot["status"])
            return

    def _recorded_cancel_terminal(self, original):
        from .order_status import STATUS, timestamp
        ticket = original["order_id"]
        cancel = self.journal.read("cancel:" + ticket)
        if not (cancel and cancel.get("phase") == "finished" and cancel.get("order_id") == ticket
                and cancel.get("status") in TERMINAL):
            return None
        first = original.get("order_snapshot") or {}
        final = cancel.get("order_snapshot") or {}
        if (first.get("account_id") != self.journal.account or first.get("order_id") != ticket
                or final.get("status") != STATUS[cancel["status"]]
                or any(first.get(k) != final.get(k) for k in
                       ("account_id","order_id","symbol","side","quantity","order_type","limit_price","currency"))):
            return None
        created, observed = timestamp(first.get("created_at")), timestamp(final.get("created_at"))
        if created != observed:
            # Some stored final rows carry the cancellation's second in the
            # native order-time field. The original exact-ID cancel journal,
            # broker-confirmed terminal and original ticket terms must all match.
            dispatched = cancel.get("cancel_sent_at")
            if (not dispatched or not original["sent_at"] <= dispatched <= cancel["updated_at"]
                    or int(observed.timestamp()) != int(dispatched)):
                return None
        return dict(final, created_at=first["created_at"], command_id=original["command_id"])

    def _settle_ticket(self, key):
        worker = copy.copy(self)
        worker.journal = OrderJournal(self.journal.directory, self.journal.account, self.journal.ioc_wait_seconds)
        token = command_context.set(key)
        try:
            with worker._completion_lock(key):
                record = worker.journal.read(key)
                if not record or not record.get("order_id") or not record.get("sent_at"):
                    raise OrderUncertain("Follow-up has no verified original ticket")
                if record.get("result"):
                    result = record["result"]
                elif record["phase"] == "rejected":
                    self.ticket_lane.finish(key, terminal=True, filled=record.get("confirmed_fill", "0"))
                    return
                else:
                    result = worker._finish_order(record, key, bool(record["intent"].get("kill")))
                self.ticket_lane.finish(key, terminal=result["status"] in TERMINAL, filled=result["filledQty"])
        except OrderFailed:
            record = worker.journal.read(key)
            self.ticket_lane.finish(key, terminal=True, filled=record.get("confirmed_fill", "0"))
        finally:
            command_context.reset(token)

    def _completion_lock(self, key):
        name = self.journal.path(key).with_suffix(".lock").name
        return OperationLock(self.directory / "ticket-locks" / name, float(self.settings.get("automation.lockTimeoutSeconds", 300)))

    def _handoff(self, record, key):
        ticket = record["order_id"]
        intent = record["intent"]
        self.ticket_lane.register(key, ticket, intent["symbol"], intent["side"].upper(),
                                  intent["quantity"], record["request"].get("price"))
        record["phase"] = "managed"
        self.journal.save(key, record)
        self.ticket_lane.submit(key)
        return {"ok":True, "submitted":True, "orderId":ticket, "completion_pending":True, "kill":intent["kill"]}

    def _lock(self):
        return OperationLock(self.directory / "operation.lock", float(self.settings.get("automation.lockTimeoutSeconds", 300)))

    def _order_action_delay(self):
        # Hold the operation lock while waiting so concurrent commands accumulate
        # their own delays. Read current ticket/account data only after the wait.
        delay = float(self.settings.get("api.orderActionDelaySeconds", 0))
        workflow_step("order_action_delay", delaySeconds=delay)
        self.sleeper(delay)

    def _read(self, endpoint, params=None):
        attempts = int(self.settings.get("api.readAttempts", 2))
        for attempt in range(1, attempts + 1):
            try:
                return self.client.read(endpoint, params).payload["data"]
            except (TransportError, ApiError) as error:
                if attempt == attempts or (
                    isinstance(error, ApiError) and error.result.http_status < 500
                ):
                    raise
                workflow_retry(error)
                workflow_attempt(attempt + 1)
                workflow_step("read_" + endpoint)
                self.sleeper(float(self.settings.get("api.readRetryDelaySeconds", 0.25)))
        raise AssertionError("unreachable")

    def _orders(self, *, include_terminal=False) -> list[dict]:
        context = self.client.account_context()
        output, seen = [], set()
        maximum = int(self.settings.get("api.maxOrderPages", 100))
        for page in range(1, maximum + 1):
            data = self._read("orders", {"account_channel": context["account_channel"], "status": 0 if include_terminal else 1,
                                         "page": page, "limit": 100})
            rows = data.get("orders")
            if not isinstance(rows, list) or type(data.get("has_more")) is not bool:
                raise ValueError("Order list is incomplete or malformed.")
            for row in rows:
                self._check_account(row, context)
                key = order_id(row)
                if key in seen:
                    raise ValueError("Order pagination repeated an order; refusing an incomplete list.")
                seen.add(key)
                output.append(row)
            if not data["has_more"]:
                if data.get("count") is not None and int(data["count"]) > len(output):
                    raise ValueError("Order list contains fewer orders than the reported count.")
                return output
            if not rows:
                break
        raise ValueError("Order pagination did not finish; refusing an incomplete list.")

    @staticmethod
    def _check_account(row, context):
        if any(str(row.get(k, "")) != value for k, value in context.items()):
            raise ValueError("Order/account routing does not match the selected API account.")

    def _detail(self, identifier: str):
        context = self.client.account_context()
        data = self._read("order_detail", {**context, "order_id": identifier,
                                         "order_id_str": identifier, "is_attached": "false"})
        row = data.get("order")
        if not isinstance(row, dict) or order_id(row) != identifier:
            raise ValueError("Order detail does not match the requested order ID.")
        self._check_account(row, context)
        if row.get("status") not in ACTIVE | TERMINAL:
            raise ValueError("Order detail returned an unknown status.")
        return row

    @staticmethod
    def _positions(data):
        for group in ("us_option", "crypto_hold", "multi_leg", "mmf"):
            if data.get(group, {}).get("holdings"):
                raise ValueError("Non-stock positions require a mapping before publishing this account.")
        rows = data.get("stockhold", {}).get("holdings")
        if not isinstance(rows, list):
            raise ValueError("Portfolio response is missing its stock holdings.")
        return rows

    def _remember_order(self, record, row):
        """Keep the already-read result so fast local fills need no extra poll."""
        from .order_status import order_snapshot
        try:
            if row.get("status") == "RejectedStatus" and not row.get("msg"):
                reason = record.get("submission_error", {}).get("reason")
                if reason:
                    row = dict(row, msg=reason)
            record["order_snapshot"] = order_snapshot(row, self.settings, observed_at=datetime.now(timezone.utc),
                command_id=record["command_id"] if record.get("intent") else None)
        except (ValueError, TypeError, KeyError):
            LOG.error("Order result snapshot mapping failed; reporting will retry from known open orders.")

    def _order_snapshots(self, observed):
        from .order_polling import OrderPollingState
        from .order_status import order_snapshot, TERMINAL_STATUSES

        records = list(self.journal.records())
        tracking = OrderPollingState(self.settings, records)
        recovered_history = []
        commands = {record["order_id"]: record["command_id"] for record in records
                    if record.get("order_id") and record.get("intent")}
        errors = 0
        # Restore original submission observations before later cancel observations.
        for record in sorted(records, key=lambda item: not item.get("intent")):
            snapshot = record.get("order_snapshot")
            if (record.get("submission_error") and snapshot and snapshot.get("command_id") == record["command_id"]
                    and snapshot["status"] in TERMINAL_STATUSES):
                if (tracking.day(snapshot["created_at"]) < tracking.today
                        and snapshot["order_id"] not in tracking.data["pending"]):
                    recovered_history.append(snapshot)
                    continue
                cached = tracking.data["snapshots"].get(snapshot["order_id"])
                if cached and tracking.terminal(snapshot["order_id"]) and not cached.get("command_id"):
                    identity = ("created_at", "symbol", "side", "quantity", "order_type", "limit_price")
                    if all(cached.get(k) == snapshot.get(k) for k in identity):
                        tracking.observe(dict(cached, command_id=record["command_id"]))
            if snapshot:
                identifier = snapshot["order_id"]
                try:
                    if tracking.terminal(identifier) or not tracking.accepts(
                            identifier, snapshot["created_at"], recorded_at=record.get("updated_at")):
                        continue
                    if identifier not in tracking.data["snapshots"] or snapshot["status"] in TERMINAL_STATUSES:
                        if identifier in commands:
                            snapshot = dict(snapshot, command_id=commands[identifier])
                        tracking.observe(snapshot)
                except (ValueError, TypeError, KeyError) as error:
                    errors += 1
                    LOG.error("Journal order snapshot deferred order_id=%s: %s", identifier, error)
            elif (record.get("order_id") and record.get("sent_at")
                  and record.get("result", {}).get("status") not in TERMINAL
                  and record.get("broker_status") not in TERMINAL
                  and tracking.accepts(record["order_id"], record["sent_at"])):
                tracking.track(record["order_id"], record["sent_at"])
        tracking.save()
        seen = set()
        try:
            rows = self._orders(include_terminal=True) if getattr(self,"full_order_poll",False) else self._orders()
        except (ApiError, TransportError, ValueError) as error:
            rows, errors = [], 1
            LOG.error("Today's open orders query failed error_type=%s; will retry on next holdings refresh.",
                      type(error).__name__)
        for row in rows:
            identifier = order_id(row)
            if (getattr(self,"full_order_poll",False) and row.get("status") in TERMINAL and identifier not in commands
                    and identifier not in tracking.data["pending"]):
                continue
            if tracking.terminal(identifier):
                continue
            try:
                if not tracking.accepts(identifier, row.get("submitted_at")):
                    continue
                tracking.track(identifier, row["submitted_at"])
                seen.add(identifier)
                tracking.observe(order_snapshot(row, self.settings, observed_at=observed,
                                                command_id=commands.get(identifier)))
            except (ValueError, TypeError, KeyError):
                errors += 1
                LOG.error("Order snapshot mapping failed; will retry on next holdings refresh.")
        tracking.save()
        # Disappearance is not terminal evidence. Query only orders previously
        # known to be nonterminal, and retire each as soon as detail confirms it.
        for identifier in sorted(set(tracking.data["pending"]) - seen):
            try:
                row = self._detail(identifier)
                if not tracking.accepts(identifier, row.get("submitted_at")):
                    raise ValueError("Order detail has a future creation date.")
                tracking.observe(order_snapshot(row, self.settings, observed_at=observed,
                                                command_id=commands.get(identifier)))
                tracking.save()
            except (ApiError, TransportError, ValueError, TypeError, KeyError):
                errors += 1
                LOG.error("Nonterminal order confirmation deferred order_id=%s; will retry next refresh.", identifier)
        snapshots = list(tracking.data["snapshots"].values())
        snapshots.extend(recovered_history)
        snapshots.extend(record["rejection_snapshot"] for record in records if record.get("rejection_snapshot"))
        LOG.info("Order polling completed open_observed=%d pending=%d terminal_cached=%d errors=%d.",
                 len(seen), len(tracking.data["pending"]),
                 sum(tracking.terminal(identifier) for identifier in tracking.data["snapshots"]), errors)
        return snapshots, errors

    def poll_order_status(self):
        with OperationLock(self.directory / 'order-polling.lock',
                           float(self.settings.get('automation.lockTimeoutSeconds', 300))):
            snapshots, errors = self._order_snapshots(datetime.now(timezone.utc))
        return {'orders': snapshots, 'orderStatusErrors': errors}

    @logged_workflow
    def query(self, *, include_orders=True) -> dict:
        guard = self._lock() if include_orders else OperationLock(self.directory / "holdings-read.lock",
            float(self.settings.get("automation.lockTimeoutSeconds", 300)))
        with guard:
            workflow_attempt(1)
            workflow_step("read_positions")
            context = self.client.account_context()
            data = self._read("positions", {"account_channel": context["account_channel"]})
            positions = []
            cost_mode = self.settings.get("api.positionCost", "diluted")
            if cost_mode not in {"average", "diluted"}:
                raise ValueError("api.positionCost must be average or diluted.")
            for row in self._positions(data):
                parts = str(row.get("counter_id", "")).split("/")
                if len(parts) != 3 or parts[0] != "ST":
                    raise ValueError("Unsupported position identifier; refusing a partial snapshot.")
                quantity = decimal(row.get("quantity"), "position quantity")
                # Closed positions can retain daily P/L but have no diluted cost.
                # The holdings snapshot contains only positions with shares.
                if quantity == 0:
                    continue
                price = decimal(row.get("market_price") or row.get("last_done"), "position price")
                if price <= 0:
                    price = decimal(row.get("last_done"), "position price")
                cost = decimal(row.get("diluted_avg_cost" if cost_mode == "diluted" else "average_cost"), "position cost")
                value = price * quantity
                if "native" in row:
                    native = row["native"]
                    mapped = {"market": parts[1], "symbol": parts[2], "name": row.get("name", ""),
                        "quantity": str(quantity), "cost": str(cost), "marketPrice": str(price),
                        "marketValue": row["native_market_value"]}
                    # Never substitute unrealized P/L for daily P/L.
                    if all(native.get(k) not in (None, "") for k in
                           ("qty_bod", "prev_close", "amount_today_buy", "amount_today_sell")):
                        basis = decimal(native["qty_bod"]) * decimal(native["prev_close"]) + decimal(native["amount_today_buy"])
                        pl = decimal(row["native_market_value"]) - basis + decimal(native["amount_today_sell"])
                        mapped["dailyPL"] = str(pl.quantize(Decimal('.01'), rounding=ROUND_DOWN))
                        if basis:
                            mapped["dailyPLPercent"] = str((pl / abs(basis) * 100).quantize(Decimal('.01'), rounding=ROUND_DOWN))
                    positions.append(mapped)
                    continue
                # These columns are today's P/L, not unrealized P/L. Include
                # realized intraday P/L and the broker's daily investment basis.
                invested = decimal(row.get("stock_invest_of_today"), "daily investment")
                pl = (value - invested + decimal(row.get("today_pl"), "daily realized P/L")).quantize(Decimal(".01"), rounding=ROUND_DOWN)
                denominator = decimal(row.get("sum_invest"), "daily P/L denominator")
                percent = ((pl / abs(denominator) * 100).quantize(Decimal(".01"), rounding=ROUND_DOWN)
                           if denominator else None)
                positions.append({"market": parts[1], "symbol": parts[2], "name": row.get("name", ""),
                                  "quantity": str(quantity), "cost": str(cost),
                                  "marketPrice": str(price), "marketValue": str(value.quantize(Decimal(".01"), rounding=ROUND_DOWN)),
                                  "dailyPL": str(pl), "dailyPLPercent": str(percent) if percent is not None else ""})
            workflow_step("read_cash")
            cash = self._read("cash", {"account_channel": context["account_channel"]})
            rows = cash.get("cash_balance")
            if not isinstance(rows, list) or not rows:
                raise ValueError("Cash response is incomplete.")
            balances = [{"currency": row["currency"], "balance": str(decimal(row["balance"], "cash balance"))}
                        for row in rows]
            if (not cash.get("account_no") or data.get("account", {}).get("account_no") != cash["account_no"]
                    or any(str(part.get("account_channel", "")) != context["account_channel"] for part in (data, cash))
                    or len({row["currency"] for row in balances}) != len(balances)):
                raise ValueError("Cash and positions belong to different accounts.")
            if not include_orders:
                return {"queriedAt": datetime.now(timezone.utc).isoformat(),
                        "cash": {"balances": balances}, "positions": positions, "orders": []}
            workflow_step("read_today_orders")
            observed = datetime.now(timezone.utc)
            try:
                snapshots, errors = self._order_snapshots(observed)
            except (ApiError, TransportError, ValueError, OSError) as error:
                # Account holdings remain useful during an orders-endpoint outage.
                # Authentication errors still propagate and stop runner intake.
                snapshots, errors = [], 1
                LOG.error("Today's open orders query failed error_type=%s; will retry on next holdings refresh.",
                          type(error).__name__)
            return {"queriedAt": observed.isoformat(), "cash": {"balances": balances},
                    "positions": positions, "orders": snapshots, "orderStatusErrors": errors}

    def record_rejection(self, command_id, arguments, reason, *, created_at=None, rejected_at=None):
        """Persist terminal feedback only when this command cannot have an accepted order.

        This never queries or changes broker orders. An unresolved send marker or
        broker ID prevents a local refusal from hiding an uncertain submission.
        """
        from .order_status import rejection_snapshot, timestamp

        intent = {
            "symbol": OrderAutomation.normalize_symbol(arguments["symbol"]),
            "side": OrderAutomation.normalize_side(arguments["side"]),
            "quantity": OrderAutomation.positive_number(arguments["quantity"], "quantity"),
            "price": (OrderAutomation.positive_number(arguments["price"], "price")
                      if arguments.get("price") is not None else None),
            "kill": arguments.get("kill", False),
        }
        if "ioc_cancel_after_ms" in arguments:
            intent["ioc_cancel_after_ms"] = arguments["ioc_cancel_after_ms"]
        fingerprint = hashlib.sha256(json.dumps(intent, sort_keys=True).encode()).hexdigest()
        with self._lock():
            record = self.journal.read(command_id)
            if record:
                if record.get("fingerprint") != fingerprint:
                    raise ValueError("Command ID was already used for a different order.")
                if record.get("rejection_snapshot"):
                    return record["rejection_snapshot"]
                if record.get("order_id") or (record.get("sent_at") and record.get("phase") != "rejected"):
                    return None
            observed = timestamp(rejected_at) if rejected_at else datetime.now(timezone.utc)
            try:
                created = timestamp(created_at) if created_at else observed
            except ValueError:
                created = observed
            prefix = "Broker rejected submission: " if record and record.get("sent_at") else "Not submitted: "
            snapshot = rejection_snapshot(intent, self.settings, command_id=command_id,
                                          created_at=created, rejected_at=observed,
                                          message=prefix + error_detail(reason, self.settings))
            record = record or {"account": self.journal.account, "command_id": command_id,
                                "intent": intent, "fingerprint": fingerprint}
            record.update(phase="rejected", rejection_snapshot=snapshot)
            self.journal.save(command_id, record)
            return snapshot

    def rejection_snapshots(self):
        """Read durable refusals independently of broker/session availability."""
        with self._lock():
            return [record["rejection_snapshot"] for record in self.journal.records()
                    if record.get("rejection_snapshot")]

    def _guard_sell(self, counter, quantity):
        context = self.client.account_context()
        data = self._read("positions", {"account_channel": context["account_channel"]})
        if str(data.get("account_channel", "")) != context["account_channel"]:
            raise ValueError("Sell availability belongs to a different account.")
        rows = self._positions(data)
        matches = [row for row in rows if row.get("counter_id") == counter]
        if len(matches) != 1:
            raise ValueError("No unambiguous long holding exists for this sell.")
        row = matches[0]
        owned = decimal(row["quantity"], "owned quantity")
        available = decimal(row["available_quantity"], "available quantity")
        pending = Decimal(0)
        broker_reservations = {}
        for order in self._orders():
            if order.get("status") not in ACTIVE | TERMINAL:
                raise ValueError("Unknown order status prevents a reliable sell availability check.")
            if order.get("counter_id") == counter and int(order["action"]) == 2 and order["status"] in ACTIVE:
                remaining = max(Decimal(0), decimal(order["quantity"]) - decimal(order["executed_qty"]))
                broker_reservations[order_id(order)] = remaining
                pending += remaining
        lane = getattr(self, "ticket_lane", None)
        if lane is not None:
            for ticket,(remaining,_) in lane.reservations("SELL", counter.split("/")[-1]).items():
                pending += max(Decimal(0), remaining - broker_reservations.get(ticket,Decimal(0)))
        sellable = max(Decimal(0), min(available, owned - pending))
        if decimal(quantity) > sellable:
            raise ValueError(f"Sell exceeds available long shares after open sells "
                             f"(requested={quantity}, sellable={sellable}, owned={owned}, "
                             f"available={available}, pending_sells={pending}); short selling is disabled.")

    def _guard_submission(self, records=None):
        lane = getattr(self, "ticket_lane", None)
        managed = {(row["command"],row["ticket"]) for row in lane.pending() if row["state"]=="active"} if lane else set()
        if any(row.get("sent_at") and row.get("phase") not in {"finished", "rejected"}
               and not (row.get("phase")=="managed" and (row.get("command_id"),row.get("order_id")) in managed)
               for row in (self.journal.records() if records is None else records)):
            raise OrderUncertain("A previous submission is unresolved; reconcile the order journal before placing another order.")

    def _market_session(self):
        # The BSL adapter resolves US exchange holidays and regular/extended sessions.
        data = self._read("market_status", {})
        matches = [row for row in data.get("market_time", []) if row.get("market") == "US"]
        if len(matches) != 1:
            raise ValueError("Broker did not return one current US trading session.")
        row = matches[0]
        stamp = decimal(row.get("timestamp"), "market-status timestamp")
        age = decimal(str(time.time())) - stamp
        if not 0 <= age <= decimal(str(self.settings.get("api.marketStatusMaxAgeSeconds", 30))):
            raise ValueError("Broker trading-session status is stale or future-dated.")
        session = {201: "premarket", 202: "regular", 203: "afterhours"}.get(row.get("trade_status"))
        if session is None:
            raise ValueError("The US market is closed or in an unsupported session; market order was not queued.")
        return session

    def _prepare(self, symbol, quantity, side, price, *, records=None):
        self._guard_submission(records)
        counter = "ST/US/" + symbol
        info = self._read("order_info", {"counter_id": counter})
        if info.get("counter_id") != counter:
            raise ValueError("Order information returned a different security.")
        channel = info["channel_infos"]
        self._check_account(channel, self.client.account_context())
        if not channel.get("support_trade") or channel.get("restricted"):
            raise ValueError("The account cannot trade this security.")
        lane = getattr(self, "ticket_lane", None)
        if lane is not None and side == "Buy":
            holds = lane.reservations("BUY")
            if holds:
                if price is None:
                    raise ValueError("A new market buy needs a verified price cap while other buys are open")
                available = info.get("verified_usd_available")
                if available is None:
                    cash = self._read("cash")
                    balances = [r for r in cash.get("cash_balance",[]) if r.get("currency")=="USD"]
                    if cash.get("account_channel") != self.client.account_context()["account_channel"] or len(balances)!=1:
                        raise ValueError("Cannot verify USD cash for overlapping buy orders")
                    available = balances[0]["balance"]
                reserved = sum(qty*limit for qty,limit in holds.values())
                if decimal(quantity) * decimal(OrderAutomation.order_price(price, side)) + reserved > decimal(available):
                    raise ValueError("Buy exceeds verified USD cash after outstanding reservations")
        lot = decimal(info["buy_lot_size" if side == "Buy" else "sell_lot_size"], "lot size")
        if lot <= 0 or decimal(quantity) % lot:
            raise ValueError("Quantity is not a multiple of the supported lot size.")
        if side == "Sell":
            self._guard_sell(counter, quantity)
        pricing = {"requestedOrderType": "LO" if price is not None else "MO"}
        extended_market = False
        if price is None:
            session_name = self._market_session()
            extended_market = session_name != "regular"
            if extended_market and not self.settings.get("api.extendedHoursMarketOrders", True):
                raise ValueError("Premarket/after-hours market-to-limit conversion is disabled.")
            pricing["tradingSession"] = session_name
        kind = "LO" if price is not None or extended_market else "MO"
        config = channel.get("order_type_config", {}).get(kind, {})
        session = 2 if kind == "LO" else 1
        if session not in config.get("support_sessions", []) or 0 not in config.get("support_time_in_forces", []):
            raise ValueError("The original day-order/session settings are unavailable for this security.")
        if "USD" not in channel.get("settlement_currency", []):
            raise ValueError("USD settlement is unavailable for this security.")
        body = {"action": "1" if side == "Buy" else "2", "counter_id": counter,
                "order_type": kind, "quantity": quantity, "time_in_force": "0",
                "settlement_currency": "USD"}
        if price is not None:
            # Preserve the original intent/fingerprint; reconcile against this
            # effective request price so old command IDs remain deduplicated.
            body.update(price=OrderAutomation.order_price(price, side), force_only_rth="2")
            pricing.update(priceSource="command", referencePrice=price)
        elif extended_market:
            selected = self.price_books.price(symbol, side, quantity)
            pricing.update(selected.details())
            pricing["priceBookAgeSeconds"] = round(time.time() - selected.timestamp_ns / 1e9, 3)
            effective = OrderAutomation.order_price(selected.price, side, "Kafka book price")
            body.update(price=effective, force_only_rth="2")
        else:
            # A true market order has no client-selected price. Only the
            # extended-hours limit conversion needs a quote/book lookup.
            pricing["priceSource"] = "broker_market_execution"
        pricing["effectiveOrderType"] = kind
        if "price" in body:
            pricing["submittedPrice"] = body["price"]
        workflow_step("prepare_ticket", **pricing)
        LOG.info("api_order_pricing command_id=%s %s", command_context.get(), json.dumps(pricing, separators=(",", ":")))
        return body, pricing

    def _reconcile(self, record, key):
        workflow_step("reconcile_submission")
        identifier = record.get("order_id") or record.get("submission_error", {}).get("order_id")
        if not identifier:
            matches = [row for row in self._orders(include_terminal=True)
                       if row.get("client_request_id") == record["request"]["client_request_id"]]
            if len(matches) == 1:
                identifier = order_id(matches[0])
            else:
                raise OrderUncertain("Submission outcome is unknown; it was not resubmitted. Inspect the order journal and broker orders.")
        row = self._detail(order_id({"id": identifier}))
        expected = record["request"]
        if (row.get("counter_id") != expected["counter_id"] or str(row.get("action")) != expected["action"]
                or decimal(row.get("quantity")) != decimal(expected["quantity"])
                or row.get("order_type") != expected["order_type"]
                or (expected["order_type"] == "LO" and decimal(row.get("price")) != decimal(expected["price"]))):
            raise OrderUncertain("Acknowledged order does not match the intended ticket.", submitted=True)
        if not record.get("order_id"):
            if any(other.get("intent") and other.get("order_id") == identifier and other["command_id"] != key
                   for other in self.journal.records()):
                raise OrderUncertain("Broker ticket is already linked to a different command.", submitted=True)
            if record.get("submission_error", {}).get("order_id"):
                if decimal(row.get("submitted_at")) < int(record["sent_at"]):
                    raise OrderUncertain("Broker ticket predates the dispatched command.", submitted=True)
            record.update(order_id=identifier, phase="accepted")
            self.journal.save(key, record)
        return row

    def _wait_ioc_deadline(self, record):
        remaining = self.journal.ioc_remaining(record)
        if remaining > 0:
            self.sleeper(remaining)

    def _cancel_one(self, identifier, record, key, *, recovering=False, verified_row=None):
        workflow_step("confirm_cancel", orderId=identifier)
        row = verified_row if verified_row is not None else self._detail(identifier)
        identity = record.get("cancel_identity")
        if identity is not None and cancel_ticket_identity(row) != identity:
            raise OrderUncertain("Broker ticket identity changed during cancellation recovery")
        if row["status"] in TERMINAL:
            return row
        acknowledged = record.get("cancel_acknowledged_at")
        retry = (key == "cancel:" + identifier and acknowledged is not None
                 and not record.get("cancel_retry_sent_at")
                 and time.time() - acknowledged >= self.settings.get("api.cancelRetryAfterSeconds", 30)
                 and still_working_after_cancel(row, record.get("cancel_identity")))
        if not record.get("cancel_sent_at") or retry:
            body = {**self.client.account_context(), "order_id": identifier, "order_id_str": identifier}
            if retry:
                body["retry_identity"] = record["cancel_identity"]
            def sent():
                claim_managed_cancel(self.directory / "ticket-work.sqlite3", self.journal.account, identifier, retry=retry)
                if retry:
                    record["cancel_retry_sent_at"] = time.time()
                else:
                    record["cancel_sent_at"] = time.time()
                    record["cancel_identity"] = cancel_ticket_identity(row)
                self.journal.save(key, record)
            try:
                if verified_row is not None and not retry:
                    self._wait_ioc_deadline(record)
                if verified_row is not None and not retry and isinstance(self.client, TradingApiClient):
                    self.client._withdraw_verified(identifier, row, before_send=sent)
                else:
                    self.client.write("withdraw", body, before_send=sent)
                if not retry:
                    record["cancel_acknowledged_at"] = time.time()
                    self.journal.save(key, record)
            except AlreadyCancelling:
                pass
            except (ApiError, SessionError):
                lane = getattr(self, "ticket_lane", None)
                if lane is not None and record.get("cancel_sent_at"):
                    lane.block_ticket(identifier)
                workflow_retry("Cancel response was not confirmed; checking its order status")
        elif recovering:
            return row
        # A cancel acknowledgment is not a terminal status. Never treat absence of a
        # Cancel button or a timeout as successful cancellation.
        for delay in self.settings.get("api.cancelPollDelaysSeconds", [0, 1, 1, 2]):
            if delay:
                self.sleeper(delay)
            row = self._detail(identifier)
            if row["status"] in TERMINAL:
                return row
        raise OrderUncertain("Cancellation is still unconfirmed; no additional cancel was sent.", submitted=bool(record.get("request")))

    def _order(self, symbol, quantity, side, price=None, *, kill=False, ioc_cancel_after_ms=None, dry_run=False, no_submit=False, recovery=False):
        symbol = OrderAutomation.normalize_symbol(symbol)
        side = OrderAutomation.normalize_side(side)
        quantity = OrderAutomation.positive_number(quantity, "quantity")
        price = OrderAutomation.positive_number(price, "price") if price is not None else None
        intent = {"symbol": symbol, "side": side, "quantity": quantity, "price": price, "kill": kill}
        if ioc_cancel_after_ms is not None:
            if not kill or type(ioc_cancel_after_ms) is not int or not 0 <= ioc_cancel_after_ms <= 300_000:
                raise ValueError("IOC cancellation delay must be an integer from 0 to 300000 ms")
            intent["ioc_cancel_after_ms"] = ioc_cancel_after_ms
        fingerprint = hashlib.sha256(json.dumps(intent, sort_keys=True).encode()).hexdigest()
        key = command_context.get() or "cli:" + uuid.uuid4().hex
        with self._lock():
            workflow_attempt(1)
            if dry_run or no_submit:
                workflow_step("prepare_ticket")
                body, pricing = self._prepare(symbol, quantity, side, price)
                return {"ok": True, "dryRun": dry_run, "submitted": False, "kill": kill,
                        "ticket": body, "pricing": pricing}
            self._order_action_delay()
            record = self.journal.read(key)
            if record:
                if record.get("fingerprint") != fingerprint:
                    raise ValueError("Command ID was already used for a different order.")
                if record.get("result"):
                    return {**record["result"], "deduplicated": True}
                if record["phase"] == "rejected":
                    raise ValueError("This command was previously rejected; use a new command ID for a new intent.")
            lane = getattr(self, "ticket_lane", None)
            if not recovery and record and record["phase"] == "managed" and lane:
                return {"ok":True, "submitted":True, "orderId":record["order_id"], "completion_pending":True, "deduplicated":True}
            if not record or record["phase"] == "prepared":
                if lane and price is None:
                    lane.await_capacity(exclusive=True)
                workflow_step("prepare_ticket")
                # Read-only preflight can run while verified tickets are settling.
                # If capacity still fills the account afterwards, refresh the
                # observations before dispatching against the newly available slot.
                while True:
                    records = list(self.journal.records())
                    body, pricing = self._prepare(symbol, quantity, side, price, records=records)
                    if lane is None or not lane.await_capacity(exclusive=price is None):
                        break
                # Internal journal identifier only; BSL does not echo a verified
                # client idempotency key. Never match a lost send by symbol/time.
                previous = [int(row["request"]["client_request_id"]) for row in records if row.get("request")]
                request_id = str(max([time.time_ns() // 1_000_000, *[x + 1 for x in previous]]))
                body["client_request_id"] = request_id
                # Save the native request/reply correlation before the socket write.
                body["msgnum"] = "place_order_response_" + str(time.time_ns())
                record = {"account": self.journal.account, "command_id": key, "fingerprint": fingerprint,
                          "intent": intent, "request": body, "pricing": pricing, "phase": "prepared"}
                self.journal.save(key, record)
                def sent():
                    check_submission_window()
                    if lane:
                        lane.check_writable()
                    record.update(phase="dispatched", sent_at=time.time())
                    self.journal.save(key, record)
                workflow_step("submit")
                try:
                    response = self.client.write("submit", body, before_send=sent)
                    record.update(order_id=order_id(response), phase="accepted")
                    self.journal.save(key, record)
                except ApiError as error:
                    result = error.result
                    if result.path == "place_order" and record.get("sent_at"):
                        record["submission_error"] = {
                            "code": result.api_code, "msgnum": result.request_id,
                            "reason": error_detail(result.payload.get("reason", ""), self.settings),
                            "order_id": result.payload.get("order_id"),
                        }
                    record["phase"] = "rejected" if 400 <= result.http_status < 500 else "ambiguous"
                    if record["phase"] == "rejected" and record.get("sent_at"):
                        from .order_status import rejection_snapshot
                        message = f"Broker rejected submission: {error}"
                        if record.get("submission_error", {}).get("reason"):
                            message += " " + record["submission_error"]["reason"]
                        record["rejection_snapshot"] = rejection_snapshot(
                            intent, self.settings, command_id=key, message=message,
                            created_at=datetime.fromtimestamp(record["sent_at"], timezone.utc),
                            rejected_at=datetime.now(timezone.utc))
                    self.journal.save(key, record)
                    if record["phase"] == "rejected":
                        raise
                except (SessionError, ValueError, KeyError, OSError):
                    if record["phase"] == "prepared":
                        raise
                    record["phase"] = "ambiguous"
                    try:
                        self.journal.save(key, record)
                    except (SessionError, OSError) as error:
                        raise OrderUncertain("Submission journal could not be saved; inspect broker orders before continuing.",
                                             submitted=bool(record.get("order_id"))) from error
            if record["phase"] == "ambiguous" or record["phase"] == "dispatched":
                workflow_retry("Submission response is ambiguous; reconciling without resubmission")
                workflow_attempt(2)
            if not recovery and lane and price is not None and record.get("order_id") and record["phase"] == "accepted":
                return self._handoff(record,key)
            with self._completion_lock(key):
                record = self.journal.read(key)
                if record.get("result"):
                    return {**record["result"], "deduplicated":True}
                result = self._finish_order(record, key, kill)
                if lane:
                    if result["status"] not in TERMINAL:
                        lane.register(key, result["orderId"], symbol, side.upper(), quantity, record["request"].get("price"))
                    lane.finish(key, terminal=result["status"] in TERMINAL, filled=result["filledQty"])
                return result

    def _finish_order(self, record, key, kill):
        workflow_step("confirm_result")
        try:
            row = self._reconcile(record, key)
            if kill and row["status"] not in TERMINAL:
                workflow_step("fok_cancel")
                row = self._cancel_one(record["order_id"], record, key, verified_row=row)
            self._remember_order(record, row)
            if row["status"] in {"RejectedStatus", "ExpiredStatus"}:
                record.update(phase="rejected", broker_status=row["status"], confirmed_fill=row.get("executed_qty","0"))
                self.journal.save(key, record)
                raise OrderFailed(row["status"])
            result = {"ok": True, "submitted": True, "kill": kill, "result": "api_order",
                      "status": row["status"], "filledPrice": row.get("executed_price", ""),
                      "filledQty": row.get("executed_qty", "0"), "orderId": record["order_id"]}
            if record.get("pricing"):
                result["pricing"] = record["pricing"]
            record.update(phase="finished", result=result)
            self.journal.save(key, record)
            return result
        except (SessionError, ApiError, ValueError, OSError, KeyError) as error:
            raise OrderUncertain("Order was acknowledged but confirmation failed; inspect its recorded order ID.",
                                 submitted=bool(record.get("order_id"))) from error

    def recover_pending(self):
        """Reconcile interrupted commands before the runner accepts new work.

        Existing requests are only looked up. An acknowledged synthetic FOK may
        still need its one cancellation request after an interrupted process.
        """
        with self._lock():
            records = list(self.journal.records())
        recovered = 0
        for record in records:
            if (record.get("phase") == "cancel" and record.get("cancel_sent_at")
                    and record["command_id"] == "cancel:" + str(record.get("order_id"))):
                key = record["command_id"]
                with self._lock():
                    current = self.journal.read(key)
                    if current["phase"] != "cancel":
                        continue
                    try:
                        row = self._cancel_one(current["order_id"], current, key, recovering=True)
                    except AuthenticationRequired:
                        raise
                    except (OrderUncertain, ApiError, SessionError, ValueError) as error:
                        LOG.warning("Exact cancellation confirmation deferred order_id=%s error_type=%s",
                                    current["order_id"], type(error).__name__)
                        continue
                    if row["status"] in TERMINAL:
                        self._remember_order(current, row)
                        current.update(phase="finished", status=row["status"])
                        self.journal.save(key, current)
                        recovered += 1
                continue
            if not record.get("sent_at") or record.get("phase") in {"finished", "rejected"}:
                continue
            lane = getattr(self, "ticket_lane", None)
            if lane and lane.owns(record["command_id"]):
                continue
            intent = record["intent"]
            token = command_context.set(record["command_id"])
            try:
                try:
                    self._order(intent["symbol"], intent["quantity"], intent["side"], intent["price"],
                                kill=intent["kill"], ioc_cancel_after_ms=intent.get("ioc_cancel_after_ms"), recovery=True)
                except OrderFailed as error:
                    # The exact ticket was reconciled and its terminal failure
                    # saved. It cannot fill later or block startup indefinitely.
                    LOG.warning("api_recovery_terminal_failure command_id=%s status=%s", record["command_id"], error.status)
                recovered += 1
            finally:
                command_context.reset(token)
        LOG.info("api_recovery_finished recovered_commands=%d", recovered)
        return {"ok": True, "recovered": recovered}

    @logged_workflow
    def market_order(self, symbol, quantity, side, *, dry_run=False, no_submit=False):
        return self._order(symbol, quantity, side, dry_run=dry_run, no_submit=no_submit)

    @logged_workflow
    def limit_order(self, symbol, price, quantity, side, *, kill=False, ioc_cancel_after_ms=None, dry_run=False, no_submit=False):
        return self._order(symbol, quantity, side, price, kill=kill, ioc_cancel_after_ms=ioc_cancel_after_ms,
                           dry_run=dry_run, no_submit=no_submit)

    @logged_workflow
    def cancel_order(self, identifier, *, dry_run=False):
        if not isinstance(identifier, str) or not identifier or identifier != identifier.strip():
            raise ValueError("An exact broker order ID is required.")
        with self._lock():
            if dry_run:
                row = self._detail(identifier)
                return {"dryRun": True, "orderId": identifier, "status": row["status"]}
            # _cancel_one reads and verifies the exact ticket immediately before
            # deciding whether to withdraw. A second pre-delay lookup is redundant.
            self._order_action_delay()
            key = "cancel:" + identifier
            record = self.journal.read(key) or {"account": self.journal.account, "command_id": key,
                                               "phase": "cancel", "order_id": identifier}
            final = self._cancel_one(identifier, record, key)
            self._remember_order(record, final)
            record.update(phase="finished", status=final["status"])
            self.journal.save(key, record)
            return {"orderId": identifier, "status": final["status"],
                    "canceled": final["status"] in {"CanceledStatus", "PartialWithdrawal"}}

    @logged_workflow
    def cancel_all(self, *, dry_run=False):
        with self._lock():
            workflow_attempt(1)
            if not dry_run:
                self._order_action_delay()
            rows = self._orders()
            if any(row.get("status") not in ACTIVE | TERMINAL for row in rows):
                raise ValueError("An unknown order status prevents cancel-all.")
            pending = [row for row in rows if row["status"] in ACTIVE]
            if dry_run:
                return {"dryRun": True, "canceledCount": 0, "remainingDetected": len(pending), "canceledOrders": []}
            maximum = int(self.settings.get("automation.maxCancelCount", 50))
            canceled = []
            for row in pending[:maximum]:
                identifier = order_id(row)
                key = "cancel:" + identifier
                record = self.journal.read(key) or {"account": self.journal.account, "command_id": key,
                                                   "phase": "cancel", "order_id": identifier}
                final = self._cancel_one(identifier, record, key)
                self._remember_order(record, final)
                record.update(phase="finished", status=final["status"])
                self.journal.save(key, record)
                if final["status"] in {"CanceledStatus", "PartialWithdrawal"}:
                    canceled.append({"orderId": identifier, "status": final["status"]})
            remaining = [row for row in self._orders() if row["status"] not in TERMINAL]
            if remaining:
                raise OrderUncertain("Cancel-all finished with open orders remaining.")
            return {"completedAt": datetime.now(timezone.utc).isoformat(), "dryRun": False,
                    "canceledCount": len(canceled), "remainingDetected": 0, "canceledOrders": canceled}
