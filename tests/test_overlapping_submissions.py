"""Exercise the live intake's durable handoff with the production order workflow."""
import threading
from unittest.mock import Mock

import pytest
from . import test_api_trading as fixtures
from bosco.diagnostics import command_context


@pytest.mark.parametrize("side", ["Buy","Sell"])
def test_second_order_cannot_spend_the_first_unconfirmed_reservation(side):
    case=fixtures.TradingTests();case.setUp()
    api=case.api;br=case.broker
    original=br.read
    reached=threading.Event();proceed=threading.Event()
    def read(name,params=None):
        if name=="order_detail":
            reached.set()
            assert proceed.wait(5)
        out=original(name,params)
        data=out.payload.get("data",{})
        if name=="orders":
            data.update(orders=[],count="0",has_more=False)
        if name=="positions":
            data["stockhold"]["holdings"][0].update(quantity="3",available_quantity="3")
        if name=="cash" and "cash_balance" in data:
            data["cash_balance"]=[{"currency":"USD","balance":"6"}]
        return out
    br.read=read;api.journal.ioc_wait_seconds=0
    api.start_ticket_lane()
    try:
        first=api.limit_order("BIYA","2.28","2",side,kill=True)
        assert first["completion_pending"] and reached.wait(2)
        token=command_context.set("another")
        try:
            with pytest.raises(ValueError,match="available|exceeds"):
                api.limit_order("BIYA","2.28","2",side,kill=True)
        finally:command_context.reset(token)
        assert len(br.writes("submit"))==1
    finally:
        proceed.set();api.stop_ticket_lane();case.doCleanups()


def test_upgrade_reserves_existing_working_limit_at_the_submitted_tick():
    from decimal import Decimal
    case = fixtures.TradingTests()
    case.setUp()
    api = case.api
    try:
        result = api.limit_order("BIYA","2.281","2","Buy")
        api.start_ticket_lane()
        assert api.ticket_lane.reservations("BUY")[result["orderId"]] == (2, Decimal("2.29"))
        assert not api.ticket_lane.pending()
    finally:
        api.stop_ticket_lane()
        case.doCleanups()


def test_restart_finishes_the_exact_handoff_only_once():
    case=fixtures.TradingTests();case.setUp()
    api=case.api;br=case.broker;api.journal.ioc_wait_seconds=0
    api.start_ticket_lane()
    api.ticket_lane.submit=Mock()  # Crash between the durable handoff and worker scheduling.
    try:
        receipt=api.limit_order("BIYA","2.28","2","Buy",kill=True)
        assert api.journal.read("test-command")["order_id"]==receipt["orderId"]
        api.stop_ticket_lane()
        api.recover_pending()
        api.start_ticket_lane();api.stop_ticket_lane()
        assert api.journal.read("test-command")["phase"]=="finished"
        assert len(br.writes("submit"))==len(br.writes("withdraw"))==1
    finally:
        api.stop_ticket_lane();case.doCleanups()


def test_prior_day_exact_history_releases_only_the_matching_reservation():
    import time
    from datetime import datetime, timezone
    case = fixtures.TradingTests()
    case.setUp()
    api, broker = case.api, case.broker
    try:
        result = api.limit_order("BIYA","2.28","2","Buy")
        key, ticket = "test-command", result["orderId"]
        original = api.journal.read(key)
        sent = int(time.time()) - 2*86400
        original["sent_at"] = sent
        original["order_snapshot"]["created_at"] = datetime.fromtimestamp(sent, timezone.utc).isoformat()
        api.journal.save(key, original)
        api.start_ticket_lane()
        broker.orders[ticket].update(status="CanceledStatus", submitted_at=str(sent+60))
        with pytest.raises(ValueError,match="creation time"):
            api.refresh_prior_day_reservation()
        assert ticket in api.ticket_lane.reservations("BUY")
        broker.orders[ticket]["submitted_at"] = str(sent)
        api.refresh_prior_day_reservation()
        assert not api.ticket_lane.reservations("BUY")
        assert len(broker.writes("submit")) == 1 and not broker.writes("withdraw")
    finally:
        api.stop_ticket_lane()
        case.doCleanups()


@pytest.mark.parametrize("terminal_second,quantity,releases", [(0,2,True),(7,2,True),(4,2,False),(7,3,False)])
@pytest.mark.parametrize("hour", [12, 23])
def test_prior_day_reservation_uses_its_exact_confirmed_cancel(terminal_second, quantity, releases, hour):
    from datetime import datetime, timedelta, timezone
    from zoneinfo import ZoneInfo
    case = fixtures.TradingTests()
    case.setUp()
    api = case.api
    try:
        ticket = api.limit_order("BIYA","2.28","2","Buy")["orderId"]
        original = api.journal.read("test-command")
        # The 23:59:57 Eastern case confirms the cancel on the next day.
        local = datetime.now(ZoneInfo("America/New_York")) - timedelta(days=2)
        sent = int(local.replace(hour=hour, minute=59, second=57).timestamp())
        def stamp(offset):
            return datetime.fromtimestamp(sent+offset, timezone.utc).isoformat()
        original.update(sent_at=sent+.1)
        original["order_snapshot"]["created_at"] = stamp(0)
        api.journal.save("test-command", original)
        receipt = dict(original["order_snapshot"], status="CANCELED", created_at=stamp(terminal_second), quantity=quantity)
        cancel_key = "cancel:"+ticket
        api.journal.save(cancel_key, {"account":api.journal.account, "command_id":cancel_key, "order_id":ticket,
                         "cancel_sent_at":sent+7.2, "phase":"finished", "status":"CanceledStatus", "order_snapshot":receipt})
        api.start_ticket_lane()
        api._detail = Mock(side_effect=ValueError("history unavailable"))
        if releases:
            api.refresh_prior_day_reservation()
            api._detail.assert_not_called()
            assert not api.ticket_lane.reservations("BUY")
        else:
            with pytest.raises(ValueError,match="history unavailable"):
                api.refresh_prior_day_reservation()
            assert ticket in api.ticket_lane.reservations("BUY")
    finally:
        api.stop_ticket_lane()
        case.doCleanups()
