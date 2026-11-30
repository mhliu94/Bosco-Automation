from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from bosco.delta_order_monitor import DeltaOrderMonitor
import bosco.delta_order_monitor as module

def test_order_observations_reach_projection_without_holdings_reads(monkeypatch):
    runner = Mock(settings={}, running=True, stop_path=Path('nonexistent-stop-file'))
    api = Mock()
    api.poll_order_status.side_effect = [
        {'orders': [{'order_id': '1', 'status': 'PARTIALLY_FILLED', 'filled_quantity': 1}]},
        RuntimeError('temporary'),
        {'orders': [{'order_id': '1', 'status': 'PARTIALLY_FILLED', 'filled_quantity': 2}]},
        {'orders': [{'order_id': '1', 'status': 'PARTIALLY_FILLED', 'filled_quantity': 2}]},
    ]
    monkeypatch.setattr(module, 'ApiTrading', lambda settings: api)
    monitor = DeltaOrderMonitor(runner, Mock())
    waits = []
    def wait(delay):
        waits.append(delay)
        if len(waits) == 4: monitor.stop.set()
    monkeypatch.setattr(monitor.wake_event, 'wait', wait)
    ordered = []
    runner.request_holdings_refresh.side_effect = lambda: ordered.append('assets')
    runner._publish_orders.side_effect = lambda *args: ordered.append('orders')
    monitor.run()
    assert ordered == ['orders', 'orders', 'orders']
    runner.request_holdings_refresh.assert_not_called()
    assert len(waits) == 4 and all(.05 <= delay <= 1 for delay in waits)

def test_session_cooldown_keeps_monitor_alive_and_recovers(monkeypatch):
    from bosco.api import SessionRenewalDeferred
    runner=Mock(settings={},running=True,stop_path=Path('nonexistent-stop-file'))
    api=Mock();api.poll_order_status.side_effect=[SessionRenewalDeferred(28),{'orders':[]}]
    monkeypatch.setattr(module,'ApiTrading',lambda settings:api)
    monitor=DeltaOrderMonitor(runner,Mock());waits=[]
    def wait(delay):
        waits.append(delay)
        if len(waits)==2:monitor.stop.set()
    monkeypatch.setattr(monitor.stop,'wait',wait)
    monkeypatch.setattr(monitor.wake_event,'wait',wait)
    monitor.run()
    assert waits[0]==28 and api.poll_order_status.call_count==2
    runner._authentication_required.assert_not_called()
    runner._publish_orders.assert_called_once()
    assert runner.running

def test_order_receipt_is_offered_before_another_broker_round_trip(monkeypatch):
    runner = Mock(settings={}, running=True, stop_path=Path("absent"))
    api = Mock()
    snapshot = {"order_id": "ticket", "command_id": "child", "status": "FILLED"}
    api.journal.read.return_value = {"order_snapshot": snapshot}
    events = []
    api.poll_order_status.side_effect = lambda: events.append("broker_read") or {"orders": []}
    runner._publish_orders.side_effect = lambda producer, rows, **kwargs: events.append(("publish", rows, kwargs))
    monkeypatch.setattr(module, "ApiTrading", lambda settings: api)
    monitor = DeltaOrderMonitor(runner, Mock())
    monkeypatch.setattr(monitor.wake_event, "wait", lambda delay: monitor.stop.set())
    monitor.wake("child")
    monitor.run()
    assert events[:2] == [("publish", [snapshot], {"first_observation": True}), "broker_read"]
