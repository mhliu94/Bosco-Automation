from concurrent.futures import ThreadPoolExecutor
import threading

from bosco.order_batch import OrderBatch


def test_parallel_current_order_checks_share_one_read_and_preserve_private_results():
    batch=OrderBatch()
    entered=threading.Event();finish=threading.Event();calls=[]
    def load():
        calls.append(1);entered.set();assert finish.wait(2);return [{"id":"1","native":{"status":"new"}}]
    with ThreadPoolExecutor(max_workers=2) as e:
        a=e.submit(batch.read,load);assert entered.wait(1)
        b=e.submit(batch.read,load);finish.set()
        one,two=a.result(),b.result()
    assert len(calls)==1
    one[0]["native"]["status"]="changed"
    assert two[0]["native"]["status"]=="new"


def test_a_write_invalidates_an_inflight_order_list():
    batch=OrderBatch(clock=lambda: 1.0)
    enter=threading.Event();release=threading.Event();calls=[]
    def load():
        calls.append(1)
        if len(calls)==1:enter.set();assert release.wait(2)
        return [{"id":str(len(calls))}]
    with ThreadPoolExecutor(max_workers=1) as e:
        result=e.submit(batch.read,load);assert enter.wait(1);batch.invalidate();release.set()
        assert result.result()==[{"id":"2"}]
    # A fresh exposure check does not accept an earlier cached observation.
    assert batch.read(load,fresh=True)==[{"id":"3"}]
