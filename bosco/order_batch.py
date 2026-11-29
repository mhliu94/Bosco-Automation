"""Coalesce complete, account-bound reads of today's orders."""
import copy
import threading
import time


class OrderBatch:
    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self.cv = threading.Condition()
        self.generation = 0
        self.loading = False
        self.snapshot = None

    def invalidate(self):
        with self.cv:
            self.generation += 1
            self.snapshot = None
            self.cv.notify_all()

    def read(self, load, *, fresh=False):
        entered = self.clock()
        while True:
            with self.cv:
                if self.snapshot is not None:
                    began, completed, rows = self.snapshot
                    if began >= entered or (not fresh and self.clock()-completed <= .25):
                        return copy.deepcopy(rows)
                if self.loading:
                    self.cv.wait()
                    continue
                self.loading = True
                generation = self.generation
                began = self.clock()
            try:
                rows = load()
            except BaseException:
                with self.cv:
                    self.loading = False
                    self.cv.notify_all()
                raise
            with self.cv:
                self.loading = False
                if self.generation == generation:
                    self.snapshot = began, self.clock(), rows
                    self.cv.notify_all()
                    return copy.deepcopy(rows)
                self.cv.notify_all()
