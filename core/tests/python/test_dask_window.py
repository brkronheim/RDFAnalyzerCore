from concurrent.futures import Future
import sys
from types import ModuleType
from unittest import TestCase
from unittest.mock import Mock, patch

from rdfproduction.executors import dispatch_dask


class DaskWindow(TestCase):
    def test_slow_branch_does_not_block_refill_or_exceed_window(self):
        peak = []
        order = []
        branches = {i: Mock() for i in range(77)}
        for i, branch in branches.items():
            branch.complete.return_value = i % 10 == 0
            branch.execute.return_value = i

        def submit(fn, pure):
            f = Future()
            f.set_result(fn())
            return f

        class Completed:
            def __init__(self, initial):
                self.live = list(initial)
                peak.append(len(self.live))
            def __iter__(self):
                return self
            def __next__(self):
                if not self.live:
                    raise StopIteration
                future = self.live.pop()
                order.append(future.result())
                return future
            def add(self, f):
                self.live.append(f)
                peak.append(len(self.live))

        module = ModuleType("distributed")
        module.Client = Mock()
        module.Client.return_value.submit.side_effect = submit
        module.as_completed = Completed
        with patch.dict(sys.modules, {"distributed": module}):
            dispatch_dask(branches, max_in_flight=3, publish=lambda text: None)
        self.assertEqual(max(peak), 3)
        self.assertEqual(order[-1], 1)
        self.assertEqual(set(order), {i for i in branches if i % 10})
        for i, branch in branches.items():
            if i % 10:
                branch.mark_complete.assert_called_once_with(i)
            else:
                branch.execute.assert_not_called()
