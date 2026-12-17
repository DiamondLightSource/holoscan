"""Tests for the STXM projection summary protocol, without a GPU runtime."""

import importlib.util
import sys
import threading
import types
import unittest
from pathlib import Path
from queue import Queue
from unittest.mock import patch

import numpy as np


PIPELINE = Path(__file__).resolve().parents[1]


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Backend:
    def __init__(self):
        self.messages = []

    def publish(self, subject, data):
        self.messages.append((subject, data.tolist()))


class ScanSummaryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        core = types.ModuleType("holoscan.core")
        core.Operator = type("Operator", (), {})
        core.OperatorSpec = type("OperatorSpec", (), {})
        core.IOSpec = type("IOSpec", (), {})
        core.ConditionType = type("ConditionType", (), {})
        with patch.dict(sys.modules, {"cupy": types.ModuleType("cupy"),
                                     "holoscan.core": core}):
            cls.publish = load_module("stxm_publish_test", PIPELINE / "publish.py")
        cls.vis = load_module("stxm_vis_test", PIPELINE / "vis" / "vis_stxm.py")

    def setUp(self):
        self.sink = object.__new__(self.publish.SinkAndPublishOp)
        self.sink.backend = Backend()
        self.sink._outer_lock = threading.RLock()
        self.sink._reset_outer_summary()
        self.vis.energy_points.clear()
        self.vis.energy_scan_id = None

    def test_split_batches_and_reset_on_new_scan(self):
        self.sink._publish_outer_summary(np.array([1, 2]), "scan-a", 3)
        self.sink._publish_outer_summary(np.array([3, 10, 20, 30, 40]), "scan-a", 3)
        messages = self.sink.backend.messages
        self.assertEqual([msg[1][0] for msg in messages],
                         ["scan_flush", "outer_mean", "outer_mean"])
        self.assertEqual([(int(m[1][2]), float(m[1][3])) for m in messages[1:]],
                         [(0, 2.0), (1, 20.0)])
        old_scan_id = messages[0][1][1]

        queue = Queue()
        for _, event in messages:
            queue.put(np.array(event))
        self.vis.receive_scan_events(queue)
        self.assertEqual(self.vis.energy_points, {0: 2.0, 1: 20.0})

        self.sink._reset_outer_summary()
        self.sink._publish_outer_summary(np.array([7, 8, 9]), "scan-a", 3)
        for _, event in messages[3:]:
            queue.put(np.array(event))
        self.vis.receive_scan_events(queue)
        self.assertNotEqual(self.vis.energy_scan_id, old_scan_id)
        self.assertEqual(self.vis.energy_points, {0: 8.0})

    def test_recover_if_scan_start_was_missed(self):
        queue = Queue()
        self.vis.energy_scan_id = "old"
        self.vis.energy_points[0] = 100.0
        queue.put(np.array(["outer_mean", "new", "2", "4.5"]))
        self.vis.receive_scan_events(queue)
        self.assertEqual(self.vis.energy_points, {2: 4.5})

    def test_nats_queue_decodes_json_arrays(self):
        queue = Queue()
        queue.put(b'["outer_mean", "scan", "0", "3.5"]')
        result = self.vis.NatsArrayQueue(queue).get(block=False)
        self.assertEqual(result.tolist(), ["outer_mean", "scan", "0", "3.5"])


if __name__ == "__main__":
    unittest.main()