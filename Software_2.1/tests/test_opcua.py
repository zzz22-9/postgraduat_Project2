import asyncio
import unittest
from collections import Counter
from datetime import UTC, datetime
from queue import Queue
from unittest.mock import patch

from asyncua import ua

from data_connector.models import RawMessage
from data_connector.opcua_config import NODES, Station
from data_connector.parser.opcua import parse_opcua
from data_connector.pipeline import run_pipeline
from data_connector.runners.opcua_runner import collect


def raw(value=3.0, kind="Float", code=0, index=0):
    dv = ua.DataValue(ua.Variant(value, ua.VariantType[kind]), ua.StatusCode(code))
    return RawMessage("CNC_01", "OPC-UA", Station().url, datetime.now(UTC), dv,
                      {"node_id": list(NODES)[index]})


class TestCNC(unittest.TestCase):
    def test_contract(self):
        saved = []
        run_pipeline(raw, parse_opcua, saved.extend)
        message, = saved
        self.assertEqual(message.object_hint, {"object_type": "Equipment", "object_id": "E-ASM"})
        self.assertEqual(message.raw_data["SpindleCurrent"], 3)
        self.assertEqual(message.context, {})
        self.assertIsNone(message.metadata["source_timestamp"])
        self.assertIsNone(message.metadata["server_timestamp"])
        self.assertIsNone(message.source_timestamp)

    def test_quality(self):
        for code, expected in [(0x803C0000, "Bad"), (0x40000000, "Uncertain")]:
            record, = parse_opcua(raw(code=code))
            self.assertNotIn("SpindleCurrent", record.data)
            self.assertEqual(record.metadata["quality"], expected)
            self.assertEqual(record.metadata["diagnostic_value"], 3)
        self.assertEqual(ua.StatusCode(0x803C0000).name, "BadOutOfRange")

    def test_alarm(self):
        record, = parse_opcua(raw(1, "UInt16", index=3))
        self.assertEqual(record.data["AlarmCode"], 1)
        self.assertEqual(record.metadata["quality"], "Good")

    def test_invalid(self):
        for msg in [raw(float("inf")), raw(float("nan")), raw(1., "Double"), raw([1.])]:
            with self.assertRaises(ValueError):
                parse_opcua(msg)

    def test_capacity(self):
        with self.assertRaises(ValueError):
            Station(capacity=0)


class TestRunner(unittest.IsolatedAsyncioTestCase):
    async def test_full_and_backoff(self):
        queue = Queue(1)
        counts = Counter()

        async def fake(station, generation, offer, ready):
            if generation < 3:
                raise TimeoutError()
            ready()
            offer(raw(1.))
            offer(raw(2.))
            raise ConnectionError()

        with patch("data_connector.runners.opcua_runner.subscribe", fake), patch(
            "data_connector.runners.opcua_runner.asyncio.sleep",
            side_effect=[None, None, asyncio.CancelledError],
        ) as sleep:
            with self.assertRaises(asyncio.CancelledError):
                await collect(Station(), queue, counts)
        self.assertEqual([c.args[0] for c in sleep.await_args_list], [1, 2, 1])
        self.assertEqual(queue.get_nowait().payload.Value.Value, 1.)
        self.assertEqual(counts["overflow"], 1)
