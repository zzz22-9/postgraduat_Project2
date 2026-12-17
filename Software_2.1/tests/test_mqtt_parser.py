import json
import unittest
from datetime import datetime, timezone

from data_connector.models import RawMessage
from data_connector.parser.mqtt_json import parse_mqtt_json

DEVICES = {"factory/line1/CNC_01/command": "E-ASM",
           "factory/line1/Vision_01/command": "E-QC",
           "factory/line1/Robot_01/command": "E-MOVE"}


class TestMqttParser(unittest.TestCase):
    def setUp(self):
        self.config = dict(source_id="MES_A", equipment_by_topic=DEVICES, schema_version="1.0", qos=1)
        self.data = dict(cmd="START", wo="WO-1", op="OP-2", quantity=2, dataset="FIELD-ASSETS-V1")

    def raw(self, data=None, topic=None):
        topic = topic or next(iter(DEVICES))
        payload = data if isinstance(data, bytes) else json.dumps(
            self.data if data is None else data, indent=2, ensure_ascii=False).encode()
        return RawMessage("MES_A", "MQTT", topic, datetime.now(timezone.utc), payload,
                          dict(topic=topic, qos=1, retain=False, dup=True, mid=712,
                               payload_bytes_hex=payload.hex()))

    def parse(self, raw):
        [record] = parse_mqtt_json(raw, config=self.config)
        return record

    def test_all_targets_and_exact_bytes(self):
        for topic, equipment in DEVICES.items():
            raw = self.raw(topic=topic)
            raw.metadata.update(equipment_id="untrusted", run_id="local")
            record = self.parse(raw)
            self.assertEqual(record.data, self.data)
            self.assertEqual(record.record_type, "equipment_command")
            self.assertEqual(record.endpoint, topic)
            self.assertEqual(record.received_at, raw.received_at)
            self.assertEqual(record.metadata["equipment_id"], equipment)
            self.assertEqual(raw.metadata["equipment_id"], "untrusted")
            self.assertNotIn("run_id", record.metadata)
            self.assertEqual(bytes.fromhex(record.metadata["payload_bytes_hex"]), raw.payload)
            self.assertEqual(record.metadata["mid"], 712)
            self.assertTrue(record.metadata["dup"])
            json.dumps(record.metadata, allow_nan=False)

    def test_nonempty_strings_preserved(self):
        data = dict(self.data, wo="工单 1", cmd=" START ")
        self.assertEqual(self.parse(self.raw(data)).data, data)

    def test_invalid_utf8_and_json(self):
        for value in (b"\xff", b"{", b"", b'{"cmd": "START", "cmd": "STOP"}'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.parse(self.raw(value))

    def test_duplicate_keys_even_for_otherwise_valid_object(self):
        payload = b'{"cmd":"X",' + json.dumps(self.data).encode()[1:]
        with self.assertRaisesRegex(ValueError, "重复"):
            self.parse(self.raw(payload))

    def test_non_object(self):
        for value in (b"null", b"[]", b"false", b"1", b'"text"'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.parse(self.raw(value))

    def test_absent_and_extra_keys(self):
        for key in self.data:
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.parse(self.raw({k: v for k, v in self.data.items() if k != key}))
        with self.assertRaises(ValueError):
            self.parse(self.raw(dict(self.data, order_id="injected")))

    def test_string_types(self):
        for k in ("wo", "op", "cmd", "dataset"):
            for value in (" ", None, 1, True, [], {}):
                with self.subTest(key=k, value=value), self.assertRaises(ValueError):
                    self.parse(self.raw({**self.data, k: value}))

    def test_invalid_quantity(self):
        for value in (0, -1, True, False, 1.0, "2", None, [], float("nan")):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.parse(self.raw(dict(self.data, quantity=value)))

    def test_unknown_topic(self):
        with self.assertRaisesRegex(ValueError, "Topic"):
            self.parse(self.raw(topic="factory/line1/CNC_01/dispatch"))

    def test_wrong_origin_and_payload_type(self):
        for key in ("protocol", "source_id", "payload"):
            raw = self.raw()
            setattr(raw, key, "wrong")
            with self.subTest(key=key), self.assertRaises((ValueError, TypeError)):
                self.parse(raw)

    def test_inconsistent_wire_metadata(self):
        for key, value in (("topic", "wrong"), ("qos", True), ("mid", 0), ("retain", 1),
                           ("dup", None), ("payload_bytes_hex", "00"), ("stats", {"x": b"x"})):
            raw = self.raw()
            raw.metadata[key] = value
            with self.subTest(key=key), self.assertRaises((ValueError, TypeError)):
                self.parse(raw)
