import struct
import unittest
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timezone
from functools import partial

from data_connector.models import ParsedRecord, RawMessage
from data_connector.parser.modbus_tcp import parse_modbus_tcp


class TestModbusParser(unittest.TestCase):
    def setUp(self):
        # 在内存中构造独立设备配置与 Transport 形状的消息。
        self.config = {
            "source_id": "MODBUS_01",
            "host": "127.0.0.1",
            "port": 15020,
            "timeout": 5.0,
            "unit_id": 1,
            "function_code": 3,
            "start_address": 0,
            "count": 4,
            "byte_order": "big",
            "equipment_id": "E-MOVE",
            "equipment_name": "Robot_01",
            "source_doc": "docs/Modbus_TCP_技术审查与实施方案.md#3",
            "registers": [
                {
                    "register_ref": "40001",
                    "offset": 0,
                    "field": "current_a",
                    "data_type": "uint16",
                    "divisor": 1000,
                    "value_type": "float",
                    "unit": "A",
                },
                {
                    "register_ref": "40002",
                    "offset": 1,
                    "field": "temperature_c",
                    "data_type": "uint16",
                    "divisor": 10,
                    "value_type": "float",
                    "unit": "degC",
                },
                {
                    "register_ref": "40003",
                    "offset": 2,
                    "field": "load_percent",
                    "data_type": "uint16",
                    "divisor": 10,
                    "value_type": "float",
                    "unit": "%",
                },
                {
                    "register_ref": "40004",
                    "offset": 3,
                    "field": "alarm_code",
                    "data_type": "uint16",
                    "divisor": 1,
                    "value_type": "int",
                    "unit": "",
                },
            ],
        }
        self.raw = RawMessage(
            source_id="MODBUS_01",
            protocol="Modbus-TCP",
            endpoint="modbus://127.0.0.1:15020/unit/1/holding-registers?address=0&count=4",
            received_at=datetime(2026, 12, 10, 0, 0, tzinfo=timezone.utc),
            payload=bytes.fromhex("09 71 01 1d 02 5c 00 00"),
            metadata={
                "host": "127.0.0.1",
                "port": 15020,
                "unit_id": 1,
                "function_code": 3,
                "start_address": 0,
                "register_count": 4,
                "raw_registers": [2417, 285, 604, 0],
            },
        )

    def test_normal_values_and_types(self):
        record, = parse_modbus_tcp(self.raw, config=self.config)
        self.assertEqual(
            record.data,
            {
                "equipment_id": "E-MOVE",
                "equipment_name": "Robot_01",
                "current_a": 2.417,
                "temperature_c": 28.5,
                "load_percent": 60.4,
                "alarm_code": 0,
            },
        )
        for field in ("current_a", "temperature_c", "load_percent"):
            with self.subTest(field=field):
                self.assertIs(type(record.data[field]), float)
        self.assertIs(type(record.data["alarm_code"]), int)

    def test_overload_values(self):
        registers = [4421, 886, 1105, 1]
        raw = replace(
            self.raw,
            payload=struct.pack(">4H", *registers),
            metadata={**self.raw.metadata, "raw_registers": registers},
        )
        record, = parse_modbus_tcp(raw, config=self.config)
        self.assertEqual(record.data["current_a"], 4.421)
        self.assertEqual(record.data["temperature_c"], 88.6)
        self.assertEqual(record.data["load_percent"], 110.5)
        self.assertEqual(record.data["alarm_code"], 1)
        self.assertIs(type(record.data["alarm_code"]), int)

    def test_second_equipment_identity_is_driven_by_config(self):
        config = {
            **self.config,
            "source_id": "MODBUS_TEST_02",
            "equipment_id": "E-TEST-02",
            "equipment_name": "Robot_02",
            "host": "::1",
            "port": 15021,
            "unit_id": 2,
            "start_address": 7,
        }
        raw = replace(
            self.raw,
            source_id="MODBUS_TEST_02",
            endpoint="modbus://[::1]:15021/unit/2/holding-registers?address=7&count=4",
            metadata={
                **self.raw.metadata,
                "host": "::1",
                "port": 15021,
                "unit_id": 2,
                "start_address": 7,
            },
        )
        record, = parse_modbus_tcp(raw, config=config)
        self.assertEqual(record.data["equipment_id"], "E-TEST-02")
        self.assertEqual(record.data["equipment_name"], "Robot_02")

        # 第一台设备的消息不能用第二台设备的配置解释。
        with self.assertRaisesRegex(ValueError, "source_id"):
            parse_modbus_tcp(self.raw, config=config)
        with self.assertRaisesRegex(ValueError, "endpoint"):
            parse_modbus_tcp(replace(self.raw, source_id=raw.source_id), config=config)

    def test_rejects_wrong_message_identity(self):
        for field, value in {
            "protocol": "HTTP",
            "source_id": "OTHER_SOURCE",
            "endpoint": self.raw.endpoint.replace("/unit/1/", "/unit/2/"),
        }.items():
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                parse_modbus_tcp(replace(self.raw, **{field: value}), config=self.config)

    def test_rejects_missing_communication_metadata(self):
        fields = ("host", "port", "unit_id", "function_code", "start_address", "register_count")
        for field in fields:
            metadata = self.raw.metadata.copy()
            del metadata[field]
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                parse_modbus_tcp(replace(self.raw, metadata=metadata), config=self.config)

    def test_rejects_mismatched_or_wrongly_typed_communication_metadata(self):
        cases = (
            ("host", "127.0.0.2"),
            ("port", 15021),
            ("port", 15020.0),
            ("unit_id", 2),
            ("unit_id", True),
            ("function_code", 4),
            ("function_code", 3.0),
            ("start_address", 1),
            ("start_address", False),
            ("register_count", 5),
            ("register_count", 4.0),
        )
        for field, value in cases:
            metadata = {**self.raw.metadata, field: value}
            with self.subTest(field=field, value=value), self.assertRaisesRegex(ValueError, field):
                parse_modbus_tcp(replace(self.raw, metadata=metadata), config=self.config)

    def test_rejects_non_dict_metadata(self):
        with self.assertRaisesRegex(ValueError, "metadata"):
            parse_modbus_tcp(replace(self.raw, metadata=None), config=self.config)

    def test_rejects_non_bytes_payload(self):
        for payload in ("0971011d025c0000", bytearray(self.raw.payload)):
            with self.subTest(payload_type=type(payload)), self.assertRaisesRegex(TypeError, "payload"):
                parse_modbus_tcp(replace(self.raw, payload=payload), config=self.config)

    def test_rejects_wrong_payload_length(self):
        for payload in (self.raw.payload[:-1], self.raw.payload + b"\x00\x00"):
            with self.subTest(length=len(payload)), self.assertRaisesRegex(ValueError, "payload"):
                parse_modbus_tcp(replace(self.raw, payload=payload), config=self.config)

    def test_rejects_invalid_raw_registers(self):
        cases = (
            (2417, 285, 604, 0),
            [2417, 285, 604],
            [2417, 285, 604, 0, 0],
            [2417, 285, 604, False],
            [2417.0, 285, 604, 0],
            [2417, 285, 604, -1],
            [65536, 285, 604, 0],
            [2418, 285, 604, 0],
        )
        for registers in cases:
            metadata = {**self.raw.metadata, "raw_registers": registers}
            with self.subTest(registers=registers), self.assertRaisesRegex(ValueError, "raw_registers"):
                parse_modbus_tcp(replace(self.raw, metadata=metadata), config=self.config)

        metadata = self.raw.metadata.copy()
        del metadata["raw_registers"]
        with self.assertRaisesRegex(ValueError, "raw_registers"):
            parse_modbus_tcp(replace(self.raw, metadata=metadata), config=self.config)

    def test_uses_offset_when_register_config_is_reordered(self):
        config = {**self.config, "registers": list(reversed(self.config["registers"]))}
        record, = parse_modbus_tcp(self.raw, config=config)
        expected, = parse_modbus_tcp(self.raw, config=self.config)
        self.assertEqual(record.data, expected.data)

    def test_rejects_unsupported_endpoint_settings(self):
        for field, value in (("byte_order", "little"), ("function_code", 4), ("function_code", 3.0)):
            with self.subTest(field=field, value=value), self.assertRaisesRegex(ValueError, field):
                parse_modbus_tcp(self.raw, config={**self.config, field: value})

    def test_rejects_unsupported_register_types(self):
        for field, value in (("data_type", "int16"), ("value_type", "decimal")):
            config = deepcopy(self.config)
            config["registers"][0][field] = value
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                parse_modbus_tcp(self.raw, config=config)

    def test_positive_integer_divisor_scales_float_value(self):
        config = deepcopy(self.config)
        for divisor, expected in ((1, 2417.0), (2, 1208.5), (1000, 2.417)):
            config["registers"][0]["divisor"] = divisor
            with self.subTest(divisor=divisor):
                record, = parse_modbus_tcp(self.raw, config=config)
                self.assertEqual(record.data["current_a"], expected)
                self.assertIs(type(record.data["current_a"]), float)

    def test_rejects_invalid_conversion_rules(self):
        for divisor in (
            0, -1, False, True, "10", 1.0, 0.5,
            float("inf"), float("-inf"), float("nan"), 5e-324,
        ):
            config = deepcopy(self.config)
            config["registers"][0]["divisor"] = divisor
            with self.subTest(divisor=divisor), self.assertRaisesRegex(ValueError, "divisor"):
                parse_modbus_tcp(self.raw, config=config)

        config = deepcopy(self.config)
        config["registers"][3]["divisor"] = 2
        with self.assertRaisesRegex(ValueError, "divisor"):
            parse_modbus_tcp(self.raw, config=config)

    def test_rejects_invalid_offsets(self):
        for offset in (-1, 4, True, 1.0):
            config = deepcopy(self.config)
            config["registers"][0]["offset"] = offset
            with self.subTest(offset=offset), self.assertRaisesRegex(ValueError, "offset"):
                parse_modbus_tcp(self.raw, config=config)

    def test_rejects_fields_that_overwrite_device_identity_or_another_register(self):
        for field in ("equipment_id", "equipment_name", "current_a"):
            config = deepcopy(self.config)
            config["registers"][1]["field"] = field
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "field"):
                parse_modbus_tcp(self.raw, config=config)

    def test_input_message_and_config_are_preserved(self):
        original_raw = deepcopy(self.raw)
        original_config = deepcopy(self.config)
        record, = parse_modbus_tcp(self.raw, config=self.config)

        self.assertEqual(self.raw, original_raw)
        self.assertEqual(self.config, original_config)
        self.assertIsNot(record.metadata, self.raw.metadata)
        self.assertIsNot(record.metadata["raw_registers"], self.raw.metadata["raw_registers"])

    def test_parsed_record_contract_when_config_is_bound_with_partial(self):
        # 用 Pipeline 现有的调用形式，只传入一个 RawMessage。
        parser = partial(parse_modbus_tcp, config=self.config)
        records = parser(self.raw)
        self.assertIsInstance(records, list)
        record, = records
        self.assertIsInstance(record, ParsedRecord)
        self.assertEqual(record.source_id, self.raw.source_id)
        self.assertEqual(record.protocol, self.raw.protocol)
        self.assertEqual(record.endpoint, self.raw.endpoint)
        self.assertEqual(record.received_at, self.raw.received_at)
        self.assertEqual(record.record_type, "equipment")
        self.assertEqual(
            record.metadata,
            {**self.raw.metadata, "source_doc": self.config["source_doc"]},
        )


if __name__ == "__main__":
    unittest.main()
