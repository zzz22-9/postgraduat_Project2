import json
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

from data_connector.modbus_config import load_modbus_config


class TestModbusConfig(unittest.TestCase):
    def setUp(self):
        # 在临时目录构造配置，用非零起始地址验证寄存器编号的计算。
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "modbus.json"
        self.endpoint = {
            "source_id": "TEST_01",
            "host": "127.0.0.1",
            "port": 15020,
            "timeout": 5.0,
            "unit_id": 1,
            "function_code": 3,
            "start_address": 8,
            "count": 2,
            "byte_order": "big",
            "equipment_id": "E-01",
            "equipment_name": "测试设备一",
            "source_doc": "docs/测试来源.md#3",
            "registers": [
                {
                    "register_ref": "40009",
                    "offset": 0,
                    "field": "current_a",
                    "data_type": "uint16",
                    "divisor": 1000,
                    "value_type": "float",
                    "unit": "A",
                },
                {
                    "register_ref": "40010",
                    "offset": 1,
                    "field": "alarm_code",
                    "data_type": "uint16",
                    "divisor": 1,
                    "value_type": "int",
                    "unit": "",
                },
            ],
        }
        self.config = {"schema_version": "1.0", "endpoints": [self.endpoint]}
        self.register = self.endpoint["registers"][0]

    def load_fixture(self):
        self.path.write_text(json.dumps(self.config, ensure_ascii=False), encoding="utf-8")
        return load_modbus_config(self.path)

    def assert_invalid_values(self, target, cases):
        for field, values in cases.items():
            for value in values:
                with self.subTest(field=field, value=value):
                    with patch.dict(target, {field: value}), self.assertRaisesRegex(ValueError, rf"\b{field}\b"):
                        self.load_fixture()

    def test_loads_valid_utf8_config_without_changes(self):
        self.assertEqual(self.load_fixture(), self.config)
        self.assertEqual(load_modbus_config(str(self.path)), self.config)
        self.assertEqual(json.loads(self.path.read_text(encoding="utf-8")), self.config)

    def test_loads_multiple_devices_on_same_host_and_port(self):
        second = deepcopy(self.endpoint)
        second.update(source_id="TEST_02", unit_id=2, equipment_id="E-02", equipment_name="测试设备二")
        self.config["endpoints"].append(second)
        self.assertEqual(self.load_fixture(), self.config)

    def test_loads_multiple_blocks_for_same_equipment(self):
        second = deepcopy(self.endpoint)
        second.update(source_id="TEST_02", start_address=10)
        second["registers"][0]["register_ref"] = "40011"
        second["registers"][1]["register_ref"] = "40012"
        self.config["endpoints"].append(second)
        self.assertEqual(self.load_fixture(), self.config)

    def test_accepts_transport_boundaries_and_unordered_registers(self):
        self.endpoint.update(port=65535, unit_id=247, start_address=65534, timeout=1)
        self.endpoint["registers"][0]["register_ref"] = "105535"
        self.endpoint["registers"][1]["register_ref"] = "105536"
        self.endpoint["registers"].reverse()
        self.assertEqual(self.load_fixture(), self.config)

    def test_rejects_invalid_json_syntax_and_encoding(self):
        self.path.write_text('{"schema_version":', encoding="utf-8")
        with self.assertRaises(json.JSONDecodeError):
            load_modbus_config(self.path)

        self.path.write_bytes(b"\xff")
        with self.assertRaises(UnicodeDecodeError):
            load_modbus_config(self.path)

    def test_rejects_nonstandard_json_constants(self):
        for constant in (float("nan"), float("inf"), float("-inf")):
            with self.subTest(constant=constant):
                with patch.dict(self.endpoint, {"timeout": constant}), self.assertRaisesRegex(ValueError, "JSON"):
                    self.load_fixture()

    def test_rejects_invalid_config_shapes_and_schema_version(self):
        for text in ("null", "[]"):
            with self.subTest(text=text):
                self.path.write_text(text, encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "JSON 对象"):
                    load_modbus_config(self.path)

        self.assert_invalid_values(self.config, {
            "schema_version": ("2.0", 1.0, True, None),
            "endpoints": ([], {}, None, ["not-an-endpoint"]),
        })

    def test_rejects_missing_required_fields_at_all_levels(self):
        for target in (self.config, self.endpoint, self.register):
            for field in tuple(target):
                with self.subTest(field=field), patch.dict(target):
                    del target[field]
                    with self.assertRaisesRegex(ValueError, rf"\b{field}\b.*必填"):
                        self.load_fixture()

    def test_rejects_invalid_required_strings(self):
        self.assert_invalid_values(self.endpoint, {
            field: ("", "  ", 123, None)
            for field in ("source_id", "host", "equipment_id", "equipment_name", "source_doc")
        })

    def test_rejects_duplicate_source_id(self):
        self.config["endpoints"].append({**self.endpoint, "unit_id": 2})
        with self.assertRaisesRegex(ValueError, "source_id 重复"):
            self.load_fixture()

    def test_rejects_duplicate_communication_address(self):
        self.config["endpoints"].append({**self.endpoint, "source_id": "TEST_02"})
        with self.assertRaisesRegex(ValueError, "通信寻址组合重复"):
            self.load_fixture()

    def test_rejects_inconsistent_name_for_same_equipment_id(self):
        self.config["endpoints"].append({
            **self.endpoint, "source_id": "TEST_02", "unit_id": 2, "equipment_name": "另一个名称",
        })
        with self.assertRaisesRegex(ValueError, "equipment_name"):
            self.load_fixture()

    def test_rejects_out_of_range_or_non_integer_communication_parameters(self):
        self.assert_invalid_values(self.endpoint, {
            "port": (0, 65536, True, 15020.0),
            "unit_id": (0, 248, True, 1.0),
            "start_address": (-1, 65536, False, 8.0),
            "count": (0, 126, True, 2.0),
        })
        self.endpoint["start_address"] = 65535
        with self.assertRaisesRegex(ValueError, "start_address.*count"):
            self.load_fixture()

    def test_rejects_invalid_timeout(self):
        self.assert_invalid_values(self.endpoint, {
            "timeout": (0, -0.5, True, "5.0", None, 10**400),
        })
        contents = json.dumps(self.config).replace('"timeout": 5.0', '"timeout": 1e309')
        self.path.write_text(contents, encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "timeout"):
            load_modbus_config(self.path)

    def test_rejects_unsupported_modbus_settings(self):
        self.assert_invalid_values(self.endpoint, {
            "function_code": (4, 3.0, True, "3"),
            "byte_order": ("little", None),
        })
        self.assert_invalid_values(self.register, {"data_type": ("int16", None)})

    def test_rejects_invalid_register_list_and_count(self):
        registers = self.endpoint["registers"]
        self.assert_invalid_values(self.endpoint, {
            "registers": (None, {}, [], registers[:1], [*registers, self.register], [None, registers[1]]),
        })

    def test_rejects_invalid_and_duplicate_offsets(self):
        self.assert_invalid_values(self.register, {"offset": (-1, 2, 0.0, False, "0")})
        self.endpoint["registers"][1]["offset"] = 0
        with self.assertRaisesRegex(ValueError, "offset 重复"):
            self.load_fixture()

    def test_rejects_invalid_register_ref(self):
        self.assert_invalid_values(self.register, {"register_ref": (40009, "40001", "040009")})

    def test_rejects_invalid_reserved_and_duplicate_fields(self):
        self.assert_invalid_values(self.register, {
            "field": ("", "  ", 1, "equipment_id", "equipment_name", "created_at"),
        })
        self.endpoint["registers"][1]["field"] = "current_a"
        with self.assertRaisesRegex(ValueError, "field 重复"):
            self.load_fixture()

    def test_rejects_invalid_divisor_value_type_and_unit(self):
        self.assert_invalid_values(self.register, {
            "divisor": (0, -1, True, False, 1.0, 0.5, "10"),
            "value_type": ("decimal", None),
            "unit": (None, 1),
        })
        self.endpoint["registers"][1]["divisor"] = 2
        with self.assertRaisesRegex(ValueError, "divisor 必须是 1"):
            self.load_fixture()


if __name__ == "__main__":
    unittest.main()
