import json
import sqlite3
import struct
import unittest
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from data_connector import pipeline
from data_connector.models import RawMessage
from data_connector.parser.modbus_tcp import parse_modbus_tcp
from data_connector.runners import modbus_runner
from data_connector.sink.sqlite_sink import SQLiteSink
from data_connector.validator import validate


class TestModbusRunner(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.config_path = Path(directory.name) / "modbus.json"
        self.db_path = Path(directory.name) / "messages.sqlite"

    def write_config(self, *endpoints):
        self.config_path.write_text(
            json.dumps({"schema_version": "1.0", "endpoints": endpoints}),
            encoding="utf-8",
        )

    @staticmethod
    def make_endpoint(index):
        # 用不同的通信地址、设备和点表检出采集块之间的串用。
        start_address = index * 10
        return {
            "source_id": f"modbus-{index}",
            "host": f"device-{index}.example",
            "port": 15020 + index,
            "timeout": index + 0.5,
            "unit_id": index,
            "function_code": 3,
            "start_address": start_address,
            "count": index,
            "byte_order": "big",
            "equipment_id": f"EQ-{index}",
            "equipment_name": f"测试设备 {index}",
            "source_doc": f"测试点表 {index}",
            "registers": [
                {
                    "register_ref": str(40001 + start_address + offset),
                    "offset": offset,
                    "field": f"reading_{index}_{offset}",
                    "data_type": "uint16",
                    "divisor": index + offset,
                    "value_type": "float",
                    "unit": "",
                }
                for offset in range(index)
            ],
        }

    @staticmethod
    def make_raw(endpoint, *registers):
        # 模拟 Transport 已读到的寄存器响应，无需网络连接。
        host, port = endpoint["host"], endpoint["port"]
        unit_id, address = endpoint["unit_id"], endpoint["start_address"]
        return RawMessage(
            source_id=endpoint["source_id"],
            protocol="Modbus-TCP",
            endpoint=(
                f"modbus://{host}:{port}/unit/{unit_id}/holding-registers"
                f"?address={address}&count={endpoint['count']}"
            ),
            received_at=datetime(2026, 12, 10, tzinfo=timezone.utc),
            payload=struct.pack(f">{len(registers)}H", *registers),
            metadata={
                "host": host,
                "port": port,
                "unit_id": unit_id,
                "function_code": endpoint["function_code"],
                "start_address": address,
                "register_count": len(registers),
                "raw_registers": list(registers),
            },
        )

    def test_invalid_later_endpoint_is_rejected_before_any_io(self):
        first, second = self.make_endpoint(1), self.make_endpoint(2)
        second["timeout"] = 0
        self.write_config(first, second)

        with (
            patch.object(modbus_runner, "SQLiteSink") as create_sink,
            patch.object(modbus_runner, "fetch_modbus_tcp") as fetch,
            patch.object(modbus_runner, "run_pipeline") as run_pipeline,
        ):
            with self.assertRaisesRegex(ValueError, r"endpoints\[1\]\.timeout"):
                modbus_runner.run_modbus_once(self.config_path, self.db_path)

        create_sink.assert_not_called()
        fetch.assert_not_called()
        run_pipeline.assert_not_called()
        self.assertFalse(self.db_path.exists())

    def test_single_endpoint_assembles_callbacks_and_closes_sink(self):
        endpoint = self.make_endpoint(1)
        self.write_config(endpoint)
        raw = self.make_raw(endpoint, 18)

        with (
            patch.object(modbus_runner, "fetch_modbus_tcp", return_value=raw) as fetch,
            patch.object(modbus_runner, "parse_modbus_tcp", wraps=parse_modbus_tcp) as parse,
            patch.object(modbus_runner, "SQLiteSink") as create_sink,
            patch.object(modbus_runner, "run_pipeline", wraps=pipeline.run_pipeline) as run,
        ):
            messages = modbus_runner.run_modbus_once(self.config_path, self.db_path)

        create_sink.assert_called_once_with(self.db_path)
        sink = create_sink.return_value
        run.assert_called_once()
        callbacks = run.call_args.kwargs
        self.assertIsInstance(callbacks["transport"], partial)
        self.assertIs(callbacks["transport"].func, fetch)
        self.assertIs(callbacks["sink"], sink.save_batch)
        fetch.assert_called_once_with(
            endpoint["source_id"],
            endpoint["host"],
            endpoint["port"],
            unit_id=endpoint["unit_id"],
            start_address=endpoint["start_address"],
            count=endpoint["count"],
            timeout=endpoint["timeout"],
        )
        parse.assert_called_once_with(raw, config=endpoint)
        self.assertEqual(len(messages), 1)
        self.assertEqual(messages[0].metadata["config_schema_version"], "1.0")
        sink.save_batch.assert_called_once_with(messages)
        sink.close.assert_called_once_with()

    def test_multiple_endpoints_keep_order_and_separate_configs_and_persist(self):
        first, second = self.make_endpoint(1), self.make_endpoint(2)
        self.write_config(first, second)
        samples = [self.make_raw(first, 18), self.make_raw(second, 20, 33)]

        with (
            patch.object(modbus_runner, "fetch_modbus_tcp", side_effect=samples) as fetch,
            patch.object(modbus_runner, "run_pipeline", wraps=pipeline.run_pipeline) as run,
        ):
            messages = modbus_runner.run_modbus_once(self.config_path, self.db_path)

        self.assertEqual(run.call_count, 2)
        self.assertEqual(
            [call.args[0] for call in fetch.call_args_list],
            [first["source_id"], second["source_id"]],
        )
        self.assertEqual(
            [message.source_id for message in messages],
            [first["source_id"], second["source_id"]],
        )
        self.assertEqual(
            [message.raw_data for message in messages],
            [
                {"equipment_id": "EQ-1", "equipment_name": "测试设备 1", "reading_1_0": 18.0},
                {
                    "equipment_id": "EQ-2",
                    "equipment_name": "测试设备 2",
                    "reading_2_0": 10.0,
                    "reading_2_1": 11.0,
                },
            ],
        )
        self.assertEqual(
            [message.metadata["source_doc"] for message in messages],
            [first["source_doc"], second["source_doc"]],
        )
        with closing(sqlite3.connect(self.db_path)) as connection:
            rows = connection.execute(
                "SELECT message_id, metadata, schema_version FROM internal_messages ORDER BY rowid"
            ).fetchall()
        self.assertEqual([row[0] for row in rows], [message.message_id for message in messages])
        self.assertEqual(
            [(json.loads(metadata)["config_schema_version"], version)
             for _, metadata, version in rows],
            [("1.0", "1.0"), ("1.0", "1.0")],
        )

    def test_config_version_reaches_validator_for_every_parsed_record(self):
        endpoint = self.make_endpoint(1)
        raw = self.make_raw(endpoint, 18)
        parsed = parse_modbus_tcp(raw, config=endpoint)[0]
        second_record = replace(
            parsed, metadata={**parsed.metadata, "config_schema_version": "stale"}
        )
        # 只有这个测试替换加载结果，用不同版本值识别硬编码或注入过晚。
        loaded_config = {"schema_version": "test-revision", "endpoints": [endpoint]}
        versions_at_validation = []

        def record_versions_and_validate(message):
            versions_at_validation.append(
                (message.metadata.get("config_schema_version"), message.schema_version)
            )
            validate(message)

        with (
            patch.object(modbus_runner, "load_modbus_config", return_value=loaded_config) as load,
            patch.object(modbus_runner, "fetch_modbus_tcp", return_value=raw),
            patch.object(modbus_runner, "parse_modbus_tcp", return_value=[parsed, second_record]),
            patch.object(pipeline, "validate", side_effect=record_versions_and_validate),
            patch.object(modbus_runner, "SQLiteSink"),
        ):
            messages = modbus_runner.run_modbus_once(self.config_path, self.db_path)

        load.assert_called_once_with(self.config_path)
        self.assertEqual(versions_at_validation, [("test-revision", "1.0")] * 2)
        self.assertEqual(
            [message.metadata["config_schema_version"] for message in messages],
            ["test-revision", "test-revision"],
        )

    def test_transport_parser_and_sink_failures_propagate_and_stop_collection(self):
        first, second, third = [self.make_endpoint(index) for index in (1, 2, 3)]
        self.write_config(first, second, third)
        first_raw = self.make_raw(first, 18)
        second_raw = self.make_raw(second, 20, 33)

        for stage, error in (
            ("transport", ConnectionError("采集失败")),
            ("parser", ValueError("解析失败")),
            ("sink", sqlite3.OperationalError("写入失败")),
        ):
            with self.subTest(stage=stage):
                transport_results = [first_raw, error if stage == "transport" else second_raw]
                parser_effect = parse_modbus_tcp
                if stage == "parser":
                    parser_effect = [parse_modbus_tcp(first_raw, config=first), error]

                with (
                    patch.object(modbus_runner, "fetch_modbus_tcp", side_effect=transport_results) as fetch,
                    patch.object(modbus_runner, "parse_modbus_tcp", side_effect=parser_effect),
                    patch.object(modbus_runner, "run_pipeline", wraps=pipeline.run_pipeline) as run,
                    patch.object(modbus_runner, "SQLiteSink") as create_sink,
                ):
                    sink = create_sink.return_value
                    if stage == "sink":
                        sink.save_batch.side_effect = [None, error]

                    with self.assertRaises(type(error)) as raised:
                        modbus_runner.run_modbus_once(self.config_path, self.db_path)

                self.assertIs(raised.exception, error)
                self.assertEqual(run.call_count, 2)
                self.assertEqual(
                    [call.args[0] for call in fetch.call_args_list],
                    [first["source_id"], second["source_id"]],
                )
                self.assertEqual(sink.save_batch.call_count, 2 if stage == "sink" else 1)
                sink.close.assert_called_once_with()

    def test_later_failure_keeps_previous_commit_and_closes_real_database(self):
        first, second = self.make_endpoint(1), self.make_endpoint(2)
        self.write_config(first, second)
        sink = SQLiteSink(self.db_path)
        self.addCleanup(sink.close)

        with (
            patch.object(modbus_runner, "SQLiteSink", return_value=sink),
            patch.object(
                modbus_runner,
                "fetch_modbus_tcp",
                side_effect=[self.make_raw(first, 18), ConnectionError("第二采集块失败")],
            ),
        ):
            with self.assertRaisesRegex(ConnectionError, "第二采集块失败"):
                modbus_runner.run_modbus_once(self.config_path, self.db_path)

        with self.assertRaisesRegex(sqlite3.ProgrammingError, "closed"):
            sink.connection.execute("SELECT 1")

        with closing(sqlite3.connect(self.db_path)) as connection:
            rows = connection.execute("SELECT source_id FROM internal_messages").fetchall()
        self.assertEqual(rows, [(first["source_id"],)])
