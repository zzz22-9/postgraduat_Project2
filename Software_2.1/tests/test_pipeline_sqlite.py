import json
import sqlite3
import unittest

from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock

from data_connector.models import (
    RawMessage,
    ParsedRecord
)

from data_connector.pipeline import run_pipeline
from data_connector.sink.sqlite_sink import SQLiteSink


class TestPipelineSQLite(unittest.TestCase):
    def setUp(self):
        self.temp_dir = TemporaryDirectory()

        self.db_path = (
            Path(self.temp_dir.name) / "pipeline_test.db"
        )

        self.received_at = datetime(
            2026,12,7,10,0,
            tzinfo=timezone.utc
        )

        # 构造 Transport 的输出
        self.raw_message = RawMessage(
            source_id="ERP_01",
            protocol="HTTP",
            endpoint="/orders",
            received_at=self.received_at,
            payload=b'{"orders":[]}',
            metadata={"status_code": 200}
        )



        #构造parser的输出
        self.records = [
            self.make_record(
                "ORDER_001",
                "2026-12-07T09:30:00+08:00"
            ),
            self.make_record(
                "ORDER_002",
                "2026-12-07T09:35:00+08:00"
            )
        ]


    #每项测试结束后，清理临时目录
    def tearDown(self):
        self.temp_dir.cleanup()


    # 构造一条 ParsedRecord
    def make_record(self, order_id, created_at):
        return ParsedRecord(
            source_id="ERP_01",
            protocol="HTTP",
            endpoint="/orders",
            received_at=self.received_at,
            data={
                "order_id": order_id,
                "quantity": 100,
                "created_at": created_at
            },
            record_type="order",
            metadata={"status_code": 200}
        )

    def test_pipeline_writes_to_sqlite(self):
        #模拟Transport和Parser
        transport = Mock(return_value=self.raw_message)
        parser = Mock(return_value=self.records)

        #创建真实的SQLiteSink
        sink = SQLiteSink(self.db_path)
        #执行PipeLine，并确保数据库连接关闭

        try:
            messages = run_pipeline(
                transport= transport,
                parser=parser,
                sink= sink.save_batch
            )
        finally:
            sink.close()




        # 检查 Pipeline 返回结果
        self.assertEqual(len(messages), 2)

        # 检查 Transport 和 Parser 的调用
        transport.assert_called_once_with()
        parser.assert_called_once_with(self.raw_message)

        # 使用独立连接查询数据库
        connection = sqlite3.connect(self.db_path)

        try:
            rows = connection.execute(
                """
                SELECT
                    message_id,
                    source_id,
                    received_at,
                    raw_data,
                    object_hint,
                    context,
                    metadata,
                    source_timestamp,
                    source_time_field
                FROM internal_messages
                ORDER BY source_timestamp ASC
                """
            ).fetchall()

        finally:
            connection.close()

        # 检查数据库实际写入数量
        self.assertEqual(len(rows), 2)



        # 检查 message_id 是否唯一
        message_ids = [row[0] for row in rows]
        self.assertEqual(len(set(message_ids)), 2)

        # 检查数据来源
        self.assertEqual(
            [row[1] for row in rows],
            ["ERP_01", "ERP_01"]
        )

        # 检查 received_at 是否正确保存为 UTC
        self.assertEqual(
            [row[2] for row in rows],
            [
                "2026-12-07T10:00:00.000000+00:00",
                "2026-12-07T10:00:00.000000+00:00"
            ]
        )

        # 检查 raw_data 是否能够反序列化
        raw_data_list = [
            json.loads(row[3])
            for row in rows
        ]

        self.assertEqual(
            [data["order_id"] for data in raw_data_list],
            ["ORDER_001", "ORDER_002"]
        )

        # 检查 object_hint
        object_hints = [
            json.loads(row[4])
            for row in rows
        ]

        self.assertEqual(
            object_hints,
            [
                {
                    "object_type": "Order",
                    "object_id": "ORDER_001"
                },
                {
                    "object_type": "Order",
                    "object_id": "ORDER_002"
                }
            ]
        )

        # 检查 context
        contexts = [
            json.loads(row[5])
            for row in rows
        ]

        self.assertEqual(
            contexts,
            [
                {"order_id": "ORDER_001"},
                {"order_id": "ORDER_002"}
            ]
        )

        # 检查 metadata
        metadata_list = [
            json.loads(row[6])
            for row in rows
        ]

        self.assertEqual(
            metadata_list,
            [
                {
                    "status_code": 200,
                    "record_type": "order"
                },
                {
                    "status_code": 200,
                    "record_type": "order"
                }
            ]
        )

        # 检查业务时间是否正确转换为 UTC
        self.assertEqual(
            [row[7] for row in rows],
            [
                "2026-12-07T01:30:00.000000+00:00",
                "2026-12-07T01:35:00.000000+00:00"
            ]
        )

        # 检查业务时间来源字段
        self.assertEqual(
            [row[8] for row in rows],
            ["created_at", "created_at"]
        )



    # 2. 测试校验失败时不产生部分写入
    def test_pipeline_validation_failure_does_not_write(self):

        # 构造两条记录
        records = [
            self.make_record(
                "ORDER_001",
                "2026-12-07T09:30:00+08:00"
            ),
            self.make_record(
                "ORDER_002",
                "2026-12-07T09:35:00+08:00"
            )
        ]

        # 故意破坏第二条记录的数据来源
        records[1].source_id = ""

        # 模拟 Transport 和 Parser
        transport = Mock(return_value=self.raw_message)
        parser = Mock(return_value=records)

        # 创建真实 SQLiteSink
        sink = SQLiteSink(self.db_path)

        try:
            # 预期 Validator 抛出异常
            with self.assertRaisesRegex(
                ValueError,
                "source_id"
            ):
                run_pipeline(
                    transport=transport,
                    parser=parser,
                    sink=sink.save_batch
                )

        finally:
            sink.close()

        # 使用独立连接检查数据库
        connection = sqlite3.connect(self.db_path)

        try:
            row_count = connection.execute(
                "SELECT COUNT(*) FROM internal_messages"
            ).fetchone()[0]

        finally:
            connection.close()

        # 验证没有任何数据写入
        self.assertEqual(row_count, 0)


