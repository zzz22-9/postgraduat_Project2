
import json
import sqlite3
import unittest
from datetime import datetime, timezone, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from data_connector.models import InternalMessage
from data_connector.sink.sqlite_sink import SQLiteSink


class TestSQLiteSink(unittest.TestCase):

    # 每项测试开始前，创建独立的临时数据库
    def setUp(self):
        self.temp_dir = TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "test_sink.db"
        self.sink = SQLiteSink(self.db_path)

    # 每项测试结束后，关闭连接并清理临时文件
    def tearDown(self):
        self.sink.connection.close()
        self.temp_dir.cleanup()

    # 构造统一的测试消息
    def make_message(
        self,
        message_id="MSG-TEST-001",
        source_timestamp=None
    ):
        return InternalMessage(
            message_id=message_id,
            source_id="ERP_01",
            protocol="HTTP",
            endpoint="/orders",
            received_at=datetime(
                2026, 12, 3, 9, 0,
                tzinfo=timezone(timedelta(hours=8))
            ),
            raw_data={
                "order_id": "ORDER_001",
                "quantity": 100
            },
            object_hint={
                "object_type": "order",
                "object_id": "ORDER_001"
            },
            context={
                "source": "ERP",
                "work_order_id": "WO_001"
            },
            metadata={
                "test": True
            },
            source_timestamp=source_timestamp,
            source_time_field=(
                "created_at"
                if source_timestamp is not None
                else None
            ),
            schema_version="1.0"
        )

    # 1. 测试数据库初始化和 WAL 模式
    def test_database_initialization(self):

        self.assertTrue(self.db_path.exists())

        journal_mode = self.sink.connection.execute(
            "PRAGMA journal_mode"
        ).fetchone()[0]

        self.assertEqual(journal_mode.lower(), "wal")

        table = self.sink.connection.execute(
            """
            SELECT name
            FROM sqlite_master
            WHERE type = 'table'
            AND name = ?
            """,
            ("internal_messages",)
        ).fetchone()

        self.assertIsNotNone(table)

    # 2. 测试完整消息写入及 12 个字段
    def test_save_and_read_message(self):

        source_timestamp = datetime(
            2026, 12, 3, 8, 30,
            tzinfo=timezone(timedelta(hours=8))
        )

        message = self.make_message(
            source_timestamp=source_timestamp
        )

        self.sink.save(message)

        row = self.sink.connection.execute(
            """
            SELECT
                message_id,
                source_id,
                protocol,
                endpoint,
                received_at,
                raw_data,
                object_hint,
                context,
                metadata,
                source_timestamp,
                source_time_field,
                schema_version
            FROM internal_messages
            WHERE message_id = ?
            """,
            (message.message_id,)
        ).fetchone()

        self.assertIsNotNone(row)
        self.assertEqual(len(row), 12)

        # 检查普通字段
        self.assertEqual(row[0], message.message_id)
        self.assertEqual(row[1], "ERP_01")
        self.assertEqual(row[2], "HTTP")
        self.assertEqual(row[3], "/orders")

        # 检查 UTC 时间转换
        self.assertEqual(
            row[4],
            "2026-12-03T01:00:00.000000+00:00"
        )

        self.assertEqual(
            row[9],
            "2026-12-03T00:30:00.000000+00:00"
        )

        # 检查四个 JSON 字段
        self.assertEqual(json.loads(row[5]), message.raw_data)
        self.assertEqual(json.loads(row[6]), message.object_hint)
        self.assertEqual(json.loads(row[7]), message.context)
        self.assertEqual(json.loads(row[8]), message.metadata)

        # 检查源时间字段和契约版本
        self.assertEqual(row[10], "created_at")
        self.assertEqual(row[11], "1.0")

        # 检查事务已经提交
        self.assertFalse(self.sink.connection.in_transaction)

    # 3. 测试可选时间字段的 SQL NULL
    def test_save_null_timestamps(self):

        message = self.make_message()

        self.sink.save(message)

        row = self.sink.connection.execute(
            """
            SELECT source_timestamp, source_time_field
            FROM internal_messages
            WHERE message_id = ?
            """,
            (message.message_id,)
        ).fetchone()

        self.assertEqual(row, (None, None))

    # 4. 测试重复 message_id 的主键保护和事务回滚
    def test_duplicate_message_id(self):

        message = self.make_message()

        self.sink.save(message)

        with self.assertRaises(sqlite3.IntegrityError):
            self.sink.save(message)

        # 检查失败后事务已经回滚
        self.assertFalse(self.sink.connection.in_transaction)

        # 检查历史记录没有被覆盖或增加
        count = self.sink.connection.execute(
            """
            SELECT COUNT(*)
            FROM internal_messages
            WHERE message_id = ?
            """,
            (message.message_id,)
        ).fetchone()[0]

        self.assertEqual(count, 1)

    # 5. 测试错误输入类型
    def test_reject_invalid_message_type(self):

        with self.assertRaises(TypeError):
            self.sink.save({"message_id": "INVALID"})

        self.assertFalse(self.sink.connection.in_transaction)


    # 6. 测试批量写入三条消息
    def test_save_batch_multiple_messages(self):

        messages = [
            self.make_message("MSG-BATCH-001"),
            self.make_message("MSG-BATCH-002"),
            self.make_message("MSG-BATCH-003"),
        ]

        self.sink.save_batch(messages)

        # 查询数据库中的记录数量
        count = self.sink.connection.execute(
            "SELECT COUNT(*) FROM internal_messages"
        ).fetchone()[0]

        self.assertEqual(count, 3)

        # 检查三条消息都已写入
        rows = self.sink.connection.execute(
            """
            SELECT message_id
            FROM internal_messages
            ORDER BY message_id
            """
        ).fetchall()

        self.assertEqual(
            [row[0] for row in rows],
            [
                "MSG-BATCH-001",
                "MSG-BATCH-002",
                "MSG-BATCH-003",
            ]
        )

        # 检查事务已经提交
        self.assertFalse(self.sink.connection.in_transaction)

    # 7. 测试空批次
    def test_save_batch_empty(self):

        self.sink.save_batch([])

        count = self.sink.connection.execute(
            "SELECT COUNT(*) FROM internal_messages"
        ).fetchone()[0]

        self.assertEqual(count, 0)

        # 空批次不应该开启事务
        self.assertFalse(self.sink.connection.in_transaction)

    # 8. 测试批次中出现重复主键时整体回滚
    def test_save_batch_duplicate_id_rollback(self):

        messages = [
            self.make_message("MSG-BATCH-001"),
            self.make_message("MSG-BATCH-001"),
            self.make_message("MSG-BATCH-003"),
        ]

        with self.assertRaises(sqlite3.IntegrityError):
            self.sink.save_batch(messages)

        # 第一条虽然执行过 INSERT，但整个事务应该回滚
        count = self.sink.connection.execute(
            "SELECT COUNT(*) FROM internal_messages"
        ).fetchone()[0]

        self.assertEqual(count, 0)

        # 检查事务已经回滚
        self.assertFalse(self.sink.connection.in_transaction)

    # 9. 测试批次中出现非法消息

    
    def test_save_batch_invalid_message_rollback(self):

        messages = [
            self.make_message("MSG-BATCH-001"),
            {"message_id": "INVALID"},
        ]

        with self.assertRaises(TypeError):
            self.sink.save_batch(messages)

        # 非法消息在事务开始前就应该被发现
        count = self.sink.connection.execute(
            "SELECT COUNT(*) FROM internal_messages"
        ).fetchone()[0]

        self.assertEqual(count, 0)

        self.assertFalse(self.sink.connection.in_transaction)

if __name__ == "__main__":
    unittest.main()
