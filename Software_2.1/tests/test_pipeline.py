
import unittest
from datetime import datetime, timezone
from unittest.mock import Mock, patch, call

from data_connector.models import (
    RawMessage,
    ParsedRecord,
    InternalMessage
)

from data_connector.pipeline import run_pipeline


class TestPipeline(unittest.TestCase):

    # 每项测试开始前，准备统一的测试数据
    def setUp(self):
        self.received_at = datetime(
            2026, 12, 7, 10, 0,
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

        # 构造 Parser 的输出
        self.records = [
            self.make_record("ORDER_001"),
            self.make_record("ORDER_002")
        ]

    # 构造一条 ParsedRecord
    def make_record(self, order_id):
        return ParsedRecord(
            source_id="ERP_01",
            protocol="HTTP",
            endpoint="/orders",
            received_at=self.received_at,
            data={
                "order_id": order_id,
                "quantity": 100
            },
            record_type="order",
            metadata={"status_code": 200}
        )

    # 构造一条 InternalMessage
    def make_message(self, message_id, order_id):
        return InternalMessage(
            message_id=message_id,
            source_id="ERP_01",
            protocol="HTTP",
            endpoint="/orders",
            received_at=self.received_at,
            raw_data={
                "order_id": order_id,
                "quantity": 100
            },
            object_hint={
                "object_type": "Order",
                "object_id": order_id
            },
            context={
                "order_id": order_id
            },
            metadata={
                "record_type": "order"
            }
        )

    # 1. 测试正常批次
    def test_run_pipeline_success(self):

        transport = Mock(return_value=self.raw_message)
        parser = Mock(return_value=self.records)
        sink = Mock()

        expected_messages = [
            self.make_message("MSG_001", "ORDER_001"),
            self.make_message("MSG_002", "ORDER_002")
        ]

        with patch(
            "data_connector.pipeline.normalize",
            side_effect=expected_messages
        ) as mock_normalize:

            with patch(
                "data_connector.pipeline.validate"
            ) as mock_validate:

                result = run_pipeline(
                    transport,
                    parser,
                    sink
                )

        # 检查返回结果
        self.assertEqual(result, expected_messages)
        self.assertEqual(len(result), 2)

        # 检查 Transport 和 Parser
        transport.assert_called_once_with()
        parser.assert_called_once_with(self.raw_message)

        # 检查 Normalizer
        mock_normalize.assert_has_calls([
            call(self.records[0]),
            call(self.records[1])
        ])
        self.assertEqual(mock_normalize.call_count, 2)

        # 检查 Validator
        mock_validate.assert_has_calls([
            call(expected_messages[0]),
            call(expected_messages[1])
        ])
        self.assertEqual(mock_validate.call_count, 2)

        # 检查 Sink 是否只批量调用一次
        sink.assert_called_once_with(expected_messages)

    # 2. 测试空批次
    def test_run_pipeline_empty(self):

        transport = Mock(return_value=self.raw_message)
        parser = Mock(return_value=[])
        sink = Mock()

        with patch(
            "data_connector.pipeline.normalize"
        ) as mock_normalize:

            with patch(
                "data_connector.pipeline.validate"
            ) as mock_validate:

                result = run_pipeline(
                    transport,
                    parser,
                    sink
                )

        # 检查返回空列表
        self.assertEqual(result, [])

        # 检查 Normalizer 和 Validator 未执行
        mock_normalize.assert_not_called()
        mock_validate.assert_not_called()

        # 检查 Transport 和 Parser
        transport.assert_called_once_with()
        parser.assert_called_once_with(self.raw_message)

        # 检查 Sink 接收到空列表
        sink.assert_called_once_with([])

    # 3. 测试 Validator 校验失败
    def test_run_pipeline_validation_failure(self):

        transport = Mock(return_value=self.raw_message)
        parser = Mock(return_value=self.records)
        sink = Mock()

        message_1 = self.make_message(
            "MSG_001", "ORDER_001"
        )

        message_2 = self.make_message(
            "MSG_002", "ORDER_002"
        )

        with patch(
            "data_connector.pipeline.normalize",
            side_effect=[message_1, message_2]
        ) as mock_normalize:

            with patch(
                "data_connector.pipeline.validate",
                side_effect=[
                    None,
                    ValueError("invalid message")
                ]
            ) as mock_validate:

                # 第二条消息校验失败，应当抛出异常
                with self.assertRaisesRegex(
                    ValueError,
                    "invalid message"
                ):
                    run_pipeline(
                        transport,
                        parser,
                        sink
                    )

        # 检查两条消息都经过了标准化
        self.assertEqual(mock_normalize.call_count, 2)

        # 检查两条消息都执行了校验
        self.assertEqual(mock_validate.call_count, 2)

        # 检查 Sink 没有被调用
        sink.assert_not_called()

    # 4. 测试 Parser 异常传播
    def test_run_pipeline_parser_failure(self):

        transport = Mock(return_value=self.raw_message)

        parser = Mock(
            side_effect=RuntimeError("parser failed")
        )

        sink = Mock()

        with patch(
            "data_connector.pipeline.normalize"
        ) as mock_normalize:

            with patch(
                "data_connector.pipeline.validate"
            ) as mock_validate:

                with self.assertRaisesRegex(
                    RuntimeError,
                    "parser failed"
                ):
                    run_pipeline(
                        transport,
                        parser,
                        sink
                    )

        # Parser 失败后，后续模块不应执行
        mock_normalize.assert_not_called()
        mock_validate.assert_not_called()
        sink.assert_not_called()

    # 5. 测试 Sink 异常传播
    def test_run_pipeline_sink_failure(self):

        transport = Mock(return_value=self.raw_message)

        parser = Mock(
            return_value=[self.records[0]]
        )

        message = self.make_message(
            "MSG_001", "ORDER_001"
        )

        sink = Mock(
            side_effect=RuntimeError("sink failed")
        )

        with patch(
            "data_connector.pipeline.normalize",
            return_value=message
        ) as mock_normalize:

            with patch(
                "data_connector.pipeline.validate"
            ) as mock_validate:

                with self.assertRaisesRegex(
                    RuntimeError,
                    "sink failed"
                ):
                    run_pipeline(
                        transport,
                        parser,
                        sink
                    )

        # 检查消息经过标准化和校验
        mock_normalize.assert_called_once_with(
            self.records[0]
        )
        mock_validate.assert_called_once_with(message)

        # 检查 Sink 被调用一次，且异常正常传播
        sink.assert_called_once_with([message])


if __name__ == "__main__":
    unittest.main()
