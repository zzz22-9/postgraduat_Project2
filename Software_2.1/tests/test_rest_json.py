import unittest
import json
from datetime import datetime, timezone

from data_connector.models import RawMessage, ParsedRecord
from data_connector.parser.rest_json import parse_rest_json


class TestRestJson(unittest.TestCase):

    def setUp(self):
        self.message = RawMessage(
            source_id="ERP",
            protocol="HTTP",
            endpoint="http://127.0.0.1:8001/orders",
            received_at=datetime.now(timezone.utc),
            payload=b'[{"order_id":"ORD-001"},{"order_id":"ORD-002"}]',
            metadata={
                "status_code": 200,
                "content_type": "application/json"
            }
        )

    # 测试1：正常解析与拆分
    def test_success(self):
        records = parse_rest_json(
            self.message,
            record_type="order"
        )

        self.assertEqual(len(records), 2)

        for record in records:
            self.assertIsInstance(record, ParsedRecord)
            self.assertEqual(record.source_id, self.message.source_id)
            self.assertEqual(record.protocol, self.message.protocol)
            self.assertEqual(record.endpoint, self.message.endpoint)
            self.assertEqual(record.received_at, self.message.received_at)
            self.assertEqual(record.record_type, "order")
            self.assertEqual(record.metadata, self.message.metadata)

        self.assertEqual(records[0].data, {"order_id": "ORD-001"})
        self.assertEqual(records[1].data, {"order_id": "ORD-002"})

    # 测试2：元数据外层字典相互独立
    def test_independent_metadata(self):
        records = parse_rest_json(
            self.message,
            record_type="order"
        )

        records[0].metadata["status_code"] = 500

        self.assertEqual(records[1].metadata["status_code"], 200)
        self.assertEqual(self.message.metadata["status_code"], 200)

    # 测试3：空列表
    def test_empty_list(self):
        self.message.payload = b'[]'

        records = parse_rest_json(
            self.message,
            record_type="order"
        )

        self.assertEqual(records, [])

    # 测试4：错误的payload类型
    def test_invalid_payload_type(self):
        self.message.payload = {"order_id": "ORD-001"}

        with self.assertRaises(TypeError):
            parse_rest_json(self.message, record_type="order")

    # 测试5：非法JSON
    def test_invalid_json(self):
        self.message.payload = b'[{"order_id":}]'

        with self.assertRaises(json.JSONDecodeError):
            parse_rest_json(self.message, record_type="order")

    # 测试6：解析结果不是列表
    def test_non_list(self):
        self.message.payload = b'{"order_id":"ORD-001"}'

        with self.assertRaises(ValueError):
            parse_rest_json(self.message, record_type="order")

    # 测试7：列表中存在非字典元素
    def test_non_dict_item(self):
        self.message.payload = b'[{"order_id":"ORD-001"}, 123]'

        with self.assertRaises(ValueError):
            parse_rest_json(self.message, record_type="order")


if __name__ == "__main__":
    unittest.main()