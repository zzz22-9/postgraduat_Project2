import unittest
from datetime import datetime,timezone

from data_connector.models import(
    RawMessage,
    ParsedRecord,
    InternalMessage
    
)


class TestModels(unittest.TestCase):

    def setUp(self):
        self.source = {
            "source_id": "ERP",
            "protocol": "HTTP",
            "endpoint": "http://127.0.0.1：8000/orders",
            "received_at": datetime.now(timezone.utc),
        }
        self.data = {"order_id":"ORD-001"}

    def test_raw_message(self):
        message = RawMessage(
            **self.source, 
            payload=b'{"order_id":"ORD-001"}',
            )

        self.assertEqual(message.protocol, "HTTP")
        self.assertEqual(message.source_id, "ERP")
        self.assertEqual(message.payload, b'{"order_id":"ORD-001"}')
        self.assertEqual(message.metadata, {})

    def test_parsed_record(self):
        record = ParsedRecord(
            **self.source,
            data=self.data,
            record_type="order",
        )

        self.assertEqual(record.data,self.data)
        self.assertEqual(record.record_type,"order")
        self.assertEqual(record.metadata, {})

    def test_internal_message(self):
        message = InternalMessage(
            **self.source,
            message_id="MSG-001",
            raw_data=self.data,      
        ) 
        self.assertEqual(message.message_id, "MSG-001")
        self.assertEqual(message.raw_data, self.data)
        self.assertEqual(message.schema_version, "1.0")
        self.assertIsNone(message.source_timestamp)
        self.assertIsNone(message.source_time_field)

    def test_independent_defaults(self):
         cases = [
            (RawMessage, {"payload": b"{}"}, ["metadata"]),
            (ParsedRecord, {"data": self.data}, ["metadata"]),
            (
                InternalMessage,
                {"message_id": "MSG-001", "raw_data": self.data},
                ["metadata", "context", "object_hint"]
            )
        ]

         for model,fields,attributes in cases:
             first = model(**self.source, **fields)
             second = model(**self.source, **fields)

             for name in attributes:
                getattr(first, name)["test"] = "value"
                self.assertNotIn("test", getattr(second, name), {})

        