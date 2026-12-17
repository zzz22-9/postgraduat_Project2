
import unittest
from datetime import datetime, timezone
from uuid import UUID

from data_connector.models import ParsedRecord
from data_connector.normalizer import normalize


# 创建 ParsedRecord 测试数据
# 默认使用通用数据源，不绑定 ERP 或 MES
def make_record(
    record_type,
    data,
    source_id="TEST_SOURCE",
    metadata=None
):

    return ParsedRecord(
        source_id=source_id,
        protocol="TEST_PROTOCOL",
        endpoint="test://endpoint",
        received_at=datetime(
            2026, 11, 30, 13, 0,
            tzinfo=timezone.utc
        ),
        data=data,
        record_type=record_type,
        metadata={} if metadata is None else metadata
    )


class TestNormalizer(unittest.TestCase):

    # 1. 测试订单数据标准化
    def test_order_normalization(self):

        order_id = "ORD-TEST-001"

        record = make_record(
            record_type="order",
            source_id="ERP",
            data={
                "order_id": order_id,
                "product_id": "P001",
                "quantity": 2
            }
        )

        message = normalize(record)

        # 检查输出类型
        self.assertEqual(
            type(message).__name__,
            "InternalMessage"
        )

        # 检查业务对象提示
        self.assertEqual(
            message.object_hint,
            {
                "object_type": "Order",
                "object_id": order_id
            }
        )

        # 检查业务上下文
        self.assertEqual(
            message.context,
            {"order_id": order_id}
        )

        # 检查原始业务数据
        self.assertEqual(
            message.raw_data,
            record.data
        )

        # 没有 created_at 时，源时间应为空
        self.assertIsNone(message.source_timestamp)
        self.assertIsNone(message.source_time_field)

        # 检查消息来源信息是否保留
        self.assertEqual(message.source_id, "ERP")
        self.assertEqual(message.protocol, record.protocol)

    # 2. 测试 MES 工单数据标准化
    def test_work_order_normalization(self):

        order_id = "ORD-TEST-002"
        work_order_id = "WO-TEST-002"

        record = make_record(
            record_type="work_order",
            source_id="MES",
            data={
                "order_id": order_id,
                "work_order_id": work_order_id,
                "status": "pending"
            }
        )

        message = normalize(record)

        # 检查对象类型和对象编号
        self.assertEqual(
            message.object_hint,
            {
                "object_type": "WorkOrder",
                "object_id": work_order_id
            }
        )

        # 工单上下文同时保留订单和工单编号
        self.assertEqual(
            message.context,
            {
                "order_id": order_id,
                "work_order_id": work_order_id
            }
        )

        self.assertEqual(message.source_id, "MES")
        self.assertEqual(message.metadata["record_type"], "work_order")

    # 3. 测试业务时间解析
    def test_source_timestamp_parsing(self):

        created_at = "2026-11-30T12:00:00+00:00"

        record = make_record(
            record_type="order",
            data={
                "order_id": "ORD-TEST-003",
                "created_at": created_at
            }
        )

        message = normalize(record)

        # 字符串应转换为 datetime 对象
        self.assertEqual(
            message.source_timestamp,
            datetime(
                2026, 11, 30, 12, 0,
                tzinfo=timezone.utc
            )
        )

        # 保留原始时间字段名称
        self.assertEqual(
            message.source_time_field,
            "created_at"
        )

    # 4. 测试没有时区的业务时间
    def test_naive_source_timestamp_rejected(self):

        record = make_record(
            record_type="order",
            data={
                "order_id": "ORD-TEST-004",
                "created_at": "2026-11-30T12:00:00"
            }
        )

        with self.assertRaises(ValueError):
            normalize(record)

    # 5. 测试不支持的记录类型
    def test_unsupported_record_type(self):

        record = make_record(
            record_type="unknown",
            data={}
        )

        with self.assertRaises(ValueError):
            normalize(record)

    # 6. 测试消息 ID 是否为合法 UUID
    def test_message_id_is_valid_uuid(self):

        record = make_record(
            record_type="order",
            data={"order_id": "ORD-TEST-005"}
        )

        message = normalize(record)

        # 如果不是合法 UUID，这里会抛出 ValueError
        parsed_id = UUID(message.message_id)

        self.assertEqual(
            str(parsed_id),
            message.message_id
        )

    # 7. 测试每条消息是否拥有独立 ID
    def test_message_ids_are_unique(self):

        record = make_record(
            record_type="order",
            data={"order_id": "ORD-TEST-006"}
        )

        first_message = normalize(record)
        second_message = normalize(record)

        self.assertNotEqual(
            first_message.message_id,
            second_message.message_id
        )

    # 8. 测试 metadata 是否独立复制
    def test_metadata_is_independent(self):

        original_metadata = {
            "status_code": 200
        }

        record = make_record(
            record_type="order",
            data={"order_id": "ORD-TEST-007"},
            metadata=original_metadata
        )

        message = normalize(record)

        # Normalizer 应在输出 metadata 中增加 record_type
        self.assertEqual(
            message.metadata["record_type"],
            "order"
        )

        # 修改输出，不应该改变输入
        message.metadata["test"] = "changed"

        self.assertNotIn(
            "test",
            record.metadata
        )

    # 9. 测试 raw_data 是否独立复制
    def test_raw_data_is_independent(self):

        record = make_record(
            record_type="order",
            data={
                "order_id": "ORD-TEST-008",
                "quantity": 2
            }
        )

        message = normalize(record)

        # 修改输出字典
        message.raw_data["quantity"] = 100

        # 不应该改变原始 ParsedRecord
        self.assertEqual(
            record.data["quantity"],
            2
        )

    # 10. 测试 Modbus 设备记录的身份映射和采集信息透传
    def test_equipment_normalization(self):
        record = ParsedRecord(
            source_id="MODBUS_01",
            protocol="Modbus-TCP",
            endpoint="modbus://127.0.0.1:15020/unit/1/holding-registers?address=0&count=4",
            received_at=datetime(2026, 12, 10, 0, 0, tzinfo=timezone.utc),
            data={
                "equipment_id": "E-MOVE",
                "equipment_name": "Robot_01",
                "current_a": 2.417,
                "temperature_c": 28.5,
                "load_percent": 60.4,
                "alarm_code": 0,
            },
            record_type="equipment",
            metadata={
                "raw_registers": [2417, 285, 604, 0],
                "source_doc": "docs/Modbus_TCP_技术审查与实施方案.md#3",
            },
        )

        message = normalize(record)

        self.assertEqual(
            message.object_hint,
            {"object_type": "Equipment", "object_id": "E-MOVE"},
        )
        self.assertEqual(message.raw_data, record.data)
        self.assertEqual(message.context, {})
        self.assertIsNone(message.source_timestamp)
        self.assertIsNone(message.source_time_field)
        self.assertEqual(message.metadata, {**record.metadata, "record_type": "equipment"})
        self.assertEqual(message.source_id, record.source_id)
        self.assertEqual(message.protocol, record.protocol)
        self.assertEqual(message.endpoint, record.endpoint)
        self.assertEqual(message.received_at, record.received_at)
        self.assertEqual(message.schema_version, "1.0")

    # 11. 测试不同设备编号与输入字典保护
    def test_equipment_input_is_preserved(self):
        record = make_record(
            record_type="equipment",
            data={"equipment_id": "E-TEST-02", "current_a": 1.5},
            metadata={"raw_registers": [1500], "source_doc": "test-source"},
        )

        message = normalize(record)

        self.assertEqual(message.object_hint["object_id"], "E-TEST-02")
        message.raw_data["current_a"] = 2.0
        message.metadata["source_doc"] = "changed"

        self.assertEqual(record.data, {"equipment_id": "E-TEST-02", "current_a": 1.5})
        self.assertEqual(record.metadata, {"raw_registers": [1500], "source_doc": "test-source"})

    # 12. 缺少设备编号时应明确报错
    def test_equipment_missing_id_raises_key_error(self):
        record = make_record(record_type="equipment", data={"equipment_name": "Robot_01"})

        with self.assertRaises(KeyError) as error:
            normalize(record)

        self.assertEqual(error.exception.args, ("equipment_id",))


    def test_command_is_not_equipment_state(self):
        data = dict(cmd="START", wo="WO-1", op="OP-2", quantity=1, dataset="FIELD-ASSETS-V1")
        meta = dict(equipment_id="E-ASM", mid=99, qos=1, dup=False, retain=False)
        record = make_record("equipment_command", data, source_id="MES_A", metadata=meta)
        record.protocol = "MQTT"
        record.endpoint = "factory/line1/CNC_01/command"
        msg = normalize(record)
        self.assertEqual(msg.raw_data, data)
        self.assertEqual(msg.source_id, "MES_A")
        self.assertEqual(msg.object_hint, {"object_type": "Equipment", "object_id": "E-ASM"})
        self.assertEqual(msg.context, {"work_order_id": "WO-1", "operation_id": "OP-2"})
        self.assertEqual(msg.received_at, record.received_at)
        self.assertEqual(msg.metadata, dict(meta, record_type="equipment_command"))
        self.assertIsNone(msg.source_timestamp)
        self.assertIsNone(msg.source_time_field)

    def test_command_cannot_infer_equipment_from_source(self):
        record = make_record("equipment_command", {"wo": "WO", "op": "OP"})
        with self.assertRaisesRegex(KeyError, "equipment_id"):
            normalize(record)


if __name__ == "__main__":
    unittest.main()
