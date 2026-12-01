
import unittest
from datetime import datetime, timezone
from uuid import uuid4

from data_connector.models import InternalMessage
from data_connector.validator import validate


# 创建通用测试消息
# 不绑定 ERP、MES 或任何具体协议
def make_message(**overrides):

    # 每次调用都创建独立的测试数据
    message_data = {
        "message_id": str(uuid4()),

        # 通用数据来源信息
        "source_id": "TEST_SOURCE",
        "protocol": "TEST_PROTOCOL",
        "endpoint": "test://endpoint",

        # 接收时间：必须包含时区
        "received_at": datetime(
            2026, 11, 30, 13, 0,
            tzinfo=timezone.utc
        ),

        # 原始业务数据
        "raw_data": {
            "sample_field": "sample_value"
        },

        # 默认允许没有业务对象提示
        "object_hint": {},

        # 业务上下文和附加元数据
        "context": {},
        "metadata": {},

        # 默认没有源系统时间
        "source_timestamp": None,
        "source_time_field": None,

        # 当前数据契约版本
        "schema_version": "1.0"
    }

    # 允许测试单独修改指定字段
    message_data.update(overrides)

    # 将字典转换为 InternalMessage 对象
    return InternalMessage(**message_data)


class TestValidator(unittest.TestCase):

    # ==============================
    # 一、通用消息测试
    # ==============================

    # 1. 通用消息应当通过
    # 这里不依赖 ERP、MES 或具体协议
    def test_valid_generic_message(self):
        message = make_message()

        self.assertIsNone(validate(message))

    # 2. 完整的 object_hint 应当通过
    def test_complete_object_hint(self):
        message = make_message(
            object_hint={
                "object_type": "Equipment",
                "object_id": str(uuid4())
            }
        )

        self.assertIsNone(validate(message))

    # ==============================
    # 二、ERP 和 MES 业务消息测试
    # ==============================

    # 3. ERP 订单消息
    def test_erp_order_message(self):

        order_id = f"ORD-TEST-{uuid4().hex}"
        created_at = datetime(
            2026, 11, 30, 12, 0,
            tzinfo=timezone.utc
        )

        message = make_message(
            source_id="ERP",
            protocol="HTTP",
            endpoint="http://127.0.0.1:8001/orders",

            raw_data={
                "order_id": order_id,
                "created_at": created_at.isoformat()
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
            },

            source_timestamp=created_at,
            source_time_field="created_at"
        )

        self.assertIsNone(validate(message))

    # 4. MES 工单消息
    def test_mes_work_order_message(self):

        order_id = f"ORD-TEST-{uuid4().hex}"
        work_order_id = f"WO-TEST-{uuid4().hex}"

        created_at = datetime(
            2026, 11, 30, 12, 0,
            tzinfo=timezone.utc
        )

        message = make_message(
            source_id="MES",
            protocol="HTTP",
            endpoint="http://127.0.0.1:8001/mes/work-orders",

            raw_data={
                "order_id": order_id,
                "work_order_id": work_order_id,
                "created_at": created_at.isoformat()
            },

            object_hint={
                "object_type": "WorkOrder",
                "object_id": work_order_id
            },

            context={
                "order_id": order_id,
                "work_order_id": work_order_id
            },

            metadata={
                "record_type": "work_order"
            },

            source_timestamp=created_at,
            source_time_field="created_at"
        )

        self.assertIsNone(validate(message))

    # ==============================
    # 三、消息身份字段测试
    # ==============================

    # 5. 四个身份字段都必须为非空字符串
    def test_identity_fields_must_be_non_empty_strings(self):

        identity_fields = (
            "message_id",
            "source_id",
            "protocol",
            "endpoint"
        )

        invalid_values = (
            "",
            "   ",
            None,
            123
        )

        for field_name in identity_fields:

            for invalid_value in invalid_values:

                with self.subTest(
                    field=field_name,
                    value=invalid_value
                ):

                    message = make_message(
                        **{field_name: invalid_value}
                    )

                    with self.assertRaises(ValueError):
                        validate(message)

    # 6. 输入必须为 InternalMessage 对象
    def test_invalid_input_type(self):

        with self.assertRaises(TypeError):
            validate({"message_id": "invalid"})

    # ==============================
    # 四、object_hint 测试
    # ==============================

    # 7. 空 object_hint 应当允许通过
    def test_empty_object_hint(self):

        message = make_message(
            object_hint={}
        )

        self.assertIsNone(validate(message))

    # 8. object_hint 缺少必要字段时应当拒绝
    def test_incomplete_object_hint(self):

        invalid_hints = [
            {"object_type": "Order"},
            {"object_id": str(uuid4())}
        ]

        for hint in invalid_hints:

            with self.subTest(hint=hint):

                message = make_message(
                    object_hint=hint
                )

                with self.assertRaises(ValueError):
                    validate(message)

    # 9. object_hint 中的字段不能是空值或错误类型
    def test_invalid_object_hint_values(self):

        for key in ("object_type", "object_id"):

            for invalid_value in ("", "   ", None, 123):

                with self.subTest(
                    key=key,
                    value=invalid_value
                ):

                    hint = {
                        "object_type": "Order",
                        "object_id": str(uuid4())
                    }

                    hint[key] = invalid_value

                    message = make_message(
                        object_hint=hint
                    )

                    with self.assertRaises(ValueError):
                        validate(message)

    # ==============================
    # 五、业务数据和字典类型测试
    # ==============================

    # 10. 四个业务字典必须具有正确的数据类型
    def test_dictionary_fields_must_be_dict(self):

        dictionary_fields = (
            "raw_data",
            "object_hint",
            "context",
            "metadata"
        )

        invalid_values = (
            None,
            [],
            "invalid"
        )

        for field_name in dictionary_fields:

            for invalid_value in invalid_values:

                with self.subTest(
                    field=field_name,
                    value=invalid_value
                ):

                    message = make_message(
                        **{field_name: invalid_value}
                    )

                    with self.assertRaises(ValueError):
                        validate(message)

    # 11. raw_data 不允许为空
    def test_empty_raw_data(self):

        message = make_message(
            raw_data={}
        )

        with self.assertRaises(ValueError):
            validate(message)

    # 12. context 和 metadata 允许为空字典
    def test_empty_context_and_metadata(self):

        message = make_message(
            context={},
            metadata={}
        )

        self.assertIsNone(validate(message))

    # ==============================
    # 六、时间信息测试
    # ==============================

    # 13. received_at 必须为 datetime 类型
    def test_received_at_must_be_datetime(self):

        message = make_message(
            received_at="2026-11-30T13:00:00"
        )

        with self.assertRaises(ValueError):
            validate(message)

    # 14. received_at 必须包含时区
    def test_received_at_without_timezone(self):

        message = make_message(
            received_at=datetime(2026, 11, 30, 13, 0)
        )

        with self.assertRaises(ValueError):
            validate(message)

    # 15. source_timestamp 和 source_time_field 可以同时为空
    def test_source_timestamp_can_be_absent(self):

        message = make_message(
            source_timestamp=None,
            source_time_field=None
        )

        self.assertIsNone(validate(message))

    # 16. source_timestamp 必须为 datetime 类型
    def test_source_timestamp_must_be_datetime(self):

        message = make_message(
            source_timestamp="2026-11-30T12:00:00+00:00",
            source_time_field="created_at"
        )

        with self.assertRaises(ValueError):
            validate(message)

    # 17. source_timestamp 必须包含时区
    def test_source_timestamp_without_timezone(self):

        message = make_message(
            source_timestamp=datetime(2026, 11, 30, 12, 0),
            source_time_field="created_at"
        )

        with self.assertRaises(ValueError):
            validate(message)

    # 18. 有源时间但没有字段名称，必须拒绝
    def test_source_timestamp_without_field(self):

        message = make_message(
            source_timestamp=datetime(
                2026, 11, 30, 12, 0,
                tzinfo=timezone.utc
            ),
            source_time_field=None
        )

        with self.assertRaises(ValueError):
            validate(message)

    # 19. 没有源时间却提供字段名称，必须拒绝
    def test_source_field_without_timestamp(self):

        message = make_message(
            source_timestamp=None,
            source_time_field="created_at"
        )

        with self.assertRaises(ValueError):
            validate(message)

    # 20. 源时间字段名称必须为非空字符串
    def test_source_time_field_must_be_non_empty(self):

        for invalid_value in ("", "   ", 123):

            with self.subTest(value=invalid_value):

                message = make_message(
                    source_timestamp=datetime(
                        2026, 11, 30, 12, 0,
                        tzinfo=timezone.utc
                    ),
                    source_time_field=invalid_value
                )

                with self.assertRaises(ValueError):
                    validate(message)

    # ==============================
    # 七、数据契约版本测试
    # ==============================

    # 21. 不支持的消息版本必须拒绝
    def test_unsupported_schema_version(self):

        message = make_message(
            schema_version="2.0"
        )

        with self.assertRaises(ValueError):
            validate(message)


if __name__ == "__main__":
    unittest.main()
