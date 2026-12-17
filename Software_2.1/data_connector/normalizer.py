from uuid import uuid4
from datetime import datetime 

from data_connector.models import ParsedRecord,     InternalMessage

#uuid4 生成唯一的消息编号
#datetime 将业务时间字符串转换为时间对象
#ParsedRecord Normalizer的输入数据结构
#InternalMessage 是Normalizer的输出数据结构

#定义函数，parser接受了一个rawmessage，返回了多个ParsedRecord，Normalizer每次只处理一个ParsedRecord，返回一个InternalMessage
def normalize(record:ParsedRecord) -> InternalMessage:
    data = record.data      #data：单条业务记录的原始字典
    record_type = record.record_type    #当前记录的业务类型

    if record_type == "order":
        object_hint = {
            "object_type":"Order",
            "object_id": data["order_id"]
        }

        context = {
            "order_id":data["order_id"]
        }
    elif record_type == "work_order":
        object_hint = {
            "object_type":"WorkOrder",
            "object_id": data["work_order_id"]    
         }

        context = {
            "order_id": data["order_id"],
            "work_order_id": data["work_order_id"]
        }
    elif record_type == "equipment_command":
        # START 指向目标设备，不说明设备已实际运行。
        object_hint = {"object_type": "Equipment", "object_id": record.metadata["equipment_id"]}
        context = {"work_order_id": data["wo"], "operation_id": data["op"]}
    elif record_type == "equipment":
        object_hint = {
            "object_type": "Equipment",
            "object_id": data["equipment_id"]
        }

        context = {}

    else:
        raise ValueError(f"不支持的记录类型：{record_type}")

    #提取原始业务时间
    source_timestamp = None
    source_time_field = None

    if data.get("created_at") is not None:    #查看原始数据是否包含时间
        source_timestamp = datetime.fromisoformat(data["created_at"]) #将时间字符串转换为事件对象
        source_time_field = "created_at"    #记录时间来源

        if source_timestamp.utcoffset() is None:
            raise ValueError("业务时间必须包含时区信息")


        #生成message_id
    
    message_id = str(uuid4())

        #封装InternalMessage
    metadata = record.metadata.copy()
    metadata["record_type"] = record_type
    return InternalMessage(
        message_id=message_id,
        source_id=record.source_id,
        protocol=record.protocol,
        endpoint=record.endpoint,
        received_at=record.received_at,
        raw_data=data.copy(),
        object_hint=object_hint,
        context=context,
        metadata=metadata,
        source_timestamp=source_timestamp,
        source_time_field=source_time_field
    )
