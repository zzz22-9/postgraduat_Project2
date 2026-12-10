import math
import struct

from data_connector.models import ParsedRecord, RawMessage


def parse_modbus_tcp(
    raw_message: RawMessage,
    *,
    config: dict,       #config决定数据来源、寄存器代表物理量、如何转换
) -> list[ParsedRecord]:
    """将一条 FC03 采集消息按设备点表转换成一条设备记录。"""
    # 1. 校验来源和通信寻址，端点格式与 Transport 的输出一致。
    if raw_message.protocol != "Modbus-TCP":
        raise ValueError("protocol 必须为 Modbus-TCP")
    if raw_message.source_id != config["source_id"]:
        raise ValueError("source_id 与设备配置不一致")

    function_code = config["function_code"]
    if type(function_code) is not int or function_code != 3:
        raise ValueError("V1 的 function_code 只支持整数 3（FC03）")
    if config["byte_order"] != "big":
        raise ValueError("V1 的 byte_order 只支持 big")

    host = config["host"]
    port = config["port"]
    unit_id = config["unit_id"]
    start_address = config["start_address"]
    count = config["count"]
    if type(count) is not int or not 1 <= count <= 125:
        raise ValueError("FC03 的 count 必须是 1 到 125 之间的整数")

    endpoint_host = f"[{host}]" if ":" in host else host
    endpoint = (
        f"modbus://{endpoint_host}:{port}/unit/{unit_id}/holding-registers"
        f"?address={start_address}&count={count}"
    )
    if raw_message.endpoint != endpoint:
        raise ValueError("endpoint 与设备配置不一致")

    metadata = raw_message.metadata
    if not isinstance(metadata, dict):
        raise ValueError("metadata 必须是字典")
    if metadata.get("host") != host:
        raise ValueError("metadata.host 缺失或与设备配置不一致")

    expected_parameters = {
        "port": port,
        "unit_id": unit_id,
        "function_code": function_code,
        "start_address": start_address,
        "register_count": count,
    }
    for key, expected in expected_parameters.items():
        actual = metadata.get(key)
        if type(actual) is not int or actual != expected:
            raise ValueError(f"metadata.{key} 缺失、类型错误或与设备配置不一致")

    # 2. 每两个字节解出一个大端 UInt16，以 payload 作为工程量的来源。
    if not isinstance(raw_message.payload, bytes):
        raise TypeError("payload 必须是 bytes")
    if len(raw_message.payload) != count * 2:
        raise ValueError("payload 字节长度与寄存器数量不符")
    registers = struct.unpack(f">{count}H", raw_message.payload)

    # 3. metadata 中的寄存器用于交叉核对，类型通过后再比较数值。
    raw_registers = metadata.get("raw_registers")
    if not isinstance(raw_registers, list) or len(raw_registers) != count:
        raise ValueError("metadata.raw_registers 必须是数量与 count 一致的列表")
    if any(type(value) is not int or not 0 <= value <= 65535 for value in raw_registers):
        raise ValueError("metadata.raw_registers 的元素必须是合法的 UInt16 整数")
    if tuple(raw_registers) != registers:
        raise ValueError("metadata.raw_registers 与 payload 解包结果不一致")

    # 4. 从配置绑定设备身份，并按 offset 读取原始值、换算工程量。
    data = {
        "equipment_id": config["equipment_id"],
        "equipment_name": config["equipment_name"],
    }
    for register in config["registers"]:
        field = register["field"]
        if field in data:
            raise ValueError(f"寄存器 field 重复或与设备身份字段冲突：{field}")
        if register["data_type"] != "uint16":
            raise ValueError(f"{field} 的 data_type 只支持 uint16")

        offset = register["offset"]
        if type(offset) is not int or not 0 <= offset < count:
            raise ValueError(f"{field} 的 offset 超出采集范围或类型错误")
        original_value = registers[offset]

        divisor = register["divisor"]
        if type(divisor) is not int or divisor <= 0:
            raise ValueError(f"{field} 的 divisor 必须是正整数")

        value_type = register["value_type"]
        if value_type == "int":
            if divisor != 1:
                raise ValueError(f"{field} 的 value_type 为 int 时，divisor 必须是 1")
            data[field] = original_value
        elif value_type == "float":
            converted = original_value / divisor
            if not math.isfinite(converted):
                raise ValueError(f"{field} 的 divisor 使换算结果超出浮点范围")
            data[field] = converted
        else:
            raise ValueError(f"{field} 的 value_type 只支持 int 或 float")

    # 5. 透传采集信息，在新的 metadata 中保留寄存器并追加来源文档。
    record = ParsedRecord(
        source_id=raw_message.source_id,
        protocol=raw_message.protocol,
        endpoint=raw_message.endpoint,
        received_at=raw_message.received_at,
        data=data,
        record_type="equipment",
        metadata={
            **metadata,
            "raw_registers": raw_registers.copy(),
            "source_doc": config["source_doc"],
        },
    )
    return [record]
