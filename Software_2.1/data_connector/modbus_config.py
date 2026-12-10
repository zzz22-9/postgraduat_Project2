import json
import math
from pathlib import Path


def load_modbus_config(path: str | Path) -> dict:
    """读取 Modbus V1 配置，校验通过后原样返回配置字典。"""
    with Path(path).open(encoding="utf-8") as file:
        config = json.load(file, parse_constant=_reject_json_constant)




#顶层配置结构校验
    _require_fields(config, "配置", ("schema_version", "endpoints"))
    if config["schema_version"] != "1.0":
        raise ValueError('schema_version 必须是字符串 "1.0"')
    endpoints = config["endpoints"]
    if not isinstance(endpoints, list) or not endpoints:
        raise ValueError("endpoints 必须是非空列表")

    # 校验每个采集块，再检查跨采集块的唯一性和设备名称。
    source_ids = set()
    addresses = set()
    equipment_names = {}
    for index, endpoint in enumerate(endpoints):
        location = f"endpoints[{index}]"
        _validate_endpoint(endpoint, location)

        source_id = endpoint["source_id"]
        if source_id in source_ids:
            raise ValueError(f"{location}.source_id 重复：{source_id}")
        source_ids.add(source_id)

        address = (
            endpoint["host"],
            endpoint["port"],
            endpoint["unit_id"],
            endpoint["function_code"],
            endpoint["start_address"],
            endpoint["count"],
        )
        if address in addresses:
            raise ValueError(f"{location} 的通信寻址组合重复：{address}")
        addresses.add(address)

        equipment_id = endpoint["equipment_id"]
        equipment_name = endpoint["equipment_name"]
        if equipment_names.setdefault(equipment_id, equipment_name) != equipment_name:
            raise ValueError(f"{location}.equipment_name 与相同 equipment_id 的名称不一致")

    return config


def _reject_json_constant(token: str) -> None:
    raise ValueError(f"JSON 不允许常量 {token}")


def _require_fields(value: object, location: str, fields: tuple[str, ...]) -> None:
    if not isinstance(value, dict):
        raise ValueError(f"{location} 必须是 JSON 对象")
    for field in fields:
        if field not in value:
            raise ValueError(f"{location}.{field} 是必填字段")


def _validate_endpoint(endpoint: dict, location: str) -> None:
    _require_fields(
        endpoint,
        location,
        (
            "source_id", "host", "port", "timeout", "unit_id", "function_code",
            "start_address", "count", "byte_order", "equipment_id",
            "equipment_name", "source_doc", "registers",
        ),
    )
    for field in ("source_id", "host", "equipment_id", "equipment_name", "source_doc"):
        value = endpoint[field]
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{location}.{field} 必须是非空字符串")

    # 通信参数采用 Transport 的范围。用精确类型检查排除 bool。
    for field, minimum, maximum in (
        ("port", 1, 65535),
        ("unit_id", 1, 247),
        ("start_address", 0, 65535),
        ("count", 1, 125),
    ):
        value = endpoint[field]
        if type(value) is not int or not minimum <= value <= maximum:
            raise ValueError(f"{location}.{field} 必须是 {minimum} 到 {maximum} 范围内的整数")

    start_address = endpoint["start_address"]
    count = endpoint["count"]
    if start_address + count > 65536:
        raise ValueError(f"{location}.start_address + count 超出寄存器地址空间")

    timeout = endpoint["timeout"]
    try:
        valid_timeout = type(timeout) in (int, float) and timeout > 0 and math.isfinite(timeout)
    except OverflowError:
        # 过大的 JSON 整数无法转换为 Transport 使用的浮点超时。
        valid_timeout = False
    if not valid_timeout:
        raise ValueError(f"{location}.timeout 必须是有限正数")

    function_code = endpoint["function_code"]
    if type(function_code) is not int or function_code != 3:
        raise ValueError(f"{location}.function_code 只支持整数 3（FC03）")
    if endpoint["byte_order"] != "big":
        raise ValueError(f"{location}.byte_order 只支持 big")

    _validate_registers(endpoint["registers"], start_address, count, f"{location}.registers")


def _validate_registers(registers: list, start_address: int, count: int, location: str) -> None:
    if not isinstance(registers, list) or len(registers) != count:
        raise ValueError(f"{location} 必须是长度等于 count 的列表")

    # 数量等于 count 且每个 offset 都在范围内且不重复，即完整覆盖读取区间。
    offsets = set()
    fields = {"equipment_id", "equipment_name", "created_at"}
    for index, register in enumerate(registers):
        point = f"{location}[{index}]"
        _require_fields(
            register, point,
            ("register_ref", "offset", "field", "data_type", "divisor", "value_type", "unit"),
        )

        offset = register["offset"]
        if type(offset) is not int or not 0 <= offset < count:
            raise ValueError(f"{point}.offset 必须是 0 到 {count - 1} 范围内的整数")
        if offset in offsets:
            raise ValueError(f"{point}.offset 重复：{offset}")
        offsets.add(offset)

        expected_ref = str(40001 + start_address + offset)
        if register["register_ref"] != expected_ref:
            raise ValueError(f'{point}.register_ref 必须是字符串 "{expected_ref}"')

        field = register["field"]
        if not isinstance(field, str) or not field.strip():
            raise ValueError(f"{point}.field 必须是非空字符串")
        if field in fields:
            raise ValueError(f"{point}.field 重复或使用了保留名称：{field}")
        fields.add(field)

        if register["data_type"] != "uint16":
            raise ValueError(f"{point}.data_type 只支持 uint16")
        divisor = register["divisor"]
        if type(divisor) is not int or divisor <= 0:
            raise ValueError(f"{point}.divisor 必须是正整数")
        value_type = register["value_type"]
        if value_type not in ("int", "float"):
            raise ValueError(f"{point}.value_type 只支持 int 或 float")
        if value_type == "int" and divisor != 1:
            raise ValueError(f"{point}.value_type 为 int 时，divisor 必须是 1")
        if not isinstance(register["unit"], str):
            raise ValueError(f"{point}.unit 必须是字符串")
