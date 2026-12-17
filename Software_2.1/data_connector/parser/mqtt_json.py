"""解析单条 MES 设备命令。连接和订阅由 MQTT Transport 完成。"""
import json

from data_connector.models import ParsedRecord, RawMessage


def unique_object(pairs: list[tuple]) -> dict:
    """防止 JSON 重复键静默覆盖命令字段或配置中的主题映射。"""
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("MQTT JSON 含重复键")
    return result


def parse_mqtt_json(message: RawMessage, *, config: dict) -> list[ParsedRecord]:
    """只接受 五个应用字段，设备归属由已校验的订阅表决定。"""
    if message.protocol != "MQTT" or message.source_id != config["source_id"]:
        raise ValueError("MQTT 协议或数据源与配置不符")
    topic = message.endpoint
    if topic not in config["equipment_by_topic"]:
        raise ValueError(f"未知 MQTT Topic: {topic}")
    if not isinstance(message.payload, bytes):
        raise TypeError("MQTT payload 必须是 bytes")
    data = json.loads(message.payload.decode("utf-8"), object_pairs_hook=unique_object)
    if not isinstance(data, dict):
        raise ValueError("MQTT 命令必须是 JSON 对象")
    if set(data) != {"cmd", "wo", "op", "quantity", "dataset"}:
        raise ValueError("MQTT 命令字段必须恰为 cmd、wo、op、quantity、dataset")
    for key in ("cmd", "wo", "op", "dataset"):
        if not isinstance(data[key], str) or not data[key].strip():
            raise ValueError(f"{key} 必须为非空字符串")
        data[key].encode("utf-8")  # 拒绝转义产生的孤立代理码点，SQLite TEXT 无法保存。
    if type(data["quantity"]) is not int or data["quantity"] <= 0:
        raise ValueError("quantity 必须为正整数")

    meta = message.metadata
    if not isinstance(meta, dict) or meta.get("topic") != topic:
        raise ValueError("MQTT endpoint 与 metadata.topic 不一致")
    if meta.get("payload_bytes_hex") != message.payload.hex():
        raise ValueError("原始 payload 与十六进制证据不一致")
    if type(meta.get("qos")) is not int or meta["qos"] != config["qos"]:
        raise ValueError("实收 QoS 与配置不符")
    if type(meta.get("mid")) is not int or not 1 <= meta["mid"] <= 65535:
        raise ValueError("MQTT packet ID 非法")
    if any(type(meta.get(k)) is not bool for k in ("retain", "dup")):
        raise ValueError("retain 和 dup 必须是布尔值")

    if "stats" in meta:
        raise ValueError("运行汇总不属于单条 MQTT 消息")
    for name, kind in (("host", str), ("port", int)):
        if name in meta and type(meta[name]) is not kind:
            raise ValueError(f"通信元数据类型错误：{name}")

    # 只保留通信证据；不相信载荷或上游附带的设备编号、仿真信封。
    metadata = {k: meta[k] for k in ("topic", "qos", "retain", "dup", "mid",
                "host", "port", "payload_bytes_hex") if k in meta}
    metadata.update(equipment_id=config["equipment_by_topic"][topic],
                    config_schema_version=config["schema_version"])
    json.dumps(metadata, ensure_ascii=False, allow_nan=False).encode("utf-8")
    return [ParsedRecord(source_id=message.source_id, protocol=message.protocol,
                         endpoint=topic, received_at=message.received_at, data=data,
                         record_type="equipment_command", metadata=metadata)]
