from dataclasses import dataclass, field  #dataclass用于简化数据类的定义，field用于配置类中字段的行为
from datetime import datetime  #datetime用于描述数据接收时间，后续transport应记录带时区的UTC时间
from typing import Any  #Any用于描述任意类型 方便处理异构数据


@dataclass
class RawMessage:
    """Transport 层输出：未经解析的原始采集消息"""
    source_id: str  # 数据源 ID
    protocol: str  # 传输协议类型（如 HTTP / MQTT / OPC-UA）
    endpoint: str  # 真实网络寻址（如 URL / Topic / NodeId）
    received_at: datetime  # 平台接收时间（UTC）
    payload: Any  # 原始数据内容（如 JSON 字节、字典、列表）
    metadata: dict[str, Any] = field(default_factory=dict)  # 协议附加元信息（如状态码）


@dataclass
class ParsedRecord:
    """Parser 层输出：解码并拆分成单条的独立记录"""
    source_id: str  # 透传：数据源 ID
    protocol: str  # 透传：传输协议类型
    endpoint: str  # 透传：网络寻址
    received_at: datetime  # 透传：平台接收时间
    data: dict[str, Any]  # 解码并拆分后的单条字典数据
    record_type: str | None = None  # 记录类型提示（如 "order" / "work_order"）
    metadata: dict[str, Any] = field(default_factory=dict)  # 透传或补充的元信息


@dataclass
class InternalMessage:
    """Normalizer 层输出：Data Connector 交付给下游的统一内部消息契约"""
    message_id: str  # 唯一标识一条内部消息
    source_id: str  # 数据源 ID
    protocol: str  # 传输协议类型
    endpoint: str  # 网络寻址
    received_at: datetime  # 平台接收时间（UTC）
    raw_data: dict[str, Any]  # 单条业务/设备原始字典数据

    object_hint: dict[str, str] = field(default_factory=dict)  # 主对象提示（如 object_type / object_id）
    context: dict[str, Any] = field(default_factory=dict)  # 关联上下文（如 order_id / work_order_id）
    metadata: dict[str, Any] = field(default_factory=dict)  # 附加元数据

    source_timestamp: datetime | None = None  # 源数据时间
    source_time_field: str | None = None  # 源数据时间对应的原始字段名（如 "created_at"）
    schema_version: str = "1.0"  # 内部消息契约版本