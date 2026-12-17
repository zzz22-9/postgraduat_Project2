"""一次只转换一个 DataValue，不合并异步测点。"""
import math

from data_connector.models import ParsedRecord, RawMessage
from data_connector.opcua_config import DEVICE, EQUIPMENT, NODES


def parse_opcua(raw: RawMessage) -> list[ParsedRecord]:
    node = raw.metadata["node_id"]
    dv = raw.payload
    status = dv.StatusCode
    variant = dv.Value
    kind = variant.VariantType.name
    value = variant.Value
    quality = "Good" if status.is_good() else "Bad" if status.is_bad() else "Uncertain"
    metadata = dict(raw.metadata, data_type=kind, expected_type=NODES[node],
                    quality=quality, status_code=status.value, status_name=status.name,
                    source_timestamp=dv.SourceTimestamp.isoformat() if dv.SourceTimestamp else None,
                    server_timestamp=dv.ServerTimestamp.isoformat() if dv.ServerTimestamp else None)
    data = {"equipment_id": EQUIPMENT, "equipment_name": DEVICE}
    if quality == "Good":
        if kind != NODES[node] or variant.is_array:
            raise ValueError(f"{node} 类型错误 {kind}")
        if kind == "Float":
            if type(value) is not float or not math.isfinite(value):
                raise ValueError(f"{node} 非有限浮点值")
        elif type(value) is not int or not 0 <= value <= 65535:
            raise ValueError(f"{node} 越界")
        data[node.rsplit(".", 1)[1]] = value
    else:
        # 非 Good 只做质量记录，保留服务端实际返回的诊断值（可能是 Null）。
        metadata["diagnostic_value"] = repr(value) if isinstance(value, float) and not math.isfinite(value) else value
    return [ParsedRecord(raw.source_id, raw.protocol, raw.endpoint, raw.received_at,
                         data, "equipment", metadata)]
