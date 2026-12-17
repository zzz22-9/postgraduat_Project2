"""本机 CNC 测试站。命名空间 URI 由夹具定义，P1 只提供索引。"""
from dataclasses import dataclass

URI = "urn:task21:cnc"
DEVICE = "CNC_01"
EQUIPMENT = "E-ASM"
NODES = {
    f"ns=2;s=Channel1.{DEVICE}.{name}": kind
    for name, kind in (
        ("SpindleCurrent", "Float"),
        ("MotorTemperature", "Float"),
        ("SpindleLoad", "Float"),
        ("AlarmCode", "UInt16"),
    )
}


@dataclass(frozen=True)
class Station:
    port: int = 4840
    publishing_ms: int = 1000
    capacity: int = 256

    def __post_init__(self):
        if not 1 <= self.port <= 65535 or self.publishing_ms <= 0 or self.capacity <= 0:
            raise ValueError("端口、发布周期或队列容量无效")

    @property
    def url(self):
        return f"opc.tcp://127.0.0.1:{self.port}/cnc/"
