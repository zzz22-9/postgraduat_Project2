
import math
import struct
from datetime import datetime, timezone

from pymodbus.client import ModbusTcpClient
from data_connector.models import RawMessage



#定义Transport函数
"""
source_id->数据源标识
host->Server 的 IP 地址
port->Server 的 TCP 端口
unit_id->Modbus 设备编号
start_address->寄存器起始协议地址
count->需要读取的寄存器数量

正确的调用方式:
fetch_modbus_tcp(
    "MODBUS_01",
    "127.0.0.1",
    15020,
    unit_id=1,
    start_address=0,
    count=4
)

"""



def fetch_modbus_tcp(
    source_id: str,
    host: str,
    port: int,
    *,
    unit_id: int,
    start_address: int,
    count: int,
    timeout: float = 5.0
) -> RawMessage:

    # 1. 校验采集配置
    if not isinstance(source_id, str) or not source_id.strip():
        raise ValueError("source_id 必须为非空字符串")

    if not isinstance(host, str) or not host.strip():
        raise ValueError("host 必须为非空字符串")

    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("端口不合法")

    if type(unit_id) is not int or not 1 <= unit_id <= 247:
        raise ValueError("Unit ID 不合法")

    if type(start_address) is not int or not 0 <= start_address <= 65535:
        raise ValueError("寄存器起始地址不合法")

    if type(count) is not int or not 1 <= count <= 125:
        raise ValueError("FC03 寄存器读取数量不合法")

    if start_address + count > 65536:
        raise ValueError("寄存器读取范围超出地址空间")

    if (
        type(timeout) not in (int, float)
        or not math.isfinite(timeout)
        or timeout <= 0
    ):
        raise ValueError("超时时间不合法")

    #这里调用 PyModbus 提供的 ModbusTcpClient 类，实例化一个 Client 对象。
    # 2. 创建 Modbus TCP Client
    client = ModbusTcpClient(
        host=host,
        port=port,
        timeout=timeout,
        retries=0
    )

    try:

        # 3. 建立 TCP 连接
        if not client.connect():
            raise ConnectionError(
                f"无法连接 Modbus Server：{host}:{port}"
            )

        # 4. 发起 FC03 读取请求
        #   FC是function code的缩写，表示读取保持寄存器
        response = client.read_holding_registers(
            address=start_address,
            count=count,
            device_id=unit_id
        )

        # 记录实际响应接收时间，采用带时区的 UTC 时间。
        received_at = datetime.now(timezone.utc)

        # 5. 校验 Modbus 响应
        if response.isError():
            raise RuntimeError(f"Modbus 读取失败：{response}")

        if response.dev_id != unit_id:
            raise ValueError("响应设备编号不匹配")

        if response.function_code != 3:
            raise ValueError("响应功能码不匹配")

        registers = list(response.registers)

        if len(registers) != count:
            raise ValueError("响应寄存器数量不匹配")

        if any(
            type(value) is not int
            or not 0 <= value <= 65535
            for value in registers
        ):
            raise ValueError("响应寄存器数值不合法")

        # 6. 将 UInt16 寄存器重新编码为大端字节数据
        payload = struct.pack(f">{count}H", *registers)



        # 7. 封装统一的 RawMessage
        endpoint_host = f"[{host}]" if ":" in host else host

        return RawMessage(
            source_id=source_id,
            protocol="Modbus-TCP",
            #记录 IP 和端口需要构造一个完整的采集地址。modbus://127.0.0.1:15020/unit/1/holding-registers?address=0&count=4

            endpoint=(
                f"modbus://{endpoint_host}:{port}"
                f"/unit/{unit_id}"
                f"/holding-registers"
                f"?address={start_address}&count={count}"
            ),
            received_at=received_at,
            payload=payload,
            metadata={
                "host": host,
                "port": port,
                "unit_id": unit_id,
                "function_code": 3,
                "start_address": start_address,
                "register_count": count,
                "raw_registers": registers
            }
        )

    # 8. 无论采集成功还是失败，都关闭连接
    finally:
        client.close()
