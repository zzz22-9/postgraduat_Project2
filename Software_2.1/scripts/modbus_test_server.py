
import asyncio          # 管理异步任务，使 Server 在更新寄存器时仍能处理 Client 请求。
import json
from pathlib import Path        # Python 用于处理文件路径的标准库。
from dataclasses import dataclass

from pymodbus.server import ModbusTcpServer
# 负责监听端口、接收 Client 请求、处理请求并返回响应。

from pymodbus.simulator import DataType, SimData, SimDevice
# DataType：指定寄存器的数据类型。
# SimData：定义寄存器地址及其存储的数据。
# SimDevice：将寄存器组织成一台模拟设备。


# 1. Server 基础配置
HOST = "127.0.0.1"
PORT = 15020
UPDATE_INTERVAL = 1


# 2. 定位仿真数据
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]

# __file__：当前 Python 脚本的文件路径。
# Path(__file__)：将文件路径转换为 Path 对象。
# resolve()：获取完整的绝对路径。
# parents[2]：向上获取第三层父目录。
# scripts -> parents[0]
# Software_2.1 -> parents[1]
# Project 2-task21 -> parents[2]

SIGNAL_DIR = (
    REPOSITORY_ROOT
    / "minimal_factory"
    / "synthetic_signals"
    / "generated_v1"
)


# 3. 设备配置
@dataclass(frozen=True)
class DeviceConfig:
    equipment_id: str
    equipment_name: str
    unit_id: int
    start_address: int
    register_keys: tuple[str, ...]
    normal_path: Path
    overload_path: Path


DEVICE_CONFIGS = [
    DeviceConfig(
        equipment_id="E-MOVE",
        equipment_name="Robot_01",
        unit_id=1,
        start_address=0,
        register_keys=("40001", "40002", "40003", "40004"),
        normal_path=SIGNAL_DIR / "robot_normal.jsonl",
        overload_path=SIGNAL_DIR / "robot_overload.jsonl"
    )
]

# IP 地址和端口用于找到 Server，
# Unit ID 用于指定 Server 所管理的目标设备。
# register_keys 用于指定从 JSONL 文件中提取哪些寄存器，以及提取顺序。
# 后续增加同类设备时，在 DEVICE_CONFIGS 中增加配置即可。


# 4. 读取并校验设备寄存器序列
def load_registers(
    sample_path: Path,
    config: DeviceConfig,
    scenario: str
) -> list[list[int]]:

    records = []

    with sample_path.open("r", encoding="utf-8") as file:

        for line in file:

            sample = json.loads(line)

            # 根据传入的设备配置校验身份和工况。
            if (
                sample["equipment_id"] != config.equipment_id
                or sample["equipment_name"] != config.equipment_name
                or sample["scenario"] != scenario
            ):
                raise ValueError(
                    f"{config.equipment_name}：设备身份或工况不匹配"
                )

            if sample["sample_index"] != len(records):
                raise ValueError("样本顺序不正确")

            if sample["sample_interval_s"] != UPDATE_INTERVAL:
                raise ValueError("样本采样间隔不匹配")

            # 从完整的仿真记录中提取 holding_registers 字段。
            register_map = sample["holding_registers"]

            values = [
                register_map[key]
                for key in config.register_keys
            ]

            # 确保寄存器数据符合 UInt16 取值范围。
            if any(
                type(value) is not int
                or not 0 <= value <= 65535
                for value in values
            ):
                raise ValueError("寄存器数值不合法")

            records.append(values)

    if not records:
        raise ValueError(f"样本文件为空：{sample_path}")

    return records


# "r"：以只读模式打开文件，不修改原始数据。
# for line in file：逐行读取 JSONL 文件。
# json.loads()：将 JSON 字符串转换为 Python 字典。
# with：代码块执行结束后自动关闭文件。


# 5. 记录真实 Modbus 请求和响应
def trace_pdu(sending, pdu):

    direction = "TX" if sending else "RX"

    print(
        f"[{direction}] "
        f"FC={pdu.function_code:02X} "
        f"{pdu}"
    )

    return pdu


# 6. 初始化所有设备并启动 Server
async def main():

    if not DEVICE_CONFIGS:
        raise ValueError("没有配置设备")

    devices = []
    sequences = {}

    for config in DEVICE_CONFIGS:

        # 防止多台设备使用相同的 Unit ID。
        if config.unit_id in sequences:
            raise ValueError(f"Unit ID 重复：{config.unit_id}")

        if not 1 <= config.unit_id <= 247:
            raise ValueError("Unit ID 超出范围")

        if (
            not config.register_keys
            or len(set(config.register_keys)) != len(config.register_keys)
            or not 0 <= config.start_address <= 65535
            or config.start_address + len(config.register_keys) > 65536
        ):
            raise ValueError("寄存器配置不合法")

        normal_records = load_registers(
            config.normal_path,
            config,
            "normal"
        )

        overload_records = load_registers(
            config.overload_path,
            config,
            "overload"
        )

        # 为每台设备建立独立的回放序列。
        sequence = [
            ("normal", index, values)
            for index, values in enumerate(normal_records)
        ] + [
            ("overload", index, values)
            for index, values in enumerate(overload_records)
        ]

        sequences[config.unit_id] = sequence

        # 使用第一条正常工况数据初始化模拟寄存器。
        sim_data = SimData(
            address=config.start_address,
            values=normal_records[0],
            datatype=DataType.UINT16
        )

        device = SimDevice(
            id=config.unit_id,
            simdata=sim_data
        )

        devices.append(device)

    # 创建 Modbus TCP Server，将所有 SimDevice 对象交给 Server 管理。
    # 当 Client 请求指定 Unit ID 时，Server 找到对应设备及寄存器。
    server = ModbusTcpServer(
        context=devices,
        address=(HOST, PORT),
        trace_pdu=trace_pdu
    )

    # SimData：数据定义
    # SimDevice：设备定义
    # ModbusTcpServer：协议通信

    try:
        await server.serve_forever(background=True)

        print("Modbus TCP Server 已启动")
        print(f"监听地址：{HOST}:{PORT}")
        print(f"设备数量：{len(devices)}")
        print(f"寄存器更新周期：{UPDATE_INTERVAL} 秒")

        for config in DEVICE_CONFIGS:

            sequence = sequences[config.unit_id]
            state, sample_index, values = sequence[0]

            print(
                f"{config.equipment_name} | "
                f"Unit ID={config.unit_id} | "
                f"{state} | 样本 {sample_index} | {values}"
            )

        tick = 0

        # 持续更新各台设备的寄存器，与 Client 读取过程相互独立。
        while True:

            await asyncio.sleep(UPDATE_INTERVAL)

            tick += 1

            for config in DEVICE_CONFIGS:

                sequence = sequences[config.unit_id]

                index = tick % len(sequence)

                state, sample_index, values = sequence[index]

                await server.async_setValues(
                    device_id=config.unit_id,
                    func_code=3,
                    address=config.start_address,
                    values=values
                )

                print(
                    f"{config.equipment_name} | "
                    f"Unit ID={config.unit_id} | "
                    f"{state} | 样本 {sample_index} | {values}"
                )

    finally:
        await server.shutdown()
        print("Modbus TCP Server 已关闭")


# 7. 程序入口
if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
