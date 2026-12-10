from functools import partial
from pathlib import Path

from data_connector.modbus_config import load_modbus_config
from data_connector.models import InternalMessage, ParsedRecord, RawMessage
from data_connector.parser.modbus_tcp import parse_modbus_tcp
from data_connector.pipeline import run_pipeline
from data_connector.sink.sqlite_sink import SQLiteSink
from data_connector.transport.modbus_tcp import fetch_modbus_tcp


def _parse_with_config_version(
    raw_message: RawMessage,
    *,
    endpoint: dict,
    config_schema_version: str,
) -> list[ParsedRecord]:
    records = parse_modbus_tcp(raw_message, config=endpoint)
    # 在标准化与校验之前保留配置来源，消息契约版本由模型负责。
    for record in records:
        record.metadata["config_schema_version"] = config_schema_version
    return records


def run_modbus_once(
    config_path: str | Path, db_path: str | Path
) -> list[InternalMessage]:
    """按配置顺序采集一轮，将各采集块的消息写入指定数据库并汇总返回。"""
    # 整份配置通过静态校验后，才允许打开数据库或开始采集。
    config = load_modbus_config(config_path)
    config_schema_version = config["schema_version"]
    messages: list[InternalMessage] = []

    sink = SQLiteSink(db_path)
    try:
        for endpoint in config["endpoints"]:
            # 固定当前采集块的通信参数，Pipeline 可以直接调用 transport()。
            transport = partial(
                fetch_modbus_tcp,
                endpoint["source_id"],
                endpoint["host"],
                endpoint["port"],
                unit_id=endpoint["unit_id"],
                start_address=endpoint["start_address"],
                count=endpoint["count"],
                timeout=endpoint["timeout"],
            )
            parser = partial(
                _parse_with_config_version,
                endpoint=endpoint,
                config_schema_version=config_schema_version,
            )

            # 每个采集块独立写入。异常会中止后续采集，并由 finally 关闭数据库。
            messages.extend(
                run_pipeline(transport=transport, parser=parser, sink=sink.save_batch)
            )
    finally:
        sink.close()

    return messages
