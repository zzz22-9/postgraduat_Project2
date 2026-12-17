"""MQTT 持续采集入口。SQLite 连接始终属于消费线程。"""
import argparse
import json
import logging
import signal
import sqlite3
from contextlib import closing
from functools import partial
from pathlib import Path
from queue import Empty
from threading import Event, TIMEOUT_MAX

from data_connector.parser.mqtt_json import parse_mqtt_json, unique_object
from data_connector.pipeline import run_pipeline
from data_connector.sink.sqlite_sink import SQLiteSink
from data_connector.transport.mqtt import MQTTSubscriber

log = logging.getLogger(__name__)


def load_mqtt_config(path: str | Path) -> dict:
    """V2 以配置的精确主题表作为订阅和目标身份的共同来源。"""
    with Path(path).open(encoding="utf-8") as stream:
        cfg = json.load(stream, object_pairs_hook=unique_object)
    keys = {"schema_version", "source_id", "host", "port", "qos", "timeouts",
            "keepalive", "reconnect_min", "reconnect_max", "queue_size", "accept_retained", "equipment_by_topic"}
    if not isinstance(cfg, dict) or set(cfg) != keys or cfg["schema_version"] != "2.0":
        raise ValueError("MQTT V2 配置字段或版本错误")
    for key in ("source_id", "host"):
        if not isinstance(cfg[key], str) or not cfg[key].strip():
            raise ValueError(f"{key} 必须为非空字符串")
    if type(cfg["port"]) is not int or not 1 <= cfg["port"] <= 65535:
        raise ValueError("端口非法")
    if type(cfg["qos"]) is not int or cfg["qos"] != 1:
        raise ValueError("当前 MQTT Transport 只支持 QoS 1")
    if type(cfg["queue_size"]) is not int or cfg["queue_size"] < 1:
        raise ValueError("队列容量必须为正整数")
    if type(cfg["accept_retained"]) is not bool:
        raise ValueError("accept_retained 必须为布尔值")
    for key in ("keepalive", "reconnect_min", "reconnect_max"):
        if type(cfg[key]) is not int or not 1 <= cfg[key] <= 65535:
            raise ValueError(f"{key} 必须为 1..65535 秒")
    if cfg["reconnect_min"] > cfg["reconnect_max"]:
        raise ValueError("重连间隔下限不能超过上限")
    times = cfg["timeouts"]
    if not isinstance(times, dict) or set(times) != {"tcp", "suback"}:
        raise ValueError("必须配置TCP 和 SUBACK的超时")
    if any(type(t) not in (float, int) or not 0 < t <= TIMEOUT_MAX for t in times.values()):
        raise ValueError("各阶段超时必须为有限且可等待的正数")

    mapping = cfg["equipment_by_topic"]
    if not isinstance(mapping, dict) or not mapping:
        raise ValueError("设备订阅表不能为空")
    for topic, equipment in mapping.items():
        if (not topic.strip() or any(c in topic for c in "+#\0")
                or len(topic.encode("utf-8")) > 65535):
            raise ValueError("必须配置有效、精确的 Topic")
        if not isinstance(equipment, str) or not equipment.strip():
            raise ValueError("目标设备编号不能为空")
    if len(set(mapping.values())) != len(mapping) or cfg["source_id"] in mapping.values():
        raise ValueError("V2 设备编号不得重复或与 MES 数据源身份相同")
    json.dumps(cfg, ensure_ascii=False, allow_nan=False).encode("utf-8")
    return cfg


def process_one(raw, parser, sink, counts):
    """每个 PUBLISH 对应一次同步流水线。失败记录不重试，避免阻塞后续命令。"""
    try:
        messages = run_pipeline(lambda: raw, parser, sink.save_batch)
    except (ValueError, TypeError, RecursionError) as exc:
        counts["failed"] += 1
        log.warning("消息拒绝 topic=%s mid=%s %s", raw.endpoint, raw.metadata["mid"], exc)
    except sqlite3.Error:
        counts["failed"] += 1
        counts["storage_errors"] += 1
        log.exception("SQLite 保存失败 mid=%s", raw.metadata["mid"])
        if sink.connection.in_transaction:
            raise  # 回滚未完成，不能在未知事务状态下继续
    else:
        counts["processed"] += 1
        counts["persisted"] += len(messages)  # save_batch 已提交


def run_mqtt(config_path: str | Path, db_path: str | Path, *, stop: Event | None = None) -> dict:
    """保持订阅直到收到停止信号。正常退出排空队列，致命异常报告未处理数量。"""
    cfg = load_mqtt_config(config_path)
    subscriber = MQTTSubscriber(cfg)
    parser = partial(parse_mqtt_json, config=cfg)
    stop = stop if stop is not None else Event()
    counts = dict(processed=0, failed=0, storage_errors=0, persisted=0)
    try:
        with closing(SQLiteSink(db_path)) as sink:
            with closing(subscriber):
                subscriber.start()
                while not stop.is_set():
                    subscriber.check_health()
                    try:
                        raw = subscriber.receive(timeout=0.25)
                    except Empty:
                        continue
                    process_one(raw, parser, sink, counts)

            # 网络线程已退出，此处不会再有入队操作。
            while True:
                try:
                    raw = subscriber.receive(timeout=0)
                except Empty:
                    break
                process_one(raw, parser, sink, counts)
    finally:
        counts.update(subscriber.stats)
        counts["unprocessed"] = counts["enqueued"] - counts["processed"] - counts["failed"]
        log.info("MQTT 结束 %s", counts)
    return counts


def main():
    """Ctrl+C 仅请求停止，避免中断正在执行的 SQLite 事务。"""
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("database", type=Path, help="独立实验 SQLite 文件")
    cli.add_argument("--config", type=Path, default=Path(__file__).resolve().parents[2] / "configs/mqtt.json")
    args = cli.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    run_mqtt(args.config, args.database, stop=stop)


if __name__ == "__main__":
    main()
