"""Windows 本机验收。用 Software_2.1 虚拟环境运行 python -B -m scripts.accept_mqtt。"""
import json
import logging
from queue import Queue
import os
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from data_connector.runners import mqtt_runner, rest_runner
from data_connector.runners.modbus_runner import run_modbus_once
from data_connector.transport.mqtt import MQTTSubscriber
from scripts import modbus_test_server as modbus
from scripts import mqtt_communication_check as p1
from scripts.mqtt_communication_check import check, digest, utc

ROOT = p1.ROOT
CONFIG = ROOT / "configs/mqtt.json"
FACTORY = ROOT.parent / "minimal_factory"
LAB = ROOT.parent / ".task_work/lab/erp.db"
COLUMNS = ("message_id", "source_id", "protocol", "endpoint", "received_at", "raw_data",
           "object_hint", "context", "metadata", "source_timestamp", "source_time_field", "schema_version")

# 只启动显式绑定副本路径的应用。导入前禁止本子进程访问其他 SQLite 库。
HTTP_SERVER = """
import os, sys, threading
from pathlib import Path
src = Path(sys.argv[1]).resolve()
def guard(event, args):
    if event == 'sqlite3.connect' and Path(args[0]).resolve() != src:
        raise RuntimeError('SQLite path outside isolated lab')
sys.addaudithook(guard)
import uvicorn
from erp.app import create_app
app = create_app(database_path=src, mes_base_url='http://127.0.0.1:8001')
server = uvicorn.Server(uvicorn.Config(app, host='127.0.0.1', port=8001, access_log=True))
def stop():
    sys.stdin.buffer.read(1)
    server.should_exit = True
threading.Thread(target=stop, daemon=True).start()
print('SERVER_PID', os.getpid(), 'DB', src, flush=True)
server.run()
"""

# 复用动态寄存器服务，停止时执行它已有的 finally / server.shutdown()。
MODBUS_SERVER = """
import asyncio, os, sys
from scripts.modbus_test_server import main
async def serve():
    print('SERVER_PID', os.getpid(), flush=True)
    server = asyncio.create_task(main())
    stop = asyncio.create_task(asyncio.to_thread(sys.stdin.buffer.read, 1))
    await asyncio.wait([server, stop], return_when=asyncio.FIRST_COMPLETED)
    server.cancel()
    await asyncio.gather(server, return_exceptions=True)
    if not server.cancelled():
        server.result()
asyncio.run(serve())
"""


def listeners(port):
    lines = subprocess.check_output(["netstat.exe", "-ano", "-p", "tcp"], timeout=5)
    check(b"LISTENING" in lines, "无法确认 Windows 监听列表，拒绝启动")
    return [(r[1], int(r[-1])) for line in lines.decode(errors="replace").splitlines()
            if len(r := line.split()) == 5 and r[0] == "TCP"
            and r[1].endswith(f":{port}") and r[3] == "LISTENING"]


@contextmanager
def service(folder, report, name, port, command, cwd):
    check(not listeners(port), f"{port} 已占用，拒绝接入现有进程")
    path = folder / f"{name}.log"
    with path.open("xb") as log:
        proc = subprocess.Popen(command, cwd=cwd, stdin=subprocess.PIPE, stdout=log,
                                stderr=subprocess.STDOUT, creationflags=subprocess.CREATE_NO_WINDOW)
        trace = report["services"][name] = dict(start=utc(), launcher_pid=proc.pid)
        try:
            deadline = time.monotonic() + 12
            while time.monotonic() < deadline:
                check(proc.poll() is None, f"{name} 启动失败，请检查 {path}")
                bound = listeners(port)
                if bound:
                    # Windows 虚拟环境启动器可能派生实际 python.exe，由子进程自报 PID。
                    pid = proc.pid
                    if not name.startswith("broker"):
                        marker = next(s for s in path.read_text("utf-8").splitlines()
                                      if s.startswith("SERVER_PID "))
                        pid = int(marker.split()[1])
                    check(bound == [(f"127.0.0.1:{port}", pid)], ("listener", bound, pid))
                    trace["listener"] = bound
                    break
            else:
                raise TimeoutError(name)
            yield
        finally:
            try:
                if proc.poll() is None and name.startswith("broker"):
                    subprocess.run([p1.BROKER.with_name("mosquitto_signal.exe"),
                                    "-p", str(proc.pid), "shutdown"], timeout=5, check=True,
                                   stdout=log, stderr=subprocess.STDOUT,
                                   creationflags=subprocess.CREATE_NO_WINDOW)
                proc.stdin.close()  # EOF 通知 HTTP / Modbus 子进程正常退出
                trace["exit"] = proc.wait(timeout=10)
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    trace["forced"] = proc.wait(timeout=5)
                trace.update(end=utc(), remaining=listeners(port))
            check(trace["exit"] == 0 and not trace["remaining"], trace)


def readback(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        schema = db.execute("PRAGMA table_info(internal_messages)").fetchall()
        check(tuple(r["name"] for r in schema) == COLUMNS, "列不匹配")
        check(db.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "SQLite integrity")
        rows = {}
        for item in db.execute("SELECT * FROM internal_messages ORDER BY rowid"):
            row = dict(item)
            for k in ("raw_data", "object_hint", "context", "metadata"):
                row[k] = json.loads(row[k])
            rows[row["message_id"]] = row
        return rows


def stored(message):
    row = asdict(message)
    for k in ("received_at", "source_timestamp"):
        if row[k] is not None:
            row[k] = row[k].astimezone(timezone.utc).isoformat(timespec="microseconds")
    return row


def wait_until(condition, label):
    deadline = time.monotonic() + 20
    while not condition():
        if time.monotonic() >= deadline:
            raise TimeoutError(label)
        time.sleep(0.05)


def publish_batch(report, name, packets):
    """独立客户端先连续提交整批，再核对全部 PUBACK。无消费端引用。"""
    with ExitStack() as stack:
        pub = p1.Peer(report, name)
        pub.inbox = Queue(maxsize=len(packets) + 4)
        stack.callback(pub.close)
        pub.open()
        batch = report["batches"][name] = dict(start=utc(), published=0, acked=0)
        infos = []
        for topic, payload in packets:
            info = pub.client.publish(topic, payload, qos=1, retain=False)
            check(info.rc == 0, info.rc)
            infos.append(info)
            batch["published"] += 1
        batch["submitted"] = utc()
        for info in infos:
            ack = pub.event("PUBACK")
            info.wait_for_publish(timeout=5)
            check(ack["code"] == 0 and ack["mid"] == info.mid and info.is_published(), ack)
            batch["acked"] += 1
        batch["end"] = utc()


def check_rows(db, packets, received, committed, report, samples):
    rows = readback(db)
    check(len(received) == len(packets), "接收数量")
    valid = []
    for (topic, sent), raw in zip(packets, received, strict=True):
        check(topic == raw.endpoint and sent == raw.payload, "接收顺序或字节不符")
        report["messages"].append(dict(topic=topic, sent_hex=sent.hex(), sent_sha256=digest(sent),
                                       received_sha256=digest(raw.payload), at=raw.received_at.isoformat(),
                                       mid=raw.metadata["mid"]))
        if (topic, sent) in samples:
            valid.append((raw, report["messages"][-1]))
        else:
            report["messages"][-1]["expected_rejection"] = True
    for (raw, evidence), message, row in zip(valid, committed, rows.values(), strict=True):
        topic, data = raw.endpoint, json.loads(raw.payload)
        meta = row["metadata"]
        saved = bytes.fromhex(meta["payload_bytes_hex"])
        check(row == stored(message) and saved == raw.payload and digest(saved) == evidence["sent_sha256"],
              "十二列或原始字节不一致")
        check(row["protocol"] == "MQTT" and row["source_id"] == "MES_MQTT_01"
              and row["schema_version"] == "1.0" and row["raw_data"] == data
              and row["endpoint"] == meta["topic"] == topic and meta["qos"] == 1
              and not meta["retain"] and not meta["dup"] and meta["record_type"] == "equipment_command"
              and row["object_hint"] == {"object_type": "Equipment", "object_id": p1.TOPICS[topic]}
              and row["context"] == {"work_order_id": data["wo"], "operation_id": data["op"]}
              and row["source_timestamp"] is None and row["source_time_field"] is None, row)
        evidence.update(db_sha256=digest(saved), message_id=message.message_id)
    return rows


def verify_shutdown(folder, report, cfg, *, offline):
    """单独验证退避时主动停止，以及真实 SUBACK 后注入消费异常的清理路径。"""
    name = "offline_stop" if offline else "fatal_stop"
    stop = threading.Event()
    sub = MQTTSubscriber(cfg)
    sink = mqtt_runner.SQLiteSink(folder / f"{name}.db")
    deadline = time.monotonic() + 12

    def probe():
        if time.monotonic() >= deadline:
            raise TimeoutError(name)
        if offline and sub.stats["connect_failures"]:
            stop.set()
        elif not offline and sub.ready.is_set():
            raise RuntimeError("injected consumer failure")

    with (patch.object(mqtt_runner, "MQTTSubscriber", return_value=sub),
          patch.object(mqtt_runner, "SQLiteSink", return_value=sink),
          patch.object(sub, "check_health", probe)):
        try:
            mqtt_runner.run_mqtt(CONFIG, sink.db_path, stop=stop)
            check(offline and stop.is_set(), name)
        except RuntimeError as exc:
            check(not offline and str(exc) == "injected consumer failure", exc)
    try:
        sink.connection.execute("SELECT 1")
    except sqlite3.ProgrammingError as exc:
        check("closed" in str(exc).lower(), exc)
    else:
        raise AssertionError("SQLite 未关闭")
    check(sub.client.socket() is None and not sub.ready.is_set(), name)
    report[name] = dict(sub.stats, sqlite_closed=True, socket_closed=True)


def replay(folder, db, report):
    cfg = mqtt_runner.load_mqtt_config(CONFIG)
    check((cfg["host"], cfg["port"]) == (p1.HOST, p1.PORT) == ("127.0.0.1", 1883), "Broker")
    check(cfg["equipment_by_topic"] == p1.TOPICS, "P1 与配置映射不同")
    check(digest(p1.CONF.read_bytes()) ==
          "07ba0e921130e2a48ec7d3419062c74794a090e862ca16a309ec3fdd409926fd", "Broker 配置不符")
    records = p1.samples(report)
    check([n for n, _ in records.values()] == [1, 3, 5] and report["source_sha256"] ==
          "e50114534ed2a9d38ddaca2218a47f9ba8d21a1fbc9f4c6d80be7dad84c1b551", "源文件改变")
    samples = [(topic, data) for topic, (_, data) in records.items()]
    normal = samples * 50
    topic, data = samples[0]
    mixed = [samples[0], (topic, data[:-1]), (topic, json.dumps(dict(json.loads(data), quantity=0)).encode()),
             samples[1]]
    report.update(purpose="历史合成命令验收回放，非新增生产任务", run_id=p1.RUN, lines=[1, 3, 5],
                  batches={}, config=cfg)
    received, committed = [], []
    parse, pipeline = mqtt_runner.parse_mqtt_json, mqtt_runner.run_pipeline

    def observe(raw, *, config):
        received.append(raw)
        return parse(raw, config=config)

    def record(*args):
        result = pipeline(*args)
        committed.extend(result)
        return result

    def broker(name):
        return service(folder, report, name, p1.PORT, [p1.BROKER, "-c", p1.CONF, "-v"], folder)

    check(not listeners(p1.PORT), "已有 Broker")
    verify_shutdown(folder, report, cfg, offline=True)
    sub = MQTTSubscriber(cfg)
    stop = threading.Event()
    with (ThreadPoolExecutor(1) as pool, patch.object(mqtt_runner, "MQTTSubscriber", return_value=sub),
          patch.object(mqtt_runner, "parse_mqtt_json", observe), patch.object(mqtt_runner, "run_pipeline", record)):
        future = pool.submit(mqtt_runner.run_mqtt, CONFIG, db, stop=stop)
        try:
            wait_until(lambda: sub.stats["connect_failures"] > 0, "首次连接失败")
            with broker("broker"):
                check(sub.ready.wait(15), "首次订阅")
                start = time.monotonic()
                time.sleep(11)
                report["quiet_seconds"] = time.monotonic() - start
                check(sub.ready.is_set() and not received, "静默期间异常")
                publish_batch(report, "burst", normal)
                wait_until(lambda: len(committed) >= len(normal), "连续提交")
                report["normal"] = dict(sub.stats, processed=len(committed), failed=len(received)-len(committed),
                                        persisted=len(committed), rows=len(readback(db)))
                check(all(report["normal"][k] == len(normal) for k in
                          ("received", "enqueued", "processed", "persisted", "rows"))
                      and sub.stats["peak"] > 1 and sub.stats["subscriptions"] == 1, report["normal"])
                publish_batch(report, "mixed", mixed)
                wait_until(lambda: len(committed) >= len(normal)+2, "非法消息后继续提交")
            wait_until(lambda: not sub.ready.is_set() and sub.stats["disconnects"] > 0, "检测断线")
            report["disconnected"] = utc()
            with broker("broker_restart"):
                check(sub.ready.wait(18) and sub.stats["subscriptions"] == 2, "恢复订阅")
                publish_batch(report, "resumed", samples)
                wait_until(lambda: len(committed) >= len(normal)+5, "恢复提交")
                stop.set()
                stats = report["final"] = future.result(timeout=10)
                check(stats["received"] == stats["enqueued"] == len(normal)+7
                      and stats["processed"] == stats["persisted"] == len(normal)+5
                      and stats["failed"] == 2 and not any(stats[k] for k in
                          ("unprocessed", "overflow", "filtered", "storage_errors")), stats)
                # 单独测试容量为 2 的真实 Transport，刻意延迟消费，发布端仍然全速。
                with closing(MQTTSubscriber(dict(cfg, queue_size=2))) as small:
                    small.start()
                    check(small.ready.wait(10), "溢出测试订阅")
                    publish_batch(report, "overflow", samples * 4)
                    wait_until(lambda: small.stats["overflow"] >= 10, "队满")
                report["overflow"] = small.stats
                check(small.stats["received"] == 12 and small.stats["overflow"] == 10
                      and small.stats["enqueued"] == 2
                      and [small.receive(0).payload for _ in range(2)] == [v for _, v in samples[:2]],
                      small.stats)
                verify_shutdown(folder, report, cfg, offline=False)
        finally:
            stop.set()
            future.result(timeout=12)

    report["mqtt_threads"] = [t.name for t in threading.enumerate() if t.name.startswith("paho-mqtt-")]
    check(not report["mqtt_threads"] and sub.client.socket() is None, "MQTT 资源残留")
    check(digest(p1.SOURCE.read_bytes()) == report["source_sha256"], "原始样本发生变化")
    return check_rows(db, normal + mixed + samples, received, committed, report, samples)


def append_other_protocols(folder, db, baseline, report):
    # 已有联调源只复制字节。所有 ERP/MES 初始化只在新副本上运行。
    check(LAB.is_file() and LAB.stat().st_nlink == 1 and LAB.resolve() == LAB, "实验源路径异常")
    check(not any(LAB.parent.glob("erp.db-*")), "联调源有活动日志，不复制")
    source = folder / "lab.db"
    contents = LAB.read_bytes()
    with source.open("xb") as target:
        target.write(contents)
    report["lab_sha256"] = digest(contents)
    check(rest_runner.MINIMAL_FACTORY_BASE_URL == "http://127.0.0.1:8001", "REST 地址异常")
    command = [FACTORY / ".venv/Scripts/python.exe", "-B", "-X", "utf8", "-u", "-c",
               HTTP_SERVER, str(source)]
    with service(folder, report, "rest", 8001, command, FACTORY):
        orders = rest_runner.run_rest_once("ERP_01", rest_runner.ERP_ORDERS_ENDPOINT, "order", db)
        work = rest_runner.run_rest_once("MES_01", rest_runner.MES_WORK_ORDERS_ENDPOINT,
                                         "work_order", db)
        check(orders and work, "实验源 REST 数据为空")
    check(digest(LAB.read_bytes()) == report["lab_sha256"], "实验源发生变化")

    mod_config = ROOT / "configs/modbus.json"
    [block] = json.loads(mod_config.read_bytes())["endpoints"]
    check((block["host"], block["port"]) == (modbus.HOST, modbus.PORT) == ("127.0.0.1", 15020),
          "Modbus 地址异常")
    command = [sys.executable, "-B", "-X", "utf8", "-u", "-c", MODBUS_SERVER]
    with service(folder, report, "modbus", 15020, command, ROOT):
        robot = run_modbus_once(mod_config, db)
        check(len(robot) == 1 and robot[0].object_hint["object_id"] == "E-MOVE", "寄存器回放不符")

    expected = dict(baseline)
    for message in orders + work + robot:
        expected[message.message_id] = stored(message)
    actual = readback(db)
    check(actual == expected and len(actual) == len(baseline) + len(orders) + len(work) + 1, "三协议回读不一致")
    counts = Counter(row["protocol"] for row in actual.values())
    check(counts == {"HTTP": len(orders) + len(work), "MQTT": len(baseline), "Modbus-TCP": 1}, counts)
    report["unified"] = dict(counts=counts, orders=len(orders), work_orders=len(work),
                             columns=COLUMNS, total=len(actual), integrity="ok", all_fields_equal=True)


def main():
    folder = ROOT / ".task_work/mqtt_v2" / (datetime.now().strftime("%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:8])
    folder.mkdir(parents=True, exist_ok=False)
    db = folder / "unified.db"
    print(folder, flush=True)
    logging.basicConfig(filename=folder / "runner.log", encoding="utf8", level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    report = dict(start=utc(), database=str(db), messages=[], peers=[], services={}, status="FAIL")
    os.environ["NO_PROXY"] = "127.0.0.1,localhost"
    try:
        baseline = replay(folder, db, report)
        append_other_protocols(folder, db, baseline, report)
        report["status"] = "PASS"
        print(report["unified"])
    except BaseException as error:
        report["error"] = repr(error)
        raise
    finally:
        report["end"] = utc()
        with (folder / "evidence.json.log").open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2, ensure_ascii=False, allow_nan=False)
        print(report["status"], report["services"])


if __name__ == "__main__":
    main()
