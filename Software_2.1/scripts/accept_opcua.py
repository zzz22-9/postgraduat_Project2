"""本机真实 OPC UA 故障实验。python -B -X utf8 -m scripts.accept_opcua"""
import argparse
import asyncio
import json
import logging
import os
import socket
import sqlite3
import struct
import sys
import threading
import time
from collections import Counter
from contextlib import asynccontextmanager, closing
from datetime import UTC, datetime
from pathlib import Path

from data_connector.opcua_config import Station
from data_connector.runners.opcua_runner import run_opcua


def free_port(preferred):
    with socket.socket() as sock:
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        sock.bind(("127.0.0.1", preferred))
        return sock.getsockname()[1]


async def until(condition):
    async with asyncio.timeout(20):
        while not condition():
            await asyncio.sleep(.05)


def read(db):
    with closing(sqlite3.connect(db)) as conn:
        conn.row_factory = sqlite3.Row
        rows = [dict(row) for row in conn.execute("SELECT * FROM internal_messages ORDER BY rowid")]
    for row in rows:
        for key in ("metadata", "raw_data", "context", "object_hint"):
            row[key] = json.loads(row[key])
        assert len(row) == 12 and row["protocol"] == "OPC-UA" and not row["context"]
        assert row["object_hint"] == {"object_type": "Equipment", "object_id": "E-ASM"}
        assert row["source_timestamp"] is None and row["source_time_field"] is None
        assert datetime.fromisoformat(row["received_at"]).tzinfo == UTC
    return rows


def f32(value):
    return struct.unpack("f", struct.pack("f", float(value)))[0]


@asynccontextmanager
async def server(folder, port, label):
    with (folder / f"{label}.server.log").open("x", encoding="utf8", newline="") as output:
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-B", "-X", "utf8", "-m", "scripts.opcua_test_server", str(port), label,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=output)
        logging.info("start server %s pid=%d", label, proc.pid)

        async def command(name):
            if name:
                proc.stdin.write((name + "\n").encode())
            writes = []
            while line := await proc.stdout.readline():
                output.write(line.decode())
                output.flush()
                item = json.loads(line)
                if item["event"] == "ready":
                    return item["frame"]
                if item["event"] == "done":
                    return writes
                writes.append(item)
            raise RuntimeError(f"server exited: {label}")

        try:
            frame = await command(None)
            yield proc, frame, command
        finally:
            if proc.returncode is None:
                proc.stdin.write(b"stop\n")
                try:
                    await asyncio.wait_for(proc.wait(), 5)
                except TimeoutError:
                    proc.kill()
                    await proc.wait()
                    raise
            logging.info("server exit pid=%d rc=%s", proc.pid, proc.returncode)


@asynccontextmanager
async def client(station, db, counts):
    stop = asyncio.Event()
    task = asyncio.create_task(run_opcua(station, db, stop, counts))
    try:
        yield stop
    finally:
        stop.set()
        await task
    assert counts["notifications"] == counts["selected"] + counts["overflow"]
    assert counts["unprocessed"] == 0
    assert counts["selected"] == counts["committed"] + counts["invalid"] + counts["storage_failed"]
    assert counts["committed"] == len(read(db))


async def experiment(folder, port):
    db = folder / "cnc.db"
    counts = Counter()
    result = dict(pid=os.getpid(), port=port, main=counts)
    logging.info("client pid=%d", os.getpid())
    async with client(Station(port, 50), db, counts) as stop:
        await until(lambda: counts["startup_failed"] >= 1)
        async with server(folder, port, "first") as (proc, frame, command):
            await until(lambda: counts["committed"] >= 4)
            initial = read(db)
            assert len(initial) == 4
            for row, node in zip(sorted(initial, key=lambda r: r["metadata"]["node_id"]),
                                 sorted(frame, key=lambda n: n["node_id"]), strict=True):
                meta = row["metadata"]
                assert meta["node_id"] == node["node_id"] and meta["initial"]
                assert meta["data_type"] == node["data_type"] and meta["status_code"] == 0
                assert meta["source_timestamp"] and meta["server_timestamp"]
                assert row["raw_data"][node["node_id"].split(".")[-1]] == f32(node["value"])
            await command("same")
            await asyncio.sleep(4)
            assert counts["notifications"] == 4 and counts["subscriptions"] == 1
            logging.info("silent 4s rows=4")
            writes = await command("stream")
            await asyncio.sleep(.4)
            stream = read(db)[4:]
            expected = [f32(w["value"]) for w in writes]
            result["stream"] = dict(writes=len(writes), distinct=len(set(expected)), rows=len(stream))
            # 模板会循环，同值再出现也有独立源时刻。逐项核验相邻变化和时间。
            assert len(expected) == len({w["source"] for w in writes}) == 120
            assert all(a != b for a, b in zip(expected, expected[1:]))
            assert [r["raw_data"]["SpindleCurrent"] for r in stream] == expected
            assert [r["metadata"]["source_timestamp"] for r in stream] == [w["source"] for w in writes]
            await command("faults")
            await until(lambda: counts["invalid"] and counts["Uncertain"] and counts["Bad"] == 3)
            await asyncio.sleep(.4)
            rows = read(db)
            assert rows[-1]["metadata"]["quality"] == "Good"
            assert any(r["raw_data"].get("AlarmCode") == 1 for r in rows)
            assert all(len(r["raw_data"]) == 2 for r in rows if r["metadata"]["quality"] != "Good")
            with closing(sqlite3.connect(db)) as conn:
                conn.execute("CREATE TRIGGER fail BEFORE INSERT ON internal_messages "
                             "BEGIN SELECT RAISE(ABORT, 'injected'); END")
                await command("recovered")
                await until(lambda: counts["storage_failed"])
                conn.execute("DROP TRIGGER fail")
            assert len(read(db)) == len(rows)
            baseline = counts["committed"]
            streaming = asyncio.create_task(command("stream"))
            await until(lambda: counts["committed"] >= baseline + 8)
            logging.info("kill server pid=%d committed=%d", proc.pid, counts["committed"])
            proc.kill()
            await proc.wait()
            try:
                await streaming
            except RuntimeError:
                pass
        await until(lambda: counts["interruptions"] and counts["reconnect_failed"])
        before = read(db)
        logging.info("offline rows=%d", len(before))
        await asyncio.sleep(2.5)
        assert len(read(db)) == len(before)
        logging.info("still offline rows=%d", len(before))
        async with server(folder, port, "second") as (_, _, command):
            await until(lambda: counts["committed"] >= len(before) + 4)
            change, = await command("recovered")
            await until(lambda: counts["committed"] >= len(before) + 5)
            await asyncio.sleep(.35)
            after = read(db)[len(before):]
            assert len(after) == 5 and counts["subscriptions"] == 2
            assert len({r["metadata"]["node_id"] for r in after[:4]}) == 4
            assert [r["metadata"]["initial"] for r in after] == [True]*4 + [False]
            assert after[-1]["raw_data"]["SpindleCurrent"] == f32(change["value"])
            assert after[-1]["metadata"]["source_timestamp"] == change["source"]
            result.update(before=before[-1], after=after[-1], offline_rows=len(before))
            # 在服务仍在线时，单独运行小队列客户端。
            burst = result["burst"] = Counter()
            async with client(Station(port, capacity=1), folder / "burst.db", burst):
                await until(lambda: burst["notifications"] >= 4)
                await asyncio.sleep(.3)
                start = burst.copy()
                updates = await command("burst")
                await asyncio.sleep(2.3)
                result["burst_delta"] = dict(writes=len(updates), **(burst - start))
                assert burst["overflow"] > start["overflow"]
            stop.set()
            await until(lambda: "unprocessed" in counts)
            assert counts["overflow"] == 0 and counts["interruptions"] == 1
    async with server(folder, port, "missing"):
        missing = result["missing"] = Counter()
        async with client(Station(port), folder / "missing.db", missing):
            await until(lambda: missing["startup_failed"])
        assert missing["committed"] == 0
    retry = result["retry_stop"] = Counter()
    async with client(Station(port), folder / "retry.db", retry):
        await until(lambda: retry["startup_failed"] >= 2)
        started = time.monotonic()
    result["stop_s"] = time.monotonic() - started
    assert result["stop_s"] < 1
    await asyncio.sleep(.3)
    result["pending"] = [str(t) for t in asyncio.all_tasks() if t != asyncio.current_task()]
    assert not result["pending"]
    return result


async def append_cnc(folder, db, port):
    counts = Counter()
    stop = asyncio.Event()
    async with server(folder, port, "four") as (_, _, command):
        task = asyncio.create_task(run_opcua(Station(port), db, stop, counts))
        try:
            await until(lambda: counts["committed"] == 4)
            await command("recovered")
            await until(lambda: counts["committed"] == 5)
        finally:
            stop.set()
            await task


def four_protocols(folder, port):
    # 复用已验收的服务隔离与三协议逐列校验。实验 ERP 副本放在忽略目录。
    from scripts import accept_mqtt as lab

    work = lab.ROOT / ".task_work/opcua_four" / folder.name
    work.mkdir(parents=True)
    db = (folder / "unified.db").resolve()
    report = dict(messages=[], peers=[], services={}, work=str(work))
    os.environ["NO_PROXY"] = "127.0.0.1,localhost"
    try:
        baseline = lab.replay(work, db, report)
        lab.append_other_protocols(work, db, baseline, report)
        before = lab.readback(db)
        asyncio.run(asyncio.wait_for(append_cnc(folder, db, port), 35))
        after = lab.readback(db)
        assert all(after[key] == value for key, value in before.items())
        added = [row for key, row in after.items() if key not in before]
        assert len(added) == 5 and all(row["protocol"] == "OPC-UA" for row in added)
        report["four"] = Counter(row["protocol"] for row in after.values())
        with closing(sqlite3.connect(db)) as conn:
            assert conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
        print(report["four"])
    finally:
        (folder / "four.json.log").write_text(json.dumps(report, indent=2), encoding="utf8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--four", action="store_true")
    args = parser.parse_args()
    folder = Path("acceptance/opcua") / datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    folder.mkdir(parents=True)
    print(folder, flush=True)
    logging.Formatter.converter = time.gmtime
    logging.basicConfig(filename=folder / "client.log", level=logging.INFO, encoding="utf8",
                        format="%(asctime)sZ %(name)s %(levelname)s %(message)s")
    logging.getLogger("asyncua").setLevel(logging.WARNING)
    try:
        port = free_port(Station.port)
    except OSError:
        port = free_port(0)
    if args.four:
        four_protocols(folder, port)
        assert free_port(port) == port
        sys.exit()
    result = asyncio.run(asyncio.wait_for(experiment(folder, port), 110))
    result["threads"] = [t.name for t in threading.enumerate()]
    assert result["threads"] == ["MainThread"]
    assert free_port(port) == port
    for db in folder.glob("*.db"):
        with closing(sqlite3.connect(db)) as conn:
            assert conn.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    (folder / "result.json.log").write_text(json.dumps(result, indent=2), encoding="utf8")
    print(result["main"], result["burst_delta"])
