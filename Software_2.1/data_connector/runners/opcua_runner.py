"""python -m data_connector.runners.opcua_runner <新实验库路径> [--port 4840]"""
import argparse
import asyncio
import logging
import sqlite3
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from queue import Full, Queue, ShutDown

from asyncua import ua

from data_connector.opcua_config import Station
from data_connector.parser.opcua import parse_opcua
from data_connector.pipeline import run_pipeline
from data_connector.sink.sqlite_sink import SQLiteSink
from data_connector.transport.opcua import subscribe

log = logging.getLogger(__name__)


def consume(queue, path, counts):
    # 建库、提交、关闭都在同一线程。
    with closing(SQLiteSink(path)) as sink:
        while True:
            try:
                raw = queue.get()
            except ShutDown:
                return
            counts["selected"] += 1
            try:
                message, = run_pipeline(lambda: raw, parse_opcua, sink.save_batch)
            except (ValueError, TypeError) as error:
                counts["invalid"] += 1
                log.error("invalid %s %s", raw.metadata, error)
            except sqlite3.Error as error:
                counts["storage_failed"] += 1
                log.error("storage failed %s %s", raw.metadata, error)
                if sink.connection.in_transaction:
                    raise
            else:
                counts["committed"] += 1
                counts[message.metadata["quality"]] += 1
                log.info("commit %s %s", message.message_id, raw.metadata)


async def collect(station, queue, counts):
    delay = 1

    def offer(raw):
        counts["notifications"] += 1
        try:
            queue.put_nowait(raw)
        except Full:
            counts["overflow"] += 1
            if counts["overflow"] == 1:
                log.warning("queue full, dropping incoming notification")

    def ready():
        nonlocal delay
        counts["subscriptions"] += 1
        delay = 1

    while True:
        counts["attempts"] += 1
        previous = counts["subscriptions"]
        log.info("connecting %s attempt=%s", station.url, counts["attempts"])
        try:
            await subscribe(station, counts["attempts"], offer, ready)
        except (OSError, ua.UaError) as error:
            if previous != counts["subscriptions"]:
                counts["interruptions"] += 1
            else:
                counts["reconnect_failed" if previous else "startup_failed"] += 1
            log.warning("retry in %ds: %r", delay, error)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 8)


async def run_opcua(station, db_path, stop, counts=None):
    """stop 为 asyncio.Event。先停网络，再排空已接收的记录。"""
    counts = Counter() if counts is None else counts
    queue = Queue(station.capacity)
    with ThreadPoolExecutor(1, thread_name_prefix="opcua-sqlite") as pool:
        worker = asyncio.get_running_loop().run_in_executor(pool, consume, queue, db_path, counts)
        network = asyncio.create_task(collect(station, queue, counts))
        stopping = asyncio.create_task(stop.wait())
        try:
            await asyncio.wait([network, worker, stopping], return_when=asyncio.FIRST_COMPLETED)
        finally:
            stopping.cancel()
            network.cancel()
            try:
                await asyncio.gather(stopping, network, return_exceptions=True)
                if not network.cancelled():
                    network.result()
            finally:
                queue.shutdown()
                try:
                    await worker
                finally:
                    counts["unprocessed"] = queue.qsize()
                    log.info("stopped %s", dict(counts))
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("db", type=Path)
    parser.add_argument("--port", type=int, default=Station.port)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    logging.getLogger("asyncua").setLevel(logging.WARNING)
    if args.db.exists():
        parser.error("请指定新的实验库")
    try:
        asyncio.run(run_opcua(Station(args.port), args.db, asyncio.Event()))
    except KeyboardInterrupt:
        print("已停止")
