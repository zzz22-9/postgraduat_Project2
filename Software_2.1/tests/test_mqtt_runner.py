import json
import sqlite3
import tempfile
import signal
from queue import Empty
from threading import Event
import unittest
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from data_connector.models import RawMessage
from data_connector.runners import mqtt_runner as runner
from data_connector.sink.sqlite_sink import SQLiteSink
from data_connector.transport.mqtt import MQTTTransportError

CONFIG = Path(__file__).resolve().parents[1] / "configs/mqtt.json"


class TestMQTTRunner(unittest.TestCase):
    def setUp(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db = folder / "out.db"
        self.config = folder / "mqtt.json"
        self.config.write_bytes(CONFIG.read_bytes())
        self.cfg = runner.load_mqtt_config(self.config)
        self.stop = Event()
        self.factory = self.enterContext(patch.object(runner, "MQTTSubscriber"))
        self.sub = self.factory.return_value
        self.payload = b'{"cmd":"START","wo":"WO-1","op":"OP-2","quantity":1,"dataset":"FIELD-ASSETS-V1"}'


    def raw(self, payload=None):
        payload = self.payload if payload is None else payload
        topic = "factory/line1/Robot_01/command"
        return RawMessage(self.cfg["source_id"], "MQTT", topic, datetime.now(timezone.utc),
                          payload, dict(topic=topic, qos=1, retain=False, dup=False, mid=5,
                                        payload_bytes_hex=payload.hex()))

    def collect(self, *items):
        def receive(timeout):
            if timeout:
                self.stop.set()
            if packets:
                return packets.pop(0)
            raise Empty

        packets = list(items)
        self.sub.stats = dict(enqueued=len(items))
        self.sub.receive.side_effect = receive
        return runner.run_mqtt(self.config, self.db, stop=self.stop)

    def rows(self):
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute("SELECT message_id, raw_data, metadata FROM internal_messages").fetchall()

    def test_config_contract_and_all_timeouts(self):
        self.assertEqual(self.cfg["equipment_by_topic"], {
            "factory/line1/CNC_01/command": "E-ASM",
            "factory/line1/Vision_01/command": "E-QC",
            "factory/line1/Robot_01/command": "E-MOVE"})
        self.assertEqual(self.cfg["timeouts"], {"tcp": 5, "suback": 5})
        self.assertEqual(self.cfg["schema_version"], "2.0")
        self.assertEqual(self.cfg["queue_size"], 512)

    def test_invalid_config_before_any_io(self):
        for key, bad in (("reconnect_min", 9), ("keepalive", 0), ("reconnect_max", True),
                         ("port", True), ("source_id", ""), ("host", None), ("qos", 0),
                         ("schema_version", 1), ("accept_retained", 1), ("queue_size", 0),
                         ("equipment_by_topic", {}), ("equipment_by_topic", {"a/#": "X"}),
                         ("equipment_by_topic", {"a": "X", "b": "X"}), ("source_id", "E-ASM"),
                         ("timeouts", {}), ("timeouts", dict(self.cfg["timeouts"], tcp=float("inf")))):
            with self.subTest(key=key, bad=bad):
                self.config.write_text(json.dumps({**self.cfg, key: bad}), encoding="utf-8")
                with self.assertRaises(ValueError):
                    self.collect()
                self.assertFalse(self.db.exists())
                self.factory.assert_not_called()

    def test_duplicate_config_key(self):
        self.config.write_text('{"qos":1,' + json.dumps(self.cfg)[1:], encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "重复"):
            self.collect()
        self.assertFalse(self.db.exists())

    def test_drain_after_close_and_repeated_delivery(self):
        original = SQLiteSink.save_batch
        order = []
        self.sub.close.side_effect = lambda: order.append("closed")

        def save(sink, messages):
            original(sink, messages)
            order.append(len(self.rows()))

        with patch.object(SQLiteSink, "save_batch", save):
            stats = self.collect(self.raw(), self.raw(), self.raw())
        self.assertEqual(order, [1, "closed", 2, 3])
        self.assertEqual(stats["persisted"], 3)
        self.assertEqual(stats["unprocessed"], 0)
        self.assertEqual(len({row[0] for row in self.rows()}), 3)
        self.sub.start.assert_called_once()
        self.sub.close.assert_called_once()

    def test_no_message_no_write(self):
        self.assertEqual(self.collect()["processed"], 0)
        self.assertEqual(self.rows(), [])

    def test_bad_packets_isolated(self):
        with self.assertLogs(level="WARNING"):
            stats = self.collect(self.raw(), self.raw(b"{"), self.raw(b"{}"),
                                 self.raw(b"[" * 2000), self.raw())
        self.assertEqual((stats["failed"], stats["persisted"], len(self.rows())), (3, 2, 2))

    def test_validation_failure(self):
        with patch("data_connector.pipeline.validate", side_effect=[ValueError(), None]), self.assertLogs():
            stats = self.collect(self.raw(), self.raw())
        self.assertEqual((stats["failed"], stats["persisted"]), (1, 1))

    def test_real_sqlite_rollback_then_recovery(self):
        with closing(SQLiteSink(self.db)) as sink:
            sink.connection.execute("""CREATE TRIGGER reject_insert AFTER INSERT ON internal_messages
                WHEN json_extract(NEW.raw_data, '$.quantity') = 2
                BEGIN SELECT RAISE(FAIL, 'forced failure'); END""")
        bad = self.raw(self.payload.replace(b'":1', b'":2'))
        with self.assertLogs(level="ERROR") as log:
            stats = self.collect(self.raw(), bad, self.raw())
        self.assertIn("forced failure", str(log.output))
        self.assertEqual((stats["storage_errors"], stats["failed"], stats["persisted"]), (1, 1, 2))
        self.assertEqual([json.loads(row[1])["quantity"] for row in self.rows()], [1, 1])

    def test_start_failure_releases_resources(self):
        self.sub.start.side_effect = MQTTTransportError("start")
        sink = SQLiteSink(self.db)
        with patch.object(runner, "SQLiteSink", return_value=sink), self.assertRaises(MQTTTransportError):
            self.collect()
        self.sub.close.assert_called_once()
        with self.assertRaises(sqlite3.ProgrammingError):
            sink.connection.execute("SELECT 1")

    def test_fatal_error_reports_remaining_and_closes(self):
        self.sub.check_health.side_effect = MQTTTransportError("SUBACK")
        with self.assertLogs(level="INFO") as logs, self.assertRaisesRegex(MQTTTransportError, "SUBACK"):
            self.collect(self.raw())
        self.assertIn("'unprocessed': 1", str(logs.output))
        self.sub.close.assert_called_once()

    def test_cleanup_failure_propagates(self):
        self.sub.close.side_effect = OSError("disconnect")
        with self.assertRaisesRegex(OSError, "disconnect"):
            self.collect()

    def test_ctrl_c_handler_drains_and_closes_sqlite(self):
        sink = SQLiteSink(self.db)
        previous = signal.getsignal(signal.SIGINT)
        self.addCleanup(signal.signal, signal.SIGINT, previous)
        self.sub.stats = dict(enqueued=1)
        self.sub.start.side_effect = lambda: signal.raise_signal(signal.SIGINT)
        self.sub.receive.side_effect = [self.raw(), Empty()]
        with patch.object(runner, "SQLiteSink", return_value=sink), patch("sys.argv", ["mqtt", str(self.db)]), self.assertLogs():
            runner.main()
        self.sub.close.assert_called_once()
        self.assertEqual(len(self.rows()), 1)
        with self.assertRaises(sqlite3.ProgrammingError):
            sink.connection.execute("SELECT 1")
