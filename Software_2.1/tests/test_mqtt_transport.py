"""离线驱动 VERSION2 回调。真实网络场景见 scripts.accept_mqtt。"""
import unittest
from pathlib import Path
from queue import Empty
from types import SimpleNamespace
from unittest.mock import Mock, PropertyMock, patch

import paho.mqtt.client as mqtt

from data_connector.runners.mqtt_runner import load_mqtt_config
from data_connector.transport.mqtt import MQTTSubscriber, MQTTTransportError

CONFIG = Path(__file__).resolve().parents[1] / "configs/mqtt.json"


def code(value):
    return SimpleNamespace(value=value, is_failure=value >= 128)


class TestSubscriber(unittest.TestCase):
    def setUp(self):
        self.cfg = load_mqtt_config(CONFIG)
        self.cfg["queue_size"] = 2
        self.factory = self.enterContext(patch.object(mqtt, "Client"))
        self.client = self.factory.return_value
        self.client.subscribe.return_value = (0, 42)
        self.client.loop_start.return_value = self.client.loop_stop.return_value = 0
        self.client.disconnect.return_value = 0
        self.client.socket.return_value = None
        self.sub = MQTTSubscriber(self.cfg)
        self.topic = next(iter(self.cfg["equipment_by_topic"]))

    def connack(self, reason=0):
        self.client.on_connect(self.client, None, None, code(reason), None)

    def suback(self, mid=42, grants=(1, 1, 1)):
        self.client.on_subscribe(self.client, None, mid, list(map(code, grants)), None)

    def ready(self):
        self.connack()
        self.suback()

    def send(self, **changes):
        fields = dict(topic=self.topic, qos=1, mid=1, payload=b"bytes", retain=False, dup=False)
        self.client.on_message(self.client, None, SimpleNamespace(**(fields | changes)))

    def disconnect(self):
        with self.assertLogs(level="WARNING"):
            self.client.on_disconnect(self.client, None, None, code(128), None)

    def test_client_and_backoff(self):
        self.sub.start()
        args, options = self.factory.call_args
        self.assertEqual(args, (mqtt.CallbackAPIVersion.VERSION2,))
        self.assertEqual(options["protocol"], mqtt.MQTTv311)
        self.assertTrue(options["clean_session"] and options["reconnect_on_failure"])
        self.client.connect_async.assert_called_once_with("127.0.0.1", 1883, 15)
        self.client.reconnect_delay_set.assert_called_once_with(1, 8)
        self.client.loop_start.assert_called_once()
        self.assertEqual(self.client.connect_timeout, 5)

    def test_loop_start_failure(self):
        self.client.loop_start.return_value = 3
        with self.assertRaisesRegex(MQTTTransportError, "loop_start"):
            self.sub.start()

    def test_tcp_and_connack_denied(self):
        with self.assertLogs(level="WARNING"):
            self.client.on_connect_fail(self.client, None)
            self.connack(135)
        self.assertEqual(self.sub.stats["connect_failures"], 2)
        self.client.subscribe.assert_not_called()
        self.assertFalse(self.sub.ready.is_set())

    def test_all_topics_and_confirm(self):
        self.connack()
        self.client.subscribe.assert_called_once_with([(k, 1) for k in self.cfg["equipment_by_topic"]])
        self.assertFalse(self.sub.ready.is_set())
        self.send()
        self.assertEqual(self.sub.stats["filtered"], 1)
        self.suback()
        self.assertTrue(self.sub.ready.is_set())

    def test_mid_mismatch(self):
        self.connack()
        self.suback(mid=11)
        with self.assertRaisesRegex(MQTTTransportError, "SUBACK"):
            self.sub.check_health()

    def test_partial_or_downgraded_grants(self):
        for grants in ((1,), (1, 0, 1), (1, 1, 128)):
            with self.subTest(grants=grants):
                self.sub = MQTTSubscriber(self.cfg)
                self.connack()
                self.suback(grants=grants)
                self.assertFalse(self.sub.ready.is_set())
                with self.assertRaises(MQTTTransportError):
                    self.sub.check_health()

    def test_subscribe_error(self):
        self.client.subscribe.return_value = (3, None)
        self.connack()
        with self.assertRaisesRegex(MQTTTransportError, "SUBSCRIBE"):
            self.sub.check_health()

    def test_suback_timeout(self):
        with patch("data_connector.transport.mqtt.monotonic", side_effect=[1, 7]):
            self.connack()
            with self.assertRaisesRegex(MQTTTransportError, "超时"):
                self.sub.check_health()

    def test_disconnect_during_subscribe(self):
        self.connack()
        self.disconnect()
        self.assertIsNone(self.sub.pending)
        self.sub.check_health()
        self.ready()
        self.assertTrue(self.sub.ready.is_set())

    def test_idle_preserves_subscription(self):
        self.ready()
        for _ in range(3):
            with self.assertRaises(Empty):
                self.sub.receive(0.001)
        self.assertTrue(self.sub.ready.is_set())
        self.client.disconnect.assert_not_called()

    def test_reconnect_preserves_fifo(self):
        self.ready()
        self.send(mid=1)
        self.disconnect()
        self.assertFalse(self.sub.ready.is_set())
        self.ready()
        self.send(mid=2)
        self.assertEqual([self.sub.receive(0).metadata["mid"] for _ in range(2)], [1, 2])
        self.assertEqual(self.client.subscribe.call_count, 2)
        self.assertEqual(self.sub.stats["disconnects"], 1)

    def test_callback_snapshots_bytes_and_time(self):
        self.ready()
        payload = bytearray(b"abc")
        self.send(payload=payload)
        payload.clear()
        raw = self.sub.receive(0)
        self.assertEqual((raw.payload, raw.metadata["payload_bytes_hex"]), (b"abc", "616263"))
        self.assertEqual(raw.received_at.utcoffset().total_seconds(), 0)
        self.assertEqual((raw.metadata["host"], raw.metadata["port"]), ("127.0.0.1", 1883))

    def test_filters(self):
        self.ready()
        self.send(topic="unknown")
        self.send(qos=0)
        self.send(retain=True)
        msg = Mock()
        type(msg).topic = PropertyMock(side_effect=UnicodeDecodeError("utf8", b"x", 0, 1, "bad"))
        self.sub.on_message(self.client, None, msg)
        self.assertEqual(self.sub.stats["filtered"], 4)
        self.assertTrue(self.sub.messages.empty())

    def test_retained_opt_in(self):
        self.cfg["accept_retained"] = True
        self.ready()
        self.send(retain=True)
        self.assertTrue(self.sub.receive(0).metadata["retain"])

    def test_overflow_preserves_oldest_and_dup(self):
        self.ready()
        self.send()
        self.send(dup=True)
        with self.assertLogs(level="ERROR"):
            self.send(mid=3)
            self.send(mid=4)
        self.assertEqual(self.sub.stats["overflow"], 2)
        self.assertEqual(self.sub.stats["enqueued"], 2)
        self.assertEqual([self.sub.receive(0).metadata["dup"] for _ in range(2)], [False, True])

    def test_close_after_disconnect(self):
        self.client.disconnect.return_value = mqtt.MQTT_ERR_NO_CONN
        self.client.loop_stop.return_value = mqtt.MQTT_ERR_INVAL
        self.sub.close()
        self.client.loop_stop.assert_called_once()

    def test_failed_disconnect_still_joins(self):
        self.client.disconnect.side_effect = OSError()
        with self.assertRaises(OSError):
            self.sub.close()
        self.client.loop_stop.assert_called_once()

    def test_failed_stop_releases_socket(self):
        sock = self.client.socket.return_value = Mock()
        self.client.loop_stop.return_value = 7
        with self.assertRaisesRegex(MQTTTransportError, "loop_stop"):
            self.sub.close()
        sock.close.assert_called_once()
