"""持续订阅 MQTT 3.1.1。一个实例对应一次运行，重连沿用同一客户端和队列。"""
import logging
from datetime import datetime, timezone
from queue import Full, Queue
from threading import Event
from time import monotonic
from uuid import uuid4

import paho.mqtt.client as mqtt

from data_connector.models import RawMessage

log = logging.getLogger(__name__)


class MQTTTransportError(RuntimeError):
    """无法继续安全采集的通信错误。"""


class MQTTSubscriber:
    """回调串行写入通信状态，消费端只取队列数据，停止网络线程后再汇总。"""

    def __init__(self, config: dict):
        self.cfg = config
        self.topics = tuple(config["equipment_by_topic"])
        self.messages = Queue(maxsize=config["queue_size"])
        self.ready = Event()
        self._disconnect_reported = False
        self.failure = None
        self.pending = None
        self.stats = dict(received=0, enqueued=0, filtered=0, overflow=0, peak=0,
                          connect_failures=0, subscriptions=0, disconnects=0)
        self.client = client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2, client_id="dc-" + uuid4().hex[:20],
            protocol=mqtt.MQTTv311, clean_session=True, reconnect_on_failure=True)
        client.connect_timeout = config["timeouts"]["tcp"]
        client.reconnect_delay_set(config["reconnect_min"], config["reconnect_max"])
        client.on_connect_fail = self.on_connect_fail
        client.on_connect = self.on_connect
        client.on_subscribe = self.on_subscribe
        client.on_disconnect = self.on_disconnect
        client.on_message = self.on_message

    def start(self):
        """首次连接失败和后续断线均交给 Paho 退避重试。"""
        self.client.connect_async(self.cfg["host"], self.cfg["port"], self.cfg["keepalive"])
        rc = self.client.loop_start()
        if rc != mqtt.MQTT_ERR_SUCCESS:
            raise MQTTTransportError(f"loop_start rc={rc}")

    def on_connect_fail(self, client, userdata):
        self.stats["connect_failures"] += 1
        log.warning("TCP 连接失败，等待 Paho 重试")

    def on_connect(self, client, userdata, flags, reason, properties):
        """每次成功 CONNACK 都重建订阅。回调在同一线程，记录 mid 后才会处理 SUBACK。"""
        self.ready.clear()
        self.pending = None
        if reason.is_failure:
            self.stats["connect_failures"] += 1
            log.error("CONNACK 拒绝 %s，等待重试", reason)
            return
        self._disconnect_reported = False
        rc, mid = client.subscribe([(topic, self.cfg["qos"]) for topic in self.topics])
        if rc == mqtt.MQTT_ERR_NO_CONN:
            log.warning("订阅时已断线，等待重连")
        elif rc != mqtt.MQTT_ERR_SUCCESS or mid is None:
            self.failure = f"SUBSCRIBE rc={rc}"
        else:
            self.pending = (mid, monotonic() + self.cfg["timeouts"]["suback"])
            log.info("CONNACK 成功，已请求订阅 mid=%s", mid)

    def on_subscribe(self, client, userdata, mid, codes, properties):
        granted = [code.value for code in codes]
        if self.pending and monotonic() >= self.pending[1]:
            self.failure = "SUBACK 超时"
            return
        if (self.failure or not self.pending or mid != self.pending[0] or
                granted != [self.cfg["qos"]] * len(self.topics)):
            self.ready.clear()
            self.failure = f"SUBACK 不匹配 mid={mid} granted={granted}"
            return
        self.pending = None
        self.stats["subscriptions"] += 1
        self.ready.set()
        log.info("SUBACK mid=%s granted=%s", mid, granted)

    def on_disconnect(self, client, userdata, flags, reason, properties):
        self.ready.clear()
        self.pending = None
        # Paho 2.1.0 心跳超时可能连续回调两次，同一连接只报告一次异常断线。
        if reason.value and not self._disconnect_reported:
            self._disconnect_reported = True
            self.stats["disconnects"] += 1
            log.warning("MQTT 断线 %s，等待自动重连", reason)

    def on_message(self, client, userdata, message):
        """不阻塞网络线程。订阅未确认的投递计入过滤，队满保留旧消息并拒绝新消息。"""
        at = datetime.now(timezone.utc)
        self.stats["received"] += 1
        try:
            topic = message.topic
        except UnicodeDecodeError:
            self.stats["filtered"] += 1
            return
        if (not self.ready.is_set() or topic not in self.topics or message.qos != self.cfg["qos"]
                or (message.retain and not self.cfg["accept_retained"])):
            self.stats["filtered"] += 1
            return
        meta = dict(topic=topic, qos=message.qos, retain=message.retain, dup=message.dup,
                    mid=message.mid, host=self.cfg["host"], port=self.cfg["port"])
        try:
            self.messages.put_nowait((at, bytes(message.payload), meta))
        except Full:
            self.stats["overflow"] += 1
            if self.stats["overflow"] == 1:
                log.error("MQTT 队列已满，开始丢弃新消息，结束时汇总")
        else:
            self.stats["enqueued"] += 1
            self.stats["peak"] = max(self.stats["peak"], self.messages.qsize())

    def check_health(self):
        """拒绝错误授权或无响应的订阅，正常静默没有截止时间。"""
        if self.failure:
            raise MQTTTransportError(self.failure)
        pending = self.pending
        if pending and monotonic() >= pending[1] and self.pending is pending:
            raise MQTTTransportError("SUBACK 超时")

    def receive(self, timeout: float) -> RawMessage:
        """消费线程生成可逆的 hex，空队列抛出 queue.Empty。"""
        at, payload, meta = self.messages.get(timeout=timeout)
        meta["payload_bytes_hex"] = payload.hex()
        return RawMessage(self.cfg["source_id"], "MQTT", meta["topic"], at, payload, meta)

    def close(self):
        """先断开再等待回调结束，保证后续排空时没有新生产者。"""
        try:
            rc = self.client.disconnect()
            if rc not in (mqtt.MQTT_ERR_SUCCESS, mqtt.MQTT_ERR_NO_CONN):
                raise MQTTTransportError(f"disconnect rc={rc}")
        finally:
            try:
                rc = self.client.loop_stop()
                if rc not in (mqtt.MQTT_ERR_SUCCESS, mqtt.MQTT_ERR_INVAL):
                    raise MQTTTransportError(f"loop_stop rc={rc}")
            finally:
                self.ready.clear()
                sock = self.client.socket()
                if sock is not None:
                    sock.close()
