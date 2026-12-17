"""P1 loopback MQTT acceptance only. Run with Software_2.1/.venv on Windows."""
import hashlib
import json
import os
import queue
import subprocess
import sys
import threading
import time
import uuid
from contextlib import ExitStack
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

import paho.mqtt.client as mqtt

ROOT = Path(__file__).resolve().parents[1]
BROKER = Path(os.environ["LOCALAPPDATA"]) / "MQTT-P1-Tools/mosquitto-2.1.4/mosquitto.exe"
CONF = ROOT / "configs/mosquitto_test.conf"
RUN = "SIM-16fd703a885b47fe8f929107e94aeafa"
SOURCE = (ROOT.parents[1] / "Project 2/.task_work/p1_local_20261123/proof/runs"
          / RUN / "protocol_messages.jsonl")
HOST, PORT = "127.0.0.1", 1883
TOPICS = {f"factory/line1/{name}/command": eid for name, eid in
          (("CNC_01", "E-ASM"), ("Vision_01", "E-QC"), ("Robot_01", "E-MOVE"))}
TIMEOUT, QUIET = 5.0, 1.5


def utc():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def check(condition, detail):
    if not condition:
        raise RuntimeError(str(detail))


def digest(data):
    return hashlib.sha256(data).hexdigest()


def describe(data):
    return dict(hex=data.hex(), length=len(data), sha256=digest(data),
                json=json.loads(data.decode("utf-8")))


def samples(report):
    source = SOURCE.read_bytes()
    report.update(source=str(SOURCE), source_sha256=digest(source))
    records = {}
    for line, raw in enumerate(source.splitlines(), 1):
        frame = json.loads(raw)
        if frame["protocol"] != "MQTT":
            continue
        p = frame["payload"]
        topic = p["topic"]
        check(frame["transport_mode"] == "local_frame" and frame["synthetic"] is True
              and frame["run_id"] == RUN and topic not in records
              and TOPICS[topic] == frame["equipment_id"]
              and topic.split("/")[2] == frame["device_code"], ("frame", line))
        check(p["packet_type"] == "PUBLISH" and p["qos"] == 1
              and p["retain"] is False, ("publish", line))
        data = bytes.fromhex(p["payload_bytes_hex"])
        obj = describe(data)["json"]
        check(set(obj) == {"cmd", "wo", "op", "quantity", "dataset"}
              and obj == p["payload_json"] and obj["wo"] == frame["work_order_id"]
              and obj["op"] == frame["operation_id"], ("payload", line))
        records[topic] = (line, data)
    check(records.keys() == TOPICS.keys(), "incomplete fixture")
    return records


def listeners():
    rows = subprocess.check_output(["netstat.exe", "-ano", "-p", "tcp"],
                                   timeout=TIMEOUT).decode(errors="replace")
    return [(parts[1], int(parts[-1])) for row in rows.splitlines()
            if len(parts := row.split()) == 5 and parts[0] == "TCP"
            and parts[1].endswith(f":{PORT}") and parts[3] == "LISTENING"]


class Peer:
    """One test peer. The network thread only timestamps and enqueues events."""

    def __init__(self, report, role):
        self.name = role + "-" + uuid.uuid4().hex[:14]
        self.log = dict(role=role, client_id=self.name, events=[])
        report["peers"].append(self.log)
        self.inbox = queue.Queue(maxsize=32)
        self.overflow = threading.Event()
        self.ready = threading.Event()
        self.thread = None
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=self.name,
                                  clean_session=True, protocol=mqtt.MQTTv311,
                                  reconnect_on_failure=False)
        self.client.connect_timeout = TIMEOUT
        self.client.on_connect = lambda c, u, flags, rc, props: self.emit(
            "CONNACK", code=rc.value, session_present=flags.session_present)
        self.client.on_subscribe = lambda c, u, mid, codes, props: self.emit(
            "SUBACK", mid=mid, granted=[r.value for r in codes])
        self.client.on_publish = lambda c, u, mid, rc, props: self.emit(
            "PUBACK", mid=mid, code=rc.value)
        self.client.on_disconnect = lambda c, u, flags, rc, props: self.emit(
            "DISCONNECT", code=rc.value, server=flags.is_disconnect_packet_from_server)
        self.client.on_message = lambda c, u, m: self.emit(
            "MESSAGE", topic=m.topic, payload=m.payload, qos=m.qos,
            retain=m.retain, dup=m.dup, mid=m.mid)

    def emit(self, kind, **fields):
        try:
            self.inbox.put_nowait(dict(kind=kind, at=utc(), **fields))
        except queue.Full:
            self.overflow.set()

    def event(self, expected, timeout=TIMEOUT):
        check(not self.overflow.is_set(), "callback queue overflow")
        try:
            item = self.inbox.get(timeout=timeout)
        except queue.Empty:
            if expected is None:
                return
            raise TimeoutError(f"{self.name}: missing {expected}") from None
        self.log["events"].append({k: v for k, v in item.items() if k != "payload"})
        # No publication is permitted before the subscription barrier. Even
        # an early retained PUBLISH is evidence of contamination, not success.
        check(item["kind"] == expected, (self.name, expected, item["kind"]))
        return item

    def open(self):
        self.log["connect_at"] = utc()
        rc = self.client.connect(HOST, PORT, keepalive=20)
        check(rc == mqtt.MQTT_ERR_SUCCESS, rc)
        check(self.client.loop_start() == mqtt.MQTT_ERR_SUCCESS, "loop_start")
        # Paho 2.1.0 loop_stop joins without a deadline. Keep a thread handle
        # for bounded join after disconnect, which ends loop_forever itself.
        self.thread = self.client._thread
        check(self.thread is not None, "network loop exited during connection")
        ack = self.event("CONNACK")
        check(ack["code"] == 0 and not ack["session_present"], ack)

    def subscribe(self):
        rc, mid = self.client.subscribe([(topic, 1) for topic in TOPICS])
        self.log.update(subscribe_mid=mid, subscriptions=list(TOPICS))
        check(rc == mqtt.MQTT_ERR_SUCCESS, rc)
        ack = self.event("SUBACK")
        check(ack["mid"] == mid and ack["granted"] == [1] * len(TOPICS), ack)
        self.log["ready_at"] = utc()
        self.ready.set()

    def quiet(self, duration):
        start = time.monotonic()
        self.event(None, duration)
        check(self.client.is_connected() and self.thread.is_alive()
              and not self.overflow.is_set(), "disconnected during quiet period")
        self.log.setdefault("quiet_windows_s", []).append(round(time.monotonic() - start, 4))

    def close(self):
        connected = self.client.is_connected()
        rc = self.client.disconnect()
        if self.thread is not None:
            self.thread.join(TIMEOUT)
        self.log.update(disconnect_rc=int(rc), closed_at=utc(),
                        thread_started=self.thread is not None,
                        thread_alive=bool(self.thread and self.thread.is_alive()),
                        socket_closed=self.client.socket() is None,
                        connected=self.client.is_connected(), overflow=self.overflow.is_set())
        check(not self.log["thread_alive"] and self.log["socket_closed"]
              and not self.log["connected"] and not self.log["overflow"], self.log)
        if self.thread is not None:
            check(connected and rc == mqtt.MQTT_ERR_SUCCESS, "unexpected connection loss")
            ack = self.event("DISCONNECT")
            check(ack["code"] == 0 and not ack["server"], ack)
        check(self.inbox.empty(), "unhandled events at shutdown")


def open_peer(stack, report, role):
    peer = Peer(report, role)
    stack.callback(peer.close)
    peer.open()
    return peer


def no_traffic(report, role):
    with ExitStack() as stack:
        sub = open_peer(stack, report, role)
        sub.subscribe()
        sub.quiet(QUIET)
        sub.log["received_count"] = 0


def exchange(report, records):
    with ExitStack() as stack:
        sub = open_peer(stack, report, "sub")
        sub.subscribe()
        check(sub.ready.wait(TIMEOUT), "subscriber not ready")
        pub = open_peer(stack, report, "pub")
        for topic, (line, data) in records.items():
            sent_at = utc()
            info = pub.client.publish(topic, payload=data, qos=1, retain=False)
            check(info.rc == mqtt.MQTT_ERR_SUCCESS, info.rc)
            msg = sub.event("MESSAGE")
            ack = pub.event("PUBACK")
            info.wait_for_publish(timeout=TIMEOUT)
            check(ack["code"] == 0 and ack["mid"] == info.mid and info.is_published(), ack)
            received = msg.pop("payload")
            sent, got = describe(data), describe(received)
            match = (msg["topic"] == topic and data == received and sent == got
                     and msg["qos"] == 1 and not msg["retain"] and not msg["dup"])
            report["comparisons"].append(dict(
                line=line, equipment_id=TOPICS[topic], topic=topic, sent_at=sent_at,
                sent=sent, sent_qos=1, sent_retain=False, publisher_mid=info.mid,
                received=got, network=msg, published=info.is_published(), match=match))
            check(match, ("mismatch", topic))
        sub.quiet(0.4)
        sub.log["received_count"] = len(report["comparisons"])


def refused(report):
    peer = Peer(report, "refused")
    try:
        peer.open()
    except ConnectionRefusedError as exc:
        peer.log.update(expected_error=type(exc).__name__, errno=exc.errno, reason=str(exc))
    else:
        raise RuntimeError("unexpected connection after shutdown")
    finally:
        peer.close()


def run(report, folder):
    records = samples(report)
    directives = [s.strip() for s in CONF.read_text(encoding="utf-8").splitlines()
                  if s.strip() and not s.strip().startswith("#")]
    check(directives == [f"listener {PORT} {HOST}", "allow_anonymous true",
                         "persistence false", "connection_messages true",
                         "log_dest stderr", "log_type all"], "unsafe or changed config")
    report.update(command=[str(BROKER), "-c", str(CONF), "-v"], config=directives,
                  broker_sha256=digest(BROKER.read_bytes()), cwd=str(folder))
    check(not listeners(), "port already occupied")
    with (folder / "broker.log").open("xb") as log:
        broker = subprocess.Popen(report["command"], cwd=folder, stdout=log,
                                  stderr=subprocess.STDOUT, creationflags=subprocess.CREATE_NO_WINDOW)
        try:
            report["broker_pid"] = broker.pid
            deadline = time.monotonic() + TIMEOUT
            while time.monotonic() < deadline:
                bound = listeners()
                check(broker.poll() is None, "broker startup failed")
                if bound:
                    break
            check(bound == [(f"{HOST}:{PORT}", broker.pid)], ("listener", bound))
            report["listener"] = bound
            no_traffic(report, "before")
            exchange(report, records)
            no_traffic(report, "after")
            check(broker.poll() is None, "broker exited unexpectedly")
        finally:
            # Only terminate this isolated child after closing all test peers.
            try:
                if broker.poll() is None:
                    command = [str(BROKER.with_name("mosquitto_signal.exe")),
                               "-p", str(broker.pid), "shutdown"]
                    report["shutdown_command"] = command
                    subprocess.run(command, check=True, timeout=TIMEOUT,
                                   stdout=log, stderr=subprocess.STDOUT,
                                   creationflags=subprocess.CREATE_NO_WINDOW)
                report["broker_exit"] = broker.wait(timeout=TIMEOUT)
                check(report["broker_exit"] == 0, "abnormal broker exit")
            finally:
                if broker.poll() is None:
                    broker.terminate()
                    report["forced_exit"] = broker.wait(timeout=TIMEOUT)
                report["broker_stopped_at"] = utc()
    report["listeners_after"] = listeners()
    check(not report["listeners_after"], "port not released")
    refused(report)
    report["threads_after"] = [t.name for t in threading.enumerate()
                               if t.name.startswith("paho-mqtt-client-")]
    check(not report["threads_after"], "orphan network threads")
    check(digest(SOURCE.read_bytes()) == report["source_sha256"], "fixture changed")


if __name__ == "__main__":
    output = ROOT / "acceptance/mqtt_p1" / (datetime.now().strftime("%Y%m%d_%H%M%S_")
                                          + uuid.uuid4().hex[:8])
    output.mkdir(parents=True, exist_ok=False)
    result = dict(start=utc(), python=sys.version, paho=version("paho-mqtt"),
                  protocol="3.1.1", callback_api=2, clean_session=True,
                  reconnect_on_failure=False, peers=[], comparisons=[], status="FAIL")
    try:
        run(result, output)
        result["status"] = "PASS"
    except Exception as exc:
        result["error"] = repr(exc)
        raise
    finally:
        result["end"] = utc()
        with (output / "result.json.log").open("x", encoding="utf-8") as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2)
        print(result["status"], output)
