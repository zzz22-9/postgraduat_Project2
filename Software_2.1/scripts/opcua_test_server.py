"""仅供本地验收。按 stdin 场景指令独立更新，不读客户端状态。"""
import asyncio
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

from asyncua import Server, ua

from data_connector.opcua_config import NODES, URI, Station

ROOT = Path(__file__).resolve().parents[3] / "Project 2/.task_work/p1_local_20261123"
RUN = ROOT / "proof/runs/SIM-16fd703a885b47fe8f929107e94aeafa"
OVERLOAD = ROOT / "worktree/minimal_factory/synthetic_signals/generated_v1/cnc_overload.jsonl"


def rows(path):
    with path.open(encoding="utf8") as stream:
        for line in stream:
            yield json.loads(line)


def report(event, **fields):
    print(json.dumps(dict(at=datetime.now(UTC).isoformat(), event=event, **fields)), flush=True)


async def serve(port, mode):
    frame = list(rows(RUN / "protocol_messages.jsonl"))[1]["payload"]["nodes"]
    assert [(n["node_id"], n["data_type"]) for n in frame] == list(NODES.items())
    samples = [r["metrics"]["current_a"] for r in rows(RUN / "telemetry.jsonl")
               if r["protocol"] == "OPC-UA"]
    overload = next(rows(OVERLOAD))
    server = Server()
    await server.init()
    server.set_endpoint(Station(port).url)
    server.set_security_policy([ua.SecurityPolicyType.NoSecurity])
    ns = await server.register_namespace(URI)
    if ns != 2:
        raise ValueError(ns)
    nodes = []
    for item in frame:
        if mode == "missing" and item is frame[-1]:
            break
        name = item["node_id"]
        node = await server.nodes.objects.add_variable(
            ua.NodeId.from_string(name), ua.QualifiedName(name.split(".")[-1], ns),
            item["value"], varianttype=ua.VariantType[item["data_type"]])
        nodes.append(node)

    async def write(i, value, code=0):
        kind = ua.VariantType[frame[i]["data_type"]]
        stamp = datetime.now(UTC)
        await nodes[i].write_value(ua.DataValue(ua.Variant(value, kind), ua.StatusCode(code),
                                               SourceTimestamp=stamp))
        report("write", node=frame[i]["node_id"], value=str(value), code=code, source=stamp.isoformat())

    async with server:
        report("ready", frame=frame, run=str(RUN), overload=str(OVERLOAD))
        while command := (await asyncio.to_thread(sys.stdin.readline)).strip():
            if command == "stop":
                break
            if command == "stream":
                for value in samples[1:121]:
                    await write(0, value)
                    await asyncio.sleep(.065)
            elif command == "burst":
                for value in samples[121:241]:
                    await write(0, value)
            elif command == "faults":
                for i, key in enumerate(("current_a", "temperature_c", "load_percent")):
                    await write(i, overload[key], ua.StatusCodes.BadOutOfRange)
                await write(3, overload["alarm_code"])
                await asyncio.sleep(.25)
                await write(1, overload["temperature_c"], ua.StatusCodes.Uncertain)
                await write(0, float("nan"))
                await asyncio.sleep(.25)
                await write(0, samples[241])
            elif command == "same":
                await write(0, frame[0]["value"])
            elif command == "recovered":
                await write(0, samples[300])
            else:
                raise ValueError(command)
            report("done", command=command)


if __name__ == "__main__":
    asyncio.run(serve(int(sys.argv[1]), sys.argv[2]))
