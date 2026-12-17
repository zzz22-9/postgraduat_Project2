"""使用服务级 API 取得服务器实际修订的周期、队列和监控项结果。"""
import asyncio
import logging
from datetime import UTC, datetime
from time import monotonic

from asyncua import Client, ua

from data_connector.models import RawMessage
from data_connector.opcua_config import DEVICE, NODES, URI, Station

log = logging.getLogger(__name__)


async def subscribe(station: Station, generation, offer, ready):
    client = Client(station.url, timeout=3, watchdog_intervall=1)
    lost = asyncio.Event()
    seen = set()
    handles = dict(enumerate(NODES, 1))
    last_publish = monotonic()

    async def disconnected(error):
        log.warning("connection lost %r", error)
        lost.set()

    def publish(result):
        nonlocal last_publish
        last_publish = monotonic()
        message = result.NotificationMessage
        if not message.NotificationData:
            log.info("keepalive generation=%s", generation)
        for change in message.NotificationData:
            if isinstance(change, ua.StatusChangeNotification):
                log.warning("subscription status %s", change.Status)
                lost.set()
                return
            for item in change.MonitoredItems:
                node = handles.get(item.ClientHandle)
                if node is None:
                    log.error("unknown handle %s", item.ClientHandle)
                    lost.set()
                    return
                offer(RawMessage(DEVICE, "OPC-UA", station.url, datetime.now(UTC), item.Value, {
                    "node_id": node, "namespace_uri": URI, "generation": generation,
                    "subscription_id": result.SubscriptionId, "sequence": message.SequenceNumber,
                    "initial": node not in seen,
                }))
                seen.add(node)

    client.connection_lost_callback = disconnected
    try:
        await client.connect()
    except asyncio.CancelledError:
        # 握手中取消时还没有可关闭的完整会话。
        client.disconnect_socket()
        raise
    try:
        namespaces = await client.get_namespace_array()
        if namespaces[2:3] != [URI]:
            raise ValueError(f"ns=2 不匹配 {namespaces}")
        requests = []
        for handle, name in handles.items():
            node = client.get_node(name)
            actual = await node.read_data_type_as_variant_type()
            if actual.name != NODES[name]:
                raise ValueError(f"{name} 声明类型不匹配 {actual}")
            requests.append(ua.MonitoredItemCreateRequest(
                ItemToMonitor=ua.ReadValueId(NodeId=node.nodeid, AttributeId=ua.AttributeIds.Value),
                MonitoringMode=ua.MonitoringMode.Reporting,
                RequestedParameters=ua.MonitoringParameters(ClientHandle=handle, SamplingInterval=0,
                                                           QueueSize=64, DiscardOldest=True)))
        session = client.uaclient.session
        sub = await session.create_subscription(ua.CreateSubscriptionParameters(
            RequestedPublishingInterval=station.publishing_ms, PublishingEnabled=False,
            RequestedLifetimeCount=60, RequestedMaxKeepAliveCount=3), publish)
        results = await session.create_monitored_items(ua.CreateMonitoredItemsParameters(
            SubscriptionId=sub.SubscriptionId, TimestampsToReturn=ua.TimestampsToReturn.Both,
            ItemsToCreate=requests))
        ids = set()
        for name, item in zip(NODES, results, strict=True):
            item.StatusCode.check()
            ids.add(item.MonitoredItemId)
            log.info("%s %s id=%d sampling_ms=%s queue=%s", name, NODES[name],
                     item.MonitoredItemId, item.RevisedSamplingInterval, item.RevisedQueueSize)
        if len(ids) != len(NODES):
            raise ValueError("重复的监控项编号")
        # 避免只有部分监控项成功时提前写入首值。
        enabled, = await session.set_publishing_mode(ua.SetPublishingModeParameters(
            PublishingEnabled=True, SubscriptionIds=[sub.SubscriptionId]))
        enabled.check()
        log.info("subscribed generation=%d requested_ms=%d %s", generation, station.publishing_ms, sub)
        ready()
        # Publish 空保活也算活跃。另由 Client 自带 watchdog 探测会话。
        window = 3 * sub.RevisedPublishingInterval * sub.RevisedMaxKeepAliveCount / 1000 + 2
        while not lost.is_set():
            try:
                await asyncio.wait_for(lost.wait(), window)
            except TimeoutError:
                if monotonic() - last_publish >= window:
                    raise TimeoutError("订阅保活超时") from None
        raise ConnectionError("会话或订阅中断")
    finally:
        # CloseSession(deleteSubscriptions=True) 同时取消本会话的 Publish 循环。
        await client.disconnect()
