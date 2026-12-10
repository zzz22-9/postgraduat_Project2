from functools import partial
from pathlib import Path

from data_connector.models import InternalMessage
from data_connector.transport.rest import fetch_rest
from data_connector.parser.rest_json import parse_rest_json
from data_connector.pipeline import run_pipeline
from data_connector.sink.sqlite_sink import SQLiteSink


# Minimal Factory HTTP 服务地址
MINIMAL_FACTORY_BASE_URL = "http://127.0.0.1:8001"


# ERP 订单接口
ERP_ORDERS_ENDPOINT = (
    f"{MINIMAL_FACTORY_BASE_URL}/orders"
)

# MES 工单接口
MES_WORK_ORDERS_ENDPOINT = (
    f"{MINIMAL_FACTORY_BASE_URL}/mes/work-orders"
)


# REST 接口与业务记录类型的映射
REST_ENDPOINT_RECORD_TYPES = {
    ERP_ORDERS_ENDPOINT: "order",
    MES_WORK_ORDERS_ENDPOINT: "work_order"
}

# REST 只读接口白名单
ALLOWED_REST_ENDPOINTS = frozenset(
    REST_ENDPOINT_RECORD_TYPES
)


def run_rest_once(
        source_id: str,
        endpoint: str,
        record_type: str,
        db_path: str | Path,
        timeout:float = 5.0
)-> list[InternalMessage]:


    #检查接口是否在映射表中
    if endpoint not in REST_ENDPOINT_RECORD_TYPES:
        raise ValueError(f"不支持的REST接口：{endpoint}")

    #获取该接口对应的业务记录类型
    expected_record_type = REST_ENDPOINT_RECORD_TYPES[endpoint]

    #检查业务记录类型是否匹配
    if record_type != expected_record_type:
        raise ValueError(
            f"接口{endpoint}对应的记录类型应为"
            f"{expected_record_type},实际收到{record_type}"
        )
    

    #装配Transport
    #partial规定要提前绑定参数的函数以及参数名称
    transport = partial(
        fetch_rest,
        source_id,
        endpoint,
        allowed_endpoints= ALLOWED_REST_ENDPOINTS,
        timeout = timeout
    )

    #装配Parser
    parser = partial(
        parse_rest_json,
        record_type = record_type
    )

    #初始化SQLiteSink
    sink = SQLiteSink(db_path)

    #执行pipeline
    try:
        return run_pipeline(
            transport=transport,
            parser = parser,
            sink = sink.save_batch
        )
    finally:
        sink.close()