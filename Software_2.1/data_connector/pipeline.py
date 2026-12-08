from collections.abc import Callable, Iterable
#callable 表示一个可调用对象，通常是函数
from data_connector.models import (
    RawMessage,
    ParsedRecord,
    InternalMessage
)

from data_connector.normalizer import normalize
#规定 Pipeline 与外部模块之间的输入输出契约，而不是实现数据处理本身。
from data_connector.validator import validate 

def run_pipeline(
    transport: Callable[[], RawMessage],                #Callable[[], RawMessage] 表示不需要传入参数，调用后返回 RawMessage。transport是一个不需要参数，调用后返回RawMessage的函数
    parser: Callable[[RawMessage], Iterable[ParsedRecord]],  #表示调用Parser时，需要传入一个RawMessage对象，调用后返回一个可以遍历的ParsedRecord集合
    sink: Callable[[Iterable[InternalMessage]], None]           #sink 是一个接收 InternalMessage 集合、负责保存数据、不需要返回结果的可调用对象。
) -> list[InternalMessage]:

    #1.调用Transport，获取原始数据
    raw_message = transport()

    #2.调用Parser，解析原始数据
    records = parser(raw_message)

    # 3. 创建列表，保存标准化后的消息
    messages: list[InternalMessage] = []     #它的作用是创建一个空列表，用于保存 Normalizer 生成的所有 InternalMessage。

    #4.遍历Parser返回的每条记录
    for record in records:
        #4.调用Normalizer，生成统一内部消息
        message = normalize(record)

        #5.校验内部消息
        validate(message)

        #6.收集校验通过的消息
        messages.append(message)

    sink(messages)

    return messages
