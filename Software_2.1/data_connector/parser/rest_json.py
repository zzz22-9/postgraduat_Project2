import json #负责将json数据转换为python对象
from data_connector.models import RawMessage, ParsedRecord #RawMessage是Parser的输入数据结构，ParsedRecord是输出的数据结构


"""定义函数，确定函数需要什么，返回什么"""
def parse_rest_json(
     message: RawMessage,  #ransport返回的RawMessage对象
     *,
     record_type: str  #指明当前采集的业务记录类型
) -> list[ParsedRecord]:   #返回多个parserecord对象组成的列表

    #检查数据类型并解析JSON
    #message.payload在函数定义中声明了，因此message是transport层返回的rawmessage实例，message.payload就是该对象存储的原始数据
    #isinstance()是python内置函数，用于判断对象的数据类型，如果message.payload不是bytes就会执行raise，抛出异常并终止当前函数
    if not isinstance(message.payload,bytes):
        raise TypeError("REST payload 必须是bytes类型")

    data = json.loads(message.payload) #将json格式的字节数据转换为python对象

    if not isinstance(data,list):
        raise ValueError("REST JSON 数据必须为列表")   #json.loads()解析出来的结果不一定是列表

    records: list[ParsedRecord] = []  #创建空列表，用于存放接下来生成的ParsedRecord对象，list[parsedrecord]是类型注释，表示这个列表预期存放parsedrecord类型

    #遍历数据，data包含多条订单，通过for循环每次取出一条订单赋值给item，并检查是否为字典
    for item in data:
        if not isinstance(item, dict):
            raise ValueError("列表中的每条记录必须是字典")

        #实例化ParsedRecord
        #调用RarsedRecord类，创建一个新的对象并赋值给record
        record = ParsedRecord(
            source_id=message.source_id,
            protocol=message.protocol,
            endpoint=message.endpoint,
            received_at=message.received_at,
            data=item,
            record_type=record_type,
            metadata=message.metadata.copy()
        )
        records.append(record)   #把对象添加到列表中
    return records