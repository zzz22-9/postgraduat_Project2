from datetime import datetime 

#导入需要校验的数据结构
from data_connector.models import   InternalMessage

def validate(message: InternalMessage)-> None:    #message：接收normalizer生成的消息对象      Internalmessage声明期待接收的数据类型  None声明函数不反悔新的数据   # 1.检查传入的数据是否为InternalMessage 对象
    #检查对象类型，isinstance是python的内置函数，用于判断一个对象是否属于指定类型
    if not isinstance(message, InternalMessage):   #之前的normalizer需要创建一个新对象，validator只需要检查对象是否合法
        raise TypeError("输入必须为InternalMessage 类型")

    # 2.依次检查四个消息身份字段
    
    #括号里的四个字符串组成了一个元组，for循环依次取出其中的每个字符串
    for field_name in (
        "message_id",
        "source_id",
        "protocol",
        "endpoint"
    ):
        #根据字段名称获取message对象中对应的属性值
        value = getattr(message, field_name)  #getattr用于根据字符串动态获取对象的属性值

        #检查属性值是否为字符串，以及是否为空
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field_name}必须为非空字符串")




    #校验数据接收时间
    #检查received_at是否为datetime对象
    if not isinstance(message.received_at, datetime):
        raise ValueError("received_at必须是datetime类型")

    #检查接收时间是否包含有效的时区信息
    if message.received_at.utcoffset() is None:     #utcoffset()用于获取当前时间与utc标准时间之间的偏移量
        raise ValueError("received_at 必须包含时区信息")
     #校验原系统的业务时间
     #如果源时间不存在
    if message.source_timestamp is None:
        #那么对应的时间字段名称也必须不存在
        if message.source_time_field is not None:
            raise ValueError("源时间为空时，source_time_field也必须为空")

    #如果源时间存在
    else:
        #检查源时间的数据类型
        if not isinstance(message.source_timestamp, datetime):
            raise ValueError("source_timestamp必须为datetime类型")

        #检查源时间是否包含时区信息
        if message.source_timestamp.utcoffset() is None:
            raise ValueError("source_timestamp必须包含时区信息")

        # 检查源时间对应的字段名称是否合法
        if (
            not isinstance(message.source_time_field, str)
            or not message.source_time_field.strip()
        ):
            raise ValueError("source_time_field 必须为非空字符串")

    #业务数据和对象提示校验
    #校验raw_data、object_hint context metadata
    for field_name in (
        "raw_data",
        "object_hint",
        "context",
        "metadata"
    ):
        #根据属性名称获取对应的属性值
        value = getattr(message, field_name)

        #四个字段都必须为字典类型
        if not isinstance(value, dict):
            raise ValueError(f"{field_name}必须为字典类型")

        #原始业务数据不能为空

    if not message.raw_data:
            raise ValueError("raw_data不能为空")

        #校验object_hint

     # 6. 校验 object_hint
    # 允许 object_hint 为空字典
    # 如果不为空，则必须同时包含 object_type 和 object_id
    if message.object_hint:

        # 依次检查对象类型和对象编号
        for key in ("object_type", "object_id"):

            # 根据字段名称获取对应的值
            value = message.object_hint.get(key)

            # 必须存在、必须是字符串、不能是空字符串
            if not isinstance(value, str) or not value.strip():
                raise ValueError(
                    f"object_hint 中的 {key} 必须为非空字符串"
                )

            # 7. 校验内部消息的数据契约版本
    # 当前 Data Connector 仅支持 1.0 版本
    if message.schema_version != "1.0":
        raise ValueError(
            f"不支持的消息版本：{message.schema_version}"
        )

    