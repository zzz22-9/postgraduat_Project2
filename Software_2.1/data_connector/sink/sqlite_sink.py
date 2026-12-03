import sqlite3    #连接数据库、执行sql
import json         #将字典序列化为json文本
from pathlib import Path  #管理数据库文件路径
from datetime import datetime, timezone  #将时间统一转化为UTC时间
from data_connector.models import InternalMessage  #声明sink接收的数据结构
from collections.abc import Iterable   #从标准库中导入Iterable可迭代对象


 #定义SQLiteSink类，用于将数据写入SQLite数据库，它需要反复向同一个数据库写入数据
class SQLiteSink:
    #把SQL提取为类属性，方便不同的方法使用一份SQL，不用重复定义
    _INSERT_SQL = """
        INSERT INTO internal_messages(
            message_id,
            source_id,
            protocol,
            endpoint,
            received_at,
            raw_data,
            object_hint,
            context,
            metadata,
            source_timestamp,
            source_time_field,
            schema_version
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """
    "负责统一内部消息的SQLite持久化存储"
    def __init__(self, db_path: str| Path):
        #保存数据库文件路径，因为SQLiteSink类的实例化需要指定数据库文件路径sqlitesink需要保存自己的状态，后续初始化数据库和写入消息都需要使用这个路径
        # db_path: str |path 表示调用者可以传入字符串路径，也可以传入Path对象

        self.db_path = Path(db_path)
        #path(db_path)则将两种输入同意转换为Path对象 
        #Path是Python标准库pathlib中专门用于处理文件系统路径的类，字符串只能描述路径，而Path对象还提供操作路径的方法


        #创建数据库所在目录
        self.db_path.parent.mkdir(parents=True, exist_ok=True)  #mkdir()用于创建目录，parents=True表示如果父目录不存在就创建父目录，exist_ok=True表示如果目录已经存在就不报错

        #初始化数据库并创建数据表 ，

        #sqlite3.connect()用于建立数据库连接执行时如果指定的数据库文件不存在就创捷，存在就连接已有数据库，它返回一个connection对象
        #告诉sqlite3.connect()应该连接哪个数据库文件
         #timeout=5.0表示如果数据库文件被其他进程占用，当前进程会等待5秒钟，如果5秒钟后仍然无法获取数据库连接，就会抛出异常
        self.connection = sqlite3.connect(      
            self.db_path,          
            timeout = 5.0           
        )

        try:
            #开启WAL日志模式
            journal_mode = self.connection.execute(
                "PRAGMA journal_mode=WAL"
            ).fetchone()[0]
            #execute()执行SQL语句后会返回一个cursor对象，我们可以通过fetchone获取SQL的执行结果
            #journal_mode是一个元组，fetchone()[0]获取元组的第一个元素，即WAL模式的状态，最后赋值给journal_mode


            #检查WAL日志模式是否成功开启
            if journal_mode.lower()!="wal":
                raise RuntimeError("数据库WAL模式开启失败")

                        # 创建统一内部消息数据表
            self.connection.execute("""
                CREATE TABLE IF NOT EXISTS internal_messages (
                    message_id TEXT PRIMARY KEY NOT NULL
                        CHECK (length(trim(message_id)) > 0),
                    source_id TEXT NOT NULL,
                    protocol TEXT NOT NULL,
                    endpoint TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    raw_data TEXT NOT NULL,
                    object_hint TEXT NOT NULL,
                    context TEXT NOT NULL,
                    metadata TEXT NOT NULL,
                    source_timestamp TEXT,
                    source_time_field TEXT,
                    schema_version TEXT NOT NULL
                )
            """)
            #if not exists: 如果表已经存在就不创建，避免重复创建报错
            #text类型用于存储字符串，primary key表示message_id是主键，not null表示不能为空，check约束用于检查message_id去掉空格后长度是否大于0




            
        #初始化失败时的处理
        except BaseException:
        # 初始化失败时关闭数据库连接
            self.connection.close()
            raise

        #except BaseException: 捕获所有异常，包括系统退出和键盘中断等，确保在任何异常情况下都能关闭数据库连接，避免资源泄漏
        #self.connection.close() 关闭数据库连接，释放资源
        #raise 重新抛出异常，让调用者知道初始化失败，并可以根据需要进行处理

        
    @staticmethod
    def _json_text(data: dict) -> str:
        # 检查最外层数据是否为字典
        if not isinstance(data, dict):
            raise TypeError("待序列化的数据必须为字典")

        # 递归检查内部数据
        def check(value):
            if isinstance(value, dict):
                for key, item in value.items():
                    if not isinstance(key, str):
                        raise TypeError("JSON 字典键必须为字符串")
                    check(item)

            elif isinstance(value, list):
                for item in value:
                    check(item)

            elif type(value) not in (
                str, int, float, bool, type(None)
            ):
                raise TypeError(
                    f"不支持的 JSON 数据类型：{type(value).__name__}"
                )

        # 执行数据类型检查
        check(data)

        # 将字典转换为 JSON 文本
        return json.dumps(
            data,
            ensure_ascii=False,
            allow_nan=False
        )



    #检查时间是否存在，检查时间是否合法，拒绝不带时区的datetime，将时间统一转换成utc字符串
    @staticmethod
    def _datetime_text(value: datetime | None) -> str | None:
        # 时间不存在时，返回 None
        if value is None:
            return None

        # 检查是否为 datetime 类型
        if not isinstance(value, datetime):
            raise TypeError("时间必须为 datetime 类型")

        # 检查是否包含时区信息
        if value.utcoffset() is None:
            raise ValueError("时间必须包含时区信息")

        # 转换为 UTC，并统一保留六位微秒
        return value.astimezone(timezone.utc).isoformat(
            timespec="microseconds"
        )   

    def _message_values(self, message: InternalMessage)->tuple:
        """将InternalMessage转换为数据库所需的12个参数"""
        #检查输入类型
        if not isinstance(message, InternalMessage):
            raise TypeError("message必须是InternalMessage实例")
        # 提取并转换 12 个字段
        values = (
            message.message_id,
            message.source_id,
            message.protocol,
            message.endpoint,
            self._datetime_text(message.received_at),
            self._json_text(message.raw_data),
            self._json_text(message.object_hint),
            self._json_text(message.context),
            self._json_text(message.metadata),
            self._datetime_text(message.source_timestamp),
            message.source_time_field,
            message.schema_version,
        )

        return values









    def save(self, message: InternalMessage)->None:
        """保存一条内部消息"""
        #单条消息作为只有一个元素的元组
        #交给save_batch统一处理
        self.save_batch((message,))



    def save_batch(
            self,
            messages:Iterable[InternalMessage]  #表示messages是一个可以逐个遍历、且元素为InternalMessage的对象
    )-> None:
        #在一个事务中批量保存内部消息
        #第一步：将所有消息转换为数据库参数
        values_batch = [
            self._message_values(message)
            for message in messages
        ]

        #第二步：如果没有消息，直接返回
        if not values_batch:
            return

        #第三步

        #开始事务并执行数据库写入
        #开始事务，事务：开始写入->执行insert->确认提交
        try:
            self.connection.execute("BEGIN IMMEDIATE")
            #begin ommediate表示立即开始一个写事务，并提前申请写入所需的锁

            self.connection.executemany(self._INSERT_SQL,values_batch)
            #执行数据库写入，sql负责描述操作，values负责提供数据
            self.connection.execute("COMMIT")
            #提交事务

        #写入失败时回滚事务
        except BaseException:
            if self.connection.in_transaction:
                self.connection.execute("ROLLBACK")
            raise
        #失败就回滚，回滚后把错误继续交给调用者处理
        """调用关系
        单条写入save(message)->save_batch((message,))->
        批量写入save_batch([message_A,message_B,message_C])->
        _message_values():逐条提取和转换12个字段->
        executemany执行批量sql

        """
    #关闭数据库
    def close(self) -> None:
        self.connection.close()
