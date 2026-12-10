import requests    #向最小工厂发送HTTP请求
from datetime import datetime, timezone
from data_connector.models import RawMessage   #将采集到的数据封装成公共数据结构
from collections.abc import Set

#确定输入，确定调用者应该提供什么信息
def fetch_rest(
        source_id: str,
        endpoint: str,          #请求地址
        *,                    # *表示后面的参数必须通过参数名称传入
    allowed_endpoints: Set[str], #允许访问的接口合集
    timeout: float = 5.0        #请求超时时间
) -> RawMessage:  
    
    if endpoint not in allowed_endpoints:
        raise ValueError(f"禁止访问接口：{endpoint}")


    """发送HTTP请求
    requests.get()函数用于向指定的URL发送GET请求，并返回一个Response对象。该对象包含了服务器返回的响应数据，包括状态码、响应头和响应体等信息。
    reponse shiyige response类的实例对象，里面包含服务器返回的信息
    timeout = timeout,左边是requests.get()函数的参数，右边是fetch_rest()函数的参数
    allowed_redirects = False,表示不允许重定向，如果服务器要求我们跳转到另外一个未授权的地址，requests不会自动发送新的请求"""
    response = requests.get(
        endpoint,
        timeout=timeout,
        allow_redirects=False
    )
    
    """检查HTTP相应是否正常
    response.raise_for_status()方法用于检查HTTP响应的状态码是否表示请求成功。如果状态码表示请求失败（例如4xx或5xx），该方法会抛出一个HTTPError异常，包含有关错误的详细信息。"""
    response.raise_for_status()
    
    if response.status_code != 200:
        raise requests.HTTPError(
            f"非预期状态码：{response.status_code}",
            response=response
        )  #函数预期返回的类型

    """将采集到到数据转换为RawMessage对象
    之前在models.py定义了RawMessage类，现在实例化一个RawMessage对象，并将该对象返回给调用者。
    """
    return RawMessage(
        source_id=source_id,
        protocol="HTTP",
        endpoint=endpoint,
        received_at=datetime.now(timezone.utc),
        payload=response.content,
        metadata={
            "status_code": response.status_code,
            "content_type":response.headers.get("Content-Type"),
        }
    )