import unittest

from functools import partial
from unittest.mock import patch

from data_connector.runners.rest_runner import (
    run_rest_once,
    ERP_ORDERS_ENDPOINT,
    ALLOWED_REST_ENDPOINTS
)
from data_connector.transport.rest import fetch_rest
from data_connector.parser.rest_json import parse_rest_json

class TestRestRunner(unittest.TestCase):

    #1.测试内容1：非法 endpoint 会被拦截。
    def test_reject_unsupported_endpoint(self):

        # 模拟 SQLiteSink 和 Pipeline
        #把data_connector.runners.rest_runner.SQLiteSink替换成->mock_sink
        #把data_connector.runners.rest_runner.run_pipeline替换成->mock_pipeline
        with patch(
            "data_connector.runners.rest_runner.SQLiteSink"
        ) as mock_sink, patch(
            "data_connector.runners.rest_runner.run_pipeline"
        ) as mock_pipeline:

            #with self.assertRaisesRegex(异常类型, 正则表达式):unittest 提供的断言方法，专门用来捕获并检查异常。
            #检查出没出现ValueError，以及"不支持的REST接口"
            # 使用非法接口调用 Runner
            #-> ：后面是实际要执行的被测代码
            with self.assertRaisesRegex(
                ValueError,
                "不支持的REST接口"
            ):
                run_rest_once(
                    source_id="ERP_01",
                    endpoint="http://127.0.0.1:8001/unknown",
                    record_type="order",
                    db_path="./test.db"
                )

            # 检查 SQLiteSink 没有被初始化
            mock_sink.assert_not_called()

            # 检查 Pipeline 没有被执行
            mock_pipeline.assert_not_called()

    #测试业务2：endpoint 与 record_type 不匹配也会被拦截。检查业务类型不匹配时Runner是否能正确拦截

    def test_reject_mismatched_record_type(self):

    # 模拟 SQLiteSink 和 Pipeline
        with patch(
        "data_connector.runners.rest_runner.SQLiteSink"
        ) as mock_sink, patch(
        "data_connector.runners.rest_runner.run_pipeline"
        ) as mock_pipeline:

        # 预期 Runner 抛出 ValueError
            with self.assertRaisesRegex(
            ValueError,
            "对应的记录类型应为"
            ):
                run_rest_once(
                    source_id="ERP_01",
                    endpoint="http://127.0.0.1:8001/orders",
                    record_type="work_order",
                    db_path="./test.db"
            )

        # 检查 SQLiteSink 没有被初始化
            mock_sink.assert_not_called()

        # 检查 Pipeline 没有被执行
            mock_pipeline.assert_not_called()



    #验证Runner受否正确组装三个模块

    def test_components_are_passed_to_pipeline(self):

        db_path = "./test.db"
        expected_result = [object()]

        # 模拟 SQLiteSink 和 Pipeline
        with patch(
            "data_connector.runners.rest_runner.SQLiteSink"
        ) as mock_sink, patch(
            "data_connector.runners.rest_runner.run_pipeline",
            return_value=expected_result
        ) as mock_pipeline:

            # 调用 Runner
            result = run_rest_once(
                source_id="ERP_01",
                endpoint=ERP_ORDERS_ENDPOINT,
                record_type="order",
                db_path=db_path,
                timeout=3.0
            )

            # 检查 SQLiteSink 初始化参数
            mock_sink.assert_called_once_with(db_path)

            # 检查 Pipeline 被调用一次
            mock_pipeline.assert_called_once()

            # 获取 Pipeline 实际收到的三个参数
            pipeline_kwargs = mock_pipeline.call_args.kwargs

            transport = pipeline_kwargs["transport"]
            parser = pipeline_kwargs["parser"]
            sink = pipeline_kwargs["sink"]

            # 检查 Transport
            self.assertIsInstance(transport, partial)
            self.assertIs(transport.func, fetch_rest)

            self.assertEqual(
                transport.args,
                ("ERP_01", ERP_ORDERS_ENDPOINT)
            )

            self.assertEqual(
                transport.keywords,
                {
                    "allowed_endpoints": ALLOWED_REST_ENDPOINTS,
                    "timeout": 3.0
                }
            )

            # 检查 Parser
            self.assertIsInstance(parser, partial)
            self.assertIs(parser.func, parse_rest_json)

            self.assertEqual(parser.args, ())

            self.assertEqual(
                parser.keywords,
                {"record_type": "order"}
            )

            # 检查 Sink
            self.assertIs(
                sink,
                mock_sink.return_value.save_batch
            )

            # 检查 Runner 是否返回 Pipeline 的结果
            self.assertIs(result, expected_result)

     #第四项限额是数据库连接是否正确关闭

    def test_sink_is_closed_after_pipeline_success(self):

        expected_result = [object()]

        with patch(
            "data_connector.runners.rest_runner.SQLiteSink"
        ) as mock_sink, patch(
            "data_connector.runners.rest_runner.run_pipeline",
            return_value=expected_result
        ) as mock_pipeline:

            result = run_rest_once(
                source_id="ERP_01",
                endpoint=ERP_ORDERS_ENDPOINT,
                record_type="order",
                db_path="./test.db"
            )

            # 检查 Pipeline 正常执行
            mock_pipeline.assert_called_once()

            # 检查数据库连接已经关闭
            mock_sink.return_value.close.assert_called_once_with()

            # 检查返回结果
            self.assertIs(result, expected_result)


            #第五项测试pipeline执行失败时，数据库连接是否仍然关闭

    def test_sink_is_closed_after_pipeline_failure(self):

        with patch(
            "data_connector.runners.rest_runner.SQLiteSink"
        ) as mock_sink, patch(
            "data_connector.runners.rest_runner.run_pipeline",
            side_effect=RuntimeError("pipeline failed")
        ) as mock_pipeline:

            # 预期 Pipeline 抛出 RuntimeError
            with self.assertRaisesRegex(
                RuntimeError,
                "pipeline failed"
            ):
                run_rest_once(
                    source_id="ERP_01",
                    endpoint=ERP_ORDERS_ENDPOINT,
                    record_type="order",
                    db_path="./test.db"
                )

            # 检查 Pipeline 确实执行了一次
            mock_pipeline.assert_called_once()

            # 检查数据库连接仍然关闭了一次
            mock_sink.return_value.close.assert_called_once_with()


