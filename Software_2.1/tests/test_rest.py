import unittest
import requests
from datetime import timezone
from unittest.mock import patch

from data_connector.models import RawMessage
from data_connector.transport.rest import fetch_rest


class TestRestTransport(unittest.TestCase):

    def setUp(self):
        self.endpoint = "http://127.0.0.1:8001/orders"
        self.allowed_endpoints = {
            self.endpoint,
            "http://127.0.0.1:8001/mes/work-orders"
        }

    # 测试1：正常HTTP响应
    @patch("data_connector.transport.rest.requests.get")
    def test_success(self, mock_get):
        response = requests.Response()
        response.status_code = 200
        response._content = b'[{"order_id":"ORD-001"}]'
        response.headers["Content-Type"] = "application/json"

        mock_get.return_value = response

        message = fetch_rest(
            source_id="ERP",
            endpoint=self.endpoint,
            allowed_endpoints=self.allowed_endpoints
        )

        self.assertIsInstance(message, RawMessage)
        self.assertEqual(message.source_id, "ERP")
        self.assertEqual(message.protocol, "HTTP")
        self.assertEqual(message.endpoint, self.endpoint)
        self.assertEqual(message.payload, response.content)
        self.assertIsInstance(message.payload, bytes)
        self.assertEqual(message.received_at.tzinfo, timezone.utc)
        self.assertEqual(message.metadata["status_code"], 200)
        self.assertEqual(
            message.metadata["content_type"],
            "application/json"
        )

        mock_get.assert_called_once_with(
            self.endpoint,
            timeout=5.0,
            allow_redirects=False
        )

    # 测试2：拒绝白名单之外的接口
    @patch("data_connector.transport.rest.requests.get")
    def test_forbidden_endpoint(self, mock_get):
        with self.assertRaises(ValueError):
            fetch_rest(
                source_id="ERP",
                endpoint="http://127.0.0.1:8001/simulation/runs",
                allowed_endpoints=self.allowed_endpoints
            )

        mock_get.assert_not_called()

    # 测试3：HTTP 404错误
    @patch("data_connector.transport.rest.requests.get")
    def test_http_error(self, mock_get):
        response = requests.Response()
        response.status_code = 404
        mock_get.return_value = response

        with self.assertRaises(requests.HTTPError):
            fetch_rest(
                source_id="ERP",
                endpoint=self.endpoint,
                allowed_endpoints=self.allowed_endpoints
            )

    # 测试4：拒绝HTTP重定向响应
    @patch("data_connector.transport.rest.requests.get")
    def test_redirect(self, mock_get):
        response = requests.Response()
        response.status_code = 302
        response.headers["Location"] = "/simulation/runs"
        mock_get.return_value = response

        with self.assertRaises(requests.HTTPError):
            fetch_rest(
                source_id="ERP",
                endpoint=self.endpoint,
                allowed_endpoints=self.allowed_endpoints
            )

        mock_get.assert_called_once_with(
            self.endpoint,
            timeout=5.0,
            allow_redirects=False
        )

    # 测试5：HTTP请求超时
    @patch("data_connector.transport.rest.requests.get")
    def test_timeout(self, mock_get):
        mock_get.side_effect = requests.Timeout("请求超时")

        with self.assertRaises(requests.Timeout):
            fetch_rest(
                source_id="ERP",
                endpoint=self.endpoint,
                allowed_endpoints=self.allowed_endpoints,
                timeout=3.0
            )

        mock_get.assert_called_once_with(
            self.endpoint,
            timeout=3.0,
            allow_redirects=False
        )


if __name__ == "__main__":
    unittest.main()