import unittest

from scripts import load_test


class LoadTestParsingTests(unittest.TestCase):
    # TEST:(unit): Rejects invalid artifact response framing and size.
    def test_validates_artifact_response(self):
        valid = b"HTTP/1.1 200 OK\r\nContent-Length: 2147483648\r\n\r\n"
        load_test.validate_artifact_response(valid, 2_147_483_648)

        for response in (
            b"HTTP/1.1 206 Partial Content\r\nContent-Length: 2147483648\r\n\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n",
            b"HTTP/1.1 200 OK\nContent-Length: 2147483648\n\n",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
        ):
            with self.subTest(response=response), self.assertRaises(ValueError):
                load_test.validate_artifact_response(response, 2_147_483_648)

    # TEST:(unit): Extracts connection and byte counters from metrics.
    def test_parses_server_metrics(self):
        body = (
            "# TYPE artifact_server_active_connections gauge\n"
            "artifact_server_active_connections 1000\n"
            "artifact_server_artifact_bytes_sent_total 4096\n"
            "artifact_server_http_requests_total{status=\"200\"} 1001\n"
        )
        self.assertEqual(
            load_test.parse_server_metrics(body),
            {"active_connections": 1000, "bytes_sent": 4096, "status_200": 1001},
        )

    # TEST:(unit): Canary detects incorrect range bytes and headers.
    def test_validates_range_canary(self):
        valid = (
            b"HTTP/1.1 206 Partial Content\r\n"
            b"Content-Length: 4\r\n"
            b"Content-Range: bytes 0-3/2147483648\r\n\r\n"
        )
        load_test.validate_range_canary(valid, b"abcd", b"abcd", 2_147_483_648)
        for head, body in (
            (valid, b"abce"),
            (valid.replace(b"0-3", b"1-4"), b"abcd"),
            (valid.replace(b"206", b"200"), b"abcd"),
        ):
            with self.subTest(head=head, body=body), self.assertRaises(ValueError):
                load_test.validate_range_canary(head, body, b"abcd", 2_147_483_648)


if __name__ == "__main__":
    unittest.main()
