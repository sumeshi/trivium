"""Exercise the local WebDriver transport independently of a browser."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Thread
import unittest
from unittest.mock import Mock, patch

from row_navigation import WebView


class WebDriverTransportTests(unittest.TestCase):
    def driver(self):
        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True

            def setup(self):
                super().setup()
                self.server.connections += 1

            def do_POST(self):
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                self.server.calls.append(self.path)
                if self.path == "/drop-response":
                    self.close_connection = True
                    return
                self.send_response(500 if self.path == "/error" else 200)
                if self.path == "/close":
                    self.send_header("Connection", "close")
                value = {"error": "No matching rows"} if self.path == "/result" else self.path
                if self.path == "/session":
                    value = {"sessionId": "owned"}
                body = json.dumps({"value": value}).encode()
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.calls = []
        server.connections = 0
        Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def test_session_uses_the_native_port_and_releases_the_app_if_delete_fails(self):
        driver, native = self.driver(), self.driver()
        web = WebView(driver.server_port)
        app = Mock(capabilities={})
        web.start_session(app, native.server_port)
        self.assertEqual(driver.calls, ["/session"])
        self.assertIn("/session/owned/window/rect", native.calls)
        with self.assertRaisesRegex(AssertionError, "DELETE /session/owned"):
            web.close_session()
        app.close.assert_called_once_with()
        self.assertIsNone(web.application)
        self.assertIsNone(web.session)
        self.assertIsNone(web.connection.sock)

    def test_reuses_one_socket_until_the_driver_closes_it_or_the_port_changes(self):
        first = self.driver()
        second = self.driver()
        web = WebView(first.server_port)
        for _ in range(64):
            self.assertEqual(web.request("POST", "/observe", {}), "/observe")
        self.assertEqual(web.request("POST", "/close", {}), "/close")
        self.assertEqual(first.connections, 1)
        self.assertEqual(web.request("POST", "/observe", {}), "/observe")
        self.assertEqual(first.connections, 2)
        previous = web.connection
        web.set_port(second.server_port)
        self.assertIsNone(previous.sock)
        self.addCleanup(web.connection.close)
        self.assertEqual(web.request("POST", "/new-driver", {}), "/new-driver")
        self.assertEqual(second.calls, ["/new-driver"])

    def test_never_replays_a_mutation_after_sending_it_and_preserves_driver_errors(self):
        server = self.driver()
        web = WebView(server.server_port)
        self.addCleanup(web.connection.close)
        with self.assertRaises(ConnectionError):
            web.request("POST", "/drop-response", {"action": "click"})
        with self.assertRaisesRegex(AssertionError, 'WebDriver POST /error: .*"value"'):
            web.request("POST", "/error", {})
        self.assertEqual(web.request("POST", "/result", {}), {"error": "No matching rows"})
        self.assertEqual(server.calls, ["/drop-response", "/error", "/result"])

    def test_retries_only_windows_address_in_use_before_sending(self):
        server = self.driver()
        web = WebView(server.server_port)
        self.addCleanup(web.connection.close)
        busy = OSError("local address in use")
        busy.winerror = 10048
        connect = web.connection.connect

        def connect_after_one_failure():
            if attempt.call_count == 1:
                raise busy
            connect()

        with patch.object(web.connection, "connect", side_effect=connect_after_one_failure) as attempt, \
                patch("row_navigation.time.sleep"):
            self.assertEqual(web.request("POST", "/click", {}), "/click")
            self.assertEqual(attempt.call_count, 2)
        web.connection.close()
        for failure, count in [(busy, 3), (ConnectionRefusedError(), 1)]:
            with self.subTest(failure=failure), patch.object(web.connection, "connect", side_effect=failure) as attempt, \
                    patch("row_navigation.time.sleep"), self.assertRaises(type(failure)) as raised:
                web.request("POST", "/click", {})
            self.assertIs(raised.exception, failure)
            self.assertEqual(attempt.call_count, count)
        self.assertEqual(server.calls, ["/click"])
