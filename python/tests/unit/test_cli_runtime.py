import io
import json
import threading
import unittest
from contextlib import redirect_stderr, redirect_stdout
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from mooncake.admin_client import AdminError, MooncakeAdminClient
from mooncake.cli_main import main


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def respond(self, data, status=200):
        self.send_response(status)
        self.end_headers()
        self.wfile.write(json.dumps(data).encode())

    def do_GET(self):
        self.server.calls.append("GET")
        parsed = urlsplit(self.path)
        if parsed.path != "/api/v1/config":
            return self.respond({}, 404)
        name = parse_qs(parsed.query).get("name", [None])[0]
        if name and name not in self.server.rows:
            return self.respond({"error_message": "Unknown runtime name"}, 404)
        rows = list(self.server.rows.values()) if not name else [self.server.rows[name]]
        self.respond({"success": True, "role": "master", "configs": rows})

    def do_PUT(self):
        self.server.calls.append("PUT")
        if self.path != "/api/v1/config":
            return self.respond({}, 404)
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        name, value = data["name"], data["value"]
        row = self.server.rows[name]
        old = row["current"]
        if not isinstance(value, (float, int)) or value < 0:
            return self.respond({"error_message": "Invalid value"}, 400)
        if self.server.apply:
            row["current"] = value
        self.respond({"success": True, "name": name, "previous": old,
                      "current": value, "persistent": False})


class RuntimeTest(unittest.TestCase):
    def setUp(self):
        server = self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.endpoint = f"127.0.0.1:{server.server_port}"
        server.calls = []
        server.apply = True
        server.rows = {
            name: dict(name=name, type=dtype, default=default, current=current,
                       mutable=writable, backend="l4")
            for name, dtype, default, current, writable in (
                ("DFS_FILTER_MODE", "uint8", 0, 1, True),
                ("MOONCAKE_DFS_READY_BUCKET_COUNT", "int64", 4, 0, False),
                ("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "double", 0.9, 0.8, True),
                ("MOONCAKE_DFS_MAX_BUCKET_COUNT", "int64", 256, 128, True),
            )
        }
        worker = threading.Thread(target=server.serve_forever, args=(0.01,))
        worker.start()
        self.addCleanup(server.server_close)
        self.addCleanup(worker.join)
        self.addCleanup(server.shutdown)

    def run_cli(self, *args, code=0):
        out = io.StringIO()
        with redirect_stdout(out), redirect_stderr(out):
            if code:
                with self.assertRaises(SystemExit) as exc:
                    main(args)
                self.assertEqual(exc.exception.code, code)
            else:
                main(args)
        return out.getvalue()

    def test_get_live_and_default(self):
        output = self.run_cli("get", "--endpoint", self.endpoint)
        self.assertIn(self.endpoint, output)
        self.assertRegex(output, r"MOONCAKE_DFS_MAX_BUCKET_COUNT\s+int64\s+256\s+128\s+Yes")
        self.assertIn("No", output)
        single = self.run_cli("get", "-e", self.endpoint, "--name=DFS_FILTER_MODE")
        self.assertNotIn("MAX_BUCKET_COUNT", single)
        self.assertRegex(single, r"DFS_FILTER_MODE\s+uint8\s+0\s+1")

    def test_put_and_readback(self):
        output = self.run_cli("put", "-e", self.endpoint, "-n",
                              "MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "-v", "0.85")
        self.assertEqual(self.server.calls, ["GET", "PUT", "GET"])
        self.assertRegex(output, r"0.8\s+0.85\s+VERIFIED")
        self.assertIn("restart", output)

    def test_failed_verification_does_not_retry(self):
        self.server.apply = False
        output = self.run_cli("put", "-e", self.endpoint, "-n", "DFS_FILTER_MODE",
                              "-v", "0", code=1)
        self.assertIn("observed 1", output)
        self.assertNotIn("VERIFIED", output)
        self.assertEqual(self.server.calls.count("PUT"), 1)

    def test_invalid_requests_do_not_write(self):
        for name, value in [("DFS_FILTER_MODE", "1.1"), ("DFS_FILTER_MODE", "256"),
                            ("MOONCAKE_DFS_READY_BUCKET_COUNT", "1"),
                            ("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "nan")]:
            self.run_cli("put", "-e", self.endpoint, "-n", name, "-v", value, code=1)
        output = self.run_cli("get", "-e", self.endpoint, "-n", "unknown", code=1)
        self.assertIn("Unknown runtime name", output)
        self.assertNotIn("PUT", self.server.calls)

    def test_shrink_requires_confirmation(self):
        args = ("put", "-e", self.endpoint, "-n", "MOONCAKE_DFS_MAX_BUCKET_COUNT",
                "-v", "64")
        with patch("sys.stdin.isatty", return_value=False):
            self.run_cli(*args, code=1)
        self.assertNotIn("PUT", self.server.calls)
        with patch("sys.stdin.isatty", return_value=True), patch("builtins.input", return_value="y"):
            self.assertIn("VERIFIED", self.run_cli(*args))

    def test_lost_write_response_is_unverified(self):
        with patch.object(Handler, "do_PUT", lambda handler: handler.connection.close()):
            error = self.run_cli(
                "put", "-e", self.endpoint, "-n", "DFS_FILTER_MODE", "-v", "0", code=1
            )
        self.assertIn("Update not verified", error)

    def test_reject_wrong_record(self):
        self.server.rows["DFS_FILTER_MODE"]["name"] = "OTHER"
        error = self.run_cli(
            "put", "-e", self.endpoint, "-n", "DFS_FILTER_MODE", "-v", "0", code=1
        )
        self.assertIn("Invalid configuration record", error)
        self.assertEqual(self.server.calls, ["GET"])

    def test_required_arguments(self):
        self.run_cli("get", code=2)
        self.run_cli("put", "-e", self.endpoint, "-n", "DFS_FILTER_MODE", code=2)
        self.run_cli("get", "-e", self.endpoint, "-r", "master", code=2)

    def test_endpoint_validation(self):
        for endpoint in ("localhost", "host:0", "localhost:65536", "user@host:80",
                         "host:80/path", "http://host:80"):
            with self.assertRaises(AdminError):
                MooncakeAdminClient(endpoint)
        self.assertEqual(MooncakeAdminClient("[::1]:9014").host, "::1")
