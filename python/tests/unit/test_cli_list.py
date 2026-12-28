import io
import os
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

from mooncake.cli_main import main
from mooncake.config_reference_l3 import L3_CONFIGS
from mooncake.config_reference_l4 import L4_CONFIGS

CONFIGS = L3_CONFIGS + L4_CONFIGS


class ListTest(unittest.TestCase):
    def query(self, *args, width=160):
        out = io.StringIO()
        with patch.dict(os.environ, COLUMNS=str(width)), redirect_stdout(out):
            main(["list", *args])
        return out.getvalue()

    def test_terminal_colors(self):
        args = ("env", "-b", "l4", "-r", "master")
        plain = self.query(*args)
        self.assertNotIn("\033", plain)
        out = io.StringIO()
        out.isatty = lambda: True
        with patch.dict(os.environ, TERM="xterm", NO_COLOR="", COLUMNS="160"), redirect_stdout(out):
            main(["list", *args])
            lines = out.getvalue().splitlines()
            for text, raw in zip(lines, plain.splitlines()):
                if raw.startswith("Mooncake Master"):
                    self.assertEqual(text, f"\033[1;32m{raw}\033[0m")
                elif raw.startswith("Name"):
                    self.assertEqual(text, f"\033[1;36m{raw}\033[0m")
                elif raw.startswith("---"):
                    self.assertEqual(text, f"\033[36m{raw}\033[0m")
                else:
                    self.assertEqual(text, raw)
            os.environ["NO_COLOR"] = "1"
            out.seek(0)
            out.truncate()
            main(["list", *args])
            self.assertEqual(out.getvalue(), plain)

    def test_catalog(self):
        output = self.query()
        seen = set()
        for item in CONFIGS:
            self.assertIn(item.name, output)
            self.assertTrue(item.roles and item.description and item.default)
            for role, level in item.roles.items():
                self.assertIn(role, ("master", "client", "embedded-client"))
                self.assertIn(level, ("required", "optional"))
                self.assertNotIn((role, item.name), seen)
                seen.add((role, item.name))
        self.assertNotIn("MC_STORE_DFS_PREFETCH_ARENA_SIZE_BYTES", output)
        self.assertIn("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", output)

    def test_replica_scope(self):
        output = self.query()
        for name in (
            "FASTOKENS_BPE_THREADS",
            "SGLANG_MOONCAKE_FINAL_POLL_TIMEOUT_MS",
            "--disable-overlap-schedule",
            "--disaggregation-transfer-backend",
            "MC_DISABLE_HIP",
        ):
            self.assertNotIn(name, output)

    def test_backend_filters(self):
        master = self.query("args", "--backend", "l3", "--role", "master")
        self.assertIn("--rpc_port", master)
        self.assertNotIn("--enable_offload", master)
        storage = self.query("args", "-b", "l3", "-r", "client", "--required")
        self.assertIn("--global_segment_size", storage)
        self.assertNotIn("--enable-unified-cache-external-linker", storage)
        l3 = self.query("env", "-b", "l3", "-r", "embedded-client")
        l4 = self.query("env", "-b", "l4", "-r", "embedded-client")
        self.assertIn("MOONCAKE_GLOBAL_SEGMENT_SIZE", l3)
        self.assertNotIn("MOONCAKE_GLOBAL_SEGMENT_SIZE", l4)
        self.assertIn("MOONCAKE_DFS_FORCE_ONE_REPLICA", l4)
        self.assertNotIn("MOONCAKE_DFS_FORCE_ONE_REPLICA", l3)
        for name in (
            "MC_STORE_CLIENT_METRIC",
            "SGLANG_MOONCAKE_LOCAL_BUFFER_SIZE",
            "--unified-cache-external-linker-backend",
        ):
            self.assertIn(name, self.query("-b", "l3", "-r", "embedded-client"))
            self.assertNotIn(name, self.query("-b", "l4", "-r", "embedded-client"))
            self.assertEqual(self.query("-r", "embedded-client").count(name), 1)

    def test_section_spacing(self):
        output = self.query("-b", "l4", "-r", "embedded-client")
        title = "Embedded Mooncake Client - Environment Variables"
        self.assertTrue(output.startswith(title))
        self.assertIn("\n\n\n" + title + " [L4 | Optional]", output)
        self.assertNotIn("L3/L4", output)

    def test_combined_filters(self):
        output = self.query("env", "-r", "master", "--required")
        self.assertIn("MOONCAKE_ENABLE_DFS", output)
        self.assertNotIn("MOONCAKE_DFS_ALIGNMENT", output)
        self.assertNotIn("--enable_offload", output)
        self.assertNotIn("Embedded Mooncake Client", output)
        output = self.query("args", "-r", "client")
        self.assertIn("--enable_offload", output)
        self.assertNotIn("Mooncake Master -", output)
        self.assertNotIn("Environment Variables", output)
        self.assertIn("No matching", self.query("args", "-r", "client", "--optional"))

    def test_bucket_recovery_warning(self):
        output = self.query("env", "-b", "l4", "-r", "master", "--optional")
        row = output.split("MOONCAKE_DFS_BUCKET_RECOVERY_ENABLED", 1)[1].split("\n\n")[0]
        text = " ".join(row.split())
        self.assertIn("startup cleanup deletes existing bucket files", text)
        self.assertIn("new buckets do not write .meta files", text)

    def test_mount_allowlist_roles(self):
        for role in ("master", "embedded-client"):
            output = self.query("env", "-b", "l4", "-r", role, "--optional")
            self.assertIn("MOONCAKE_DFS_ALLOWED_FS_TYPES", output)
            self.assertIn("nfs4", output)

    def test_shared_roles(self):
        required = self.query("env", "-b", "l4", "-r", "embedded-client", "--required")
        self.assertRegex(required, r"MC_STORE_MEMCPY\s+bool\s+auto\s+Set to 1\.")
        client = self.query("env", "-r", "client")
        for name in ("MC_STORE_MEMCPY", "MOONCAKE_DFS_FORCE_ONE_REPLICA",
                     "MOONCAKE_OFFLOAD_ENABLED", "MC_STORE_DFS_READ_TRACE"):
            self.assertNotIn(name, client)
        pool = "MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES"
        standalone = self.query("env", "-r", "client", "--required")
        self.assertIn(pool, standalone)
        self.assertIn("Set to 0.", standalone)
        self.assertIn(pool, self.query("env", "-r", "embedded-client", "--optional"))
        self.assertNotIn(pool, self.query("env", "-r", "embedded-client", "--required"))
        output = self.query("env", "-r", "embedded-client", "--optional")
        self.assertNotIn("FASTOKENS_BPE_THREADS", output)
        self.assertIn("MOONCAKE_DFS_BATCH_READ_THREADS", output)

    def test_explicit_deployment_settings(self):
        heartbeat = "MOONCAKE_OFFLOAD_DFS_HEARTBEAT_INTERVAL_SECONDS"
        self.assertIn(heartbeat, self.query("env", "-r", "master", "--required"))
        for role in ("master", "client", "embedded-client"):
            required = self.query("env", "--role", role, "--required")
            optional = self.query("env", "--role", role, "--optional")
            for suffix in ("ALLOCATOR_TYPE", "ROOT_DIR", "FS_ADAPTER"):
                name = f"MOONCAKE_DFS_{suffix}"
                self.assertIn(name, required)
                self.assertNotIn(name, optional)

    def test_deployment_roles(self):
        expected = {
            "master": (
                "MOONCAKE_DFS_READY_BUCKET_COUNT",
                "MOONCAKE_DFS_BUCKET_CREATE_CONCURRENCY",
                "MOONCAKE_DFS_BUCKET_ALLOCATION_TIMEOUT_MS",
                "MOONCAKE_DFS_BATCH_TIMEOUT_FIXED_MS",
            ),
            "embedded-client": (
                "MOONCAKE_DFS_BATCH_GET_TIMEOUT_MS",
                "MOONCAKE_DFS_BATCH_PUT_TIMEOUT_MS",
                "MOONCAKE_DFS_BATCH_GET_MAX_INFLIGHT_BATCHES",
                "MOONCAKE_DFS_BATCH_GET_MAX_INFLIGHT_BYTES",
                "MC_STORE_DFS_H2D_STREAMS",
                "MC_STORE_DFS_WRITE_THREADS",
                "MC_STORE_DFS_WRITE_ARENA_WAIT_MS",
            ),
        }
        for role, names in expected.items():
            for name in names:
                matches = [item.roles for item in CONFIGS if item.name == name]
                self.assertEqual(matches, [{role: "optional"}], name)

    def test_wrapping(self):
        lines = self.query("args", "-b", "l4", "-r", "embedded-client", width=110).splitlines()
        self.assertEqual(lines[1].split(), ["Name", "Type", "Default", "Description"])
        self.assertTrue(all(len(line) <= 110 for line in lines))
        start = lines[1].index("Description")
        text = " ".join(line[start:] for line in lines[3:] if line)
        for item in L4_CONFIGS:
            if item.kind == "args" and "embedded-client" in item.roles:
                self.assertIn(item.description, text)

    def test_conflicts(self):
        for pair in [("-r", "sglang"), ("-b", "l5"), ("--required", "--optional")]:
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as err:
                self.query(*pair)
            self.assertEqual(err.exception.code, 2)
