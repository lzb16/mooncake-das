import io
import os
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

from mooncake.cli_main import main
from mooncake.config_reference import CONFIGS


class ListTest(unittest.TestCase):
    def query(self, *args, width=160):
        out = io.StringIO()
        with patch.dict(os.environ, COLUMNS=str(width)), redirect_stdout(out):
            main(["list", *args])
        return out.getvalue()

    def test_catalog(self):
        output = self.query()
        seen = set()
        for item in CONFIGS:
            self.assertIn(item.name, output)
            self.assertTrue(item.roles and item.description and item.default)
            for role, level in item.roles.items():
                self.assertIn(role, ("master", "client", "prefill"))
                self.assertIn(level, ("required", "optional"))
                self.assertNotIn((role, item.name), seen)
                seen.add((role, item.name))
        self.assertNotIn("MC_STORE_DFS_PREFETCH_ARENA_SIZE_BYTES", output)
        self.assertIn("MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", output)

    def test_combined_filters(self):
        output = self.query("env", "--master", "--required")
        self.assertIn("MOONCAKE_ENABLE_DFS", output)
        self.assertNotIn("MOONCAKE_DFS_ALIGNMENT", output)
        self.assertNotIn("--enable_offload", output)
        self.assertNotIn("Prefill -", output)
        output = self.query("args", "--client")
        self.assertIn("--enable_offload", output)
        self.assertNotIn("Mooncake Master -", output)
        self.assertNotIn("Environment Variables", output)
        self.assertIn("No matching", self.query("args", "--client", "--optional"))

    def test_shared_roles(self):
        self.assertIn("MC_STORE_MEMCPY", self.query("env", "--prefill", "--required"))
        client = self.query("env", "--client")
        for name in ("MC_STORE_MEMCPY", "MOONCAKE_DFS_FORCE_ONE_REPLICA",
                     "MOONCAKE_OFFLOAD_ENABLED", "MC_STORE_DFS_READ_TRACE"):
            self.assertNotIn(name, client)
        pool = "MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES"
        standalone = self.query("env", "--client", "--required")
        self.assertIn(pool, standalone)
        self.assertIn("Set to 0.", standalone)
        self.assertIn(pool, self.query("env", "--prefill", "--optional"))
        self.assertNotIn(pool, self.query("env", "--prefill", "--required"))
        output = self.query("env", "--prefill", "--optional")
        self.assertIn("FASTOKENS_BPE_THREADS", output)
        self.assertIn("MOONCAKE_DFS_BATCH_READ_THREADS", output)

    def test_explicit_deployment_settings(self):
        heartbeat = "MOONCAKE_OFFLOAD_DFS_HEARTBEAT_INTERVAL_SECONDS"
        self.assertIn(heartbeat, self.query("env", "--master", "--required"))
        for role in ("master", "client", "prefill"):
            required = self.query("env", f"--{role}", "--required")
            optional = self.query("env", f"--{role}", "--optional")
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
            "prefill": (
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
        lines = self.query("args", "--prefill", width=110).splitlines()
        self.assertEqual(lines[1].split(), ["Name", "Type", "Default", "Description"])
        self.assertTrue(all(len(line) <= 110 for line in lines))
        start = lines[1].index("Description")
        text = " ".join(line[start:] for line in lines[3:] if line)
        for item in CONFIGS:
            if item.kind == "args" and "prefill" in item.roles:
                self.assertIn(item.description, text)

    def test_conflicts(self):
        for pair in [("--master", "--client"), ("--required", "--optional")]:
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as err:
                self.query(*pair)
            self.assertEqual(err.exception.code, 2)
