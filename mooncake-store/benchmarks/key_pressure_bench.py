"""Run on an isolated Linux host with the matching mooncake.store installed."""

import argparse
import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import urlopen


def metrics():
    with urlopen("http://127.0.0.1:9003/metrics", timeout=0.8) as response:
        lines = response.read().decode().splitlines()
    result = {}
    for line in lines:
        if line.startswith(
            (
                "master_key_count ",
                "master_allocated_bytes ",
                "master_dfs_used_bytes ",
                "master_dfs_allocated_bytes ",
                "master_ping_requests_total ",
                "master_ping_failures_total ",
                "mooncake_process_",
                "mooncake_jemalloc_",
            )
        ):
            name, value, *_ = line.split()
            result[name] = float(value)
    if "master_key_count" not in result:
        raise ValueError("missing master_key_count")
    return result


def load(args, pid):
    from mooncake.store import MooncakeDistributedStore, ReplicateConfig

    store = MooncakeDistributedStore()
    if store.setup(
        "127.0.0.1:50071",
        "http://127.0.0.1:8080/metadata",
        args.segment_bytes,
        32 << 20,
        "tcp",
        "",
        "127.0.0.1:50051",
    ):
        raise RuntimeError("store.setup failed")
    value = bytes(args.value_bytes)
    lock = threading.Lock()
    samples = []
    start = time.monotonic()
    stop = start + args.seconds

    def write(worker):
        config = ReplicateConfig()
        config.replica_num = config.dfs_replica_num = 1
        seq = 0
        while time.monotonic() < stop:
            before = time.monotonic_ns()
            code = store.put(f"pressure-{worker}-{seq}", value, config=config)
            elapsed = (time.monotonic_ns() - before) / 1e6
            with lock:
                samples.append((elapsed, code))
            seq += 1

    try:
        with ThreadPoolExecutor(args.workers) as pool:
            jobs = []
            for second in range(args.seconds + args.observe + 1):
                time.sleep(max(0, start + second - time.monotonic()))
                row = {"unix_ms": time.time_ns() // 1000000, "second": second}
                with lock:
                    batch, samples = samples, []
                for line in Path(f"/proc/{pid}/status").read_text().splitlines():
                    if line.startswith("VmRSS:"):
                        row["rss_bytes"] = int(line.split()[1]) * 1024
                try:
                    row.update(metrics())
                except (OSError, ValueError) as error:
                    row["scrape_error"] = str(error)
                if second == 0:
                    jobs = [pool.submit(write, i) for i in range(args.workers)]
                durations = sorted(t for t, _ in batch)
                row["put_ok"] = sum(code == 0 for _, code in batch)
                row["put_failed"] = len(batch) - row["put_ok"]
                if durations:
                    row["p99_ms"] = durations[(len(batch) * 99 - 1) // 100]
                    row["max_ms"] = durations[-1]
                print(json.dumps(row), flush=True)
                for job in jobs:
                    if job.done():
                        job.result()
            for job in jobs:
                job.result()
    finally:
        if hasattr(store, "close"):
            store.close()
        else:
            store.tearDownAll()


def run(args, mode, trial):
    folder = args.output.resolve() / f"{mode}-{trial}"
    root = folder / "dfs"
    root.mkdir(parents=True)
    settings = dict(
        MOONCAKE_ENABLE_DFS="1",
        MOONCAKE_DFS_ALLOCATOR_TYPE="bucket",
        MOONCAKE_DFS_FS_ADAPTER="posix",
        MOONCAKE_DFS_BUCKET_RECOVERY_ENABLED="1",
        MOONCAKE_DFS_ROOT_DIR=str(root),
        MOONCAKE_MASTER_KEY_EVICT_THRESHOLD=str(0 if mode == "rss" else args.keys),
        MOONCAKE_MASTER_RSS_EVICT_THRESHOLD_BYTES=str(
            0 if mode == "keys" else args.rss
        ),
    )
    env = dict(os.environ, **settings)
    cmd = [
        args.master,
        "--rpc_address=127.0.0.1",
        "--rpc_port=50051",
        "--enable_metric_reporting=true",
        "--metrics_host=127.0.0.1",
        "--metrics_port=9003",
        "--enable_http_metadata_server=true",
        "--http_metadata_server_host=127.0.0.1",
        "--http_metadata_server_port=8080",
        f"--rpc_thread_num={args.rpc_threads}",
        f"--handler_worker_thread_num={args.handler_threads}",
        f"--memory_allocator={args.allocator}",
    ]
    (folder / "config.json").write_text(json.dumps([cmd, sys.argv, settings], indent=2))
    with (folder / "master.log").open("w") as log:
        proc = subprocess.Popen(cmd, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            for _ in range(120):
                time.sleep(0.5)
                if proc.poll() is not None:
                    raise RuntimeError(f"Master exited, see {folder}/master.log")
                try:
                    metrics()
                    break
                except (OSError, ValueError):
                    continue
            else:
                raise TimeoutError("metrics unavailable")
            with (folder / "samples.jsonl").open("w") as output:
                subprocess.run(
                    [sys.executable, *sys.argv, "--pid", str(proc.pid)],
                    env=env,
                    stdout=output,
                    check=True,
                    timeout=args.seconds + args.observe + 120,
                )
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
    with (folder / "master.log").open() as log:
        events = [line for line in log if "action=key_pressure_" in line]
    (folder / "events.log").write_text("".join(events))
    if not any("action=key_pressure_finish" in line for line in events):
        print(
            f"{folder}: no completed round, check load and thresholds", file=sys.stderr
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--allocator", required=True)
    for name in ("rpc-threads", "handler-threads", "keys", "rss", "segment-bytes"):
        parser.add_argument("--" + name, type=int, required=True)
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--observe", type=int, default=30)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--value-bytes", type=int, default=4096)
    parser.add_argument("--pid", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if (
        min(
            args.keys,
            args.rss,
            args.seconds,
            args.segment_bytes,
            args.workers,
            args.value_bytes,
            args.observe,
        )
        <= 0
    ):
        parser.error("thresholds, sizes, workers and durations must be positive")
    if args.pid:
        load(args, args.pid)
    else:
        args.output.mkdir(parents=True)
        for mode in ("keys", "rss", "both"):
            for trial in range(1, 4):
                run(args, mode, trial)
