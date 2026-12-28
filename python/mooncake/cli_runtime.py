"""Query and update runtime settings without consulting the offline catalog."""

import math
import sys

from .admin_client import AdminError, MooncakeAdminClient


def register_runtime_commands(commands):
    for action, help_text in (
        ("get", "Read effective Master runtime settings"),
        ("put", "Update one Master runtime setting until restart"),
    ):
        parser = commands.add_parser(action, help=help_text, description=help_text)
        parser.add_argument(
            "-e", "--endpoint", required=True, metavar="HOST:PORT",
            help="Master HTTP management endpoint (--metrics_port, not RPC)",
        )
        parser.add_argument(
            "-n", "--name", required=action == "put",
            help="Exact runtime name; omit on get to list available settings",
        )
        if action == "put":
            parser.add_argument("-v", "--value", required=True, help="New numeric value")
        parser.set_defaults(handler=put if action == "put" else get)


def _table(headers, rows):
    widths = [max(map(len, column)) for column in zip(headers, *rows)]
    for row in [headers, ["-" * width for width in widths], *rows]:
        print("  ".join(cell.ljust(w) for cell, w in zip(row, widths)).rstrip())


def get(args):
    if args.name == "":
        raise AdminError("Expected a non-empty name")
    records = MooncakeAdminClient(args.endpoint).get_config(args.name)
    print(f"Mooncake Master - Runtime Configuration | {args.endpoint}")
    _table(
        ["Name", "Type", "Default", "Current", "Mutable"],
        [
            [r["name"], r["type"], str(r["default"]), str(r["current"]),
             "Yes" if r["mutable"] else "No"]
            for r in records
        ],
    )


_LIMITS = {"uint8": 2**8, "uint32": 2**32, "uint64": 2**64, "int64": 2**63}


def _parse_value(text, dtype):
    try:
        if dtype == "double":
            value = float(text)
            if math.isfinite(value):
                return value
        elif dtype in _LIMITS:
            value = int(text, 10)
            if 0 <= value < _LIMITS[dtype]:
                return value
    except ValueError:
        pass
    raise AdminError(f"Invalid {dtype} value: {text}")


def put(args):
    if not args.name:
        raise AdminError("Expected a non-empty name")
    client = MooncakeAdminClient(args.endpoint)
    record = client.get_config(args.name)[0]
    if not record["mutable"]:
        raise AdminError(f"{args.name} is read-only in the current Master state")
    value = _parse_value(args.value, record["type"])
    if args.name == "DFS_FILTER_MODE" and value not in (0, 1):
        raise AdminError("DFS_FILTER_MODE must be 0 or 1")
    if args.name == "MOONCAKE_DFS_MAX_BUCKET_COUNT" and not 0 < value < 2**31:
        raise AdminError("Bucket count must be between 1 and 2147483647")
    print(f"Mooncake Master - Runtime Update | {args.endpoint}", flush=True)
    if args.name == "MOONCAKE_DFS_MAX_BUCKET_COUNT" and (
        record["current"] == 0 or value < record["current"]
    ):
        print(f"Reducing the bucket limit from {record['current']} to {value} "
              "may trigger cache eviction.", file=sys.stderr)
        if not sys.stdin.isatty() or input("Continue? [y/N] ").strip().lower() != "y":
            raise AdminError("Update cancelled; interactive confirmation required")
    try:
        result = client.put_config(args.name, value)
        observed = client.get_config(args.name)[0]["current"]
    except AdminError as exc:
        raise AdminError(
            f"{exc}. Update not verified; check with get before retrying."
        ) from exc
    if result["current"] != value or observed != value:
        raise AdminError(
            f"{args.name}: requested {value}, acknowledged {result['current']}, "
            f"observed {observed}. The setting may have changed concurrently."
        )
    _table(
        ["Name", "Previous", "Current", "Status"],
        [[args.name, str(result["previous"]), str(observed), "VERIFIED"]],
    )
    print("Verified on Master only. This update does not persist across restarts.")
