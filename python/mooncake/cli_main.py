"""Command-line reference for Mooncake CPU and DFS replicas."""

import argparse
import os
import shutil
import sys
import textwrap
from itertools import zip_longest

from .admin_client import AdminError
from .cli_runtime import register_runtime_commands
from .config_reference_l3 import L3_CONFIGS
from .config_reference_l4 import L4_CONFIGS

BACKENDS = {"l3": L3_CONFIGS, "l4": L4_CONFIGS}

ROLES = {
    "master": "Mooncake Master",
    "client": "Standalone Mooncake Client",
    "embedded-client": "Embedded Mooncake Client",
}
KINDS = {"env": "Environment Variables", "args": "Command-line Arguments"}


def _style(text, code, color):
    return f"\033[{code}m{text}\033[0m" if color else text


def _table(items, width, color=False):
    headers = ("Name", "Type", "Default", "Description")
    rows = [(c.name, c.type, c.default, c.description) for c in items]
    name, dtype, default, _ = [max(map(len, col)) for col in zip(headers, *rows)]
    # Keep identifiers intact even on narrow terminals (use less -S to scroll).
    default = min(default, max(12, width // 6))
    widths = (name, dtype, default, max(32, width - name - dtype - default - 6))

    def line(values):
        return "  ".join(v.ljust(w) for v, w in zip(values, widths)).rstrip()

    yield _style(line(headers), "1;36", color)
    yield _style(line("-" * w for w in widths), "36", color)
    for i, row in enumerate(rows):
        if i:
            yield ""
        columns = [textwrap.wrap(v, w, break_on_hyphens=False) for v, w in zip(row, widths)]
        for values in zip_longest(*columns, fillvalue=""):
            yield line(values)


def _use_color():
    return (
        sys.stdout.isatty()
        and not os.getenv("NO_COLOR")
        and os.getenv("TERM") != "dumb"
    )


def main(argv=None):
    parser = argparse.ArgumentParser(prog="mooncake")
    commands = parser.add_subparsers(required=True)
    listing = commands.add_parser(
        "list",
        help="List CPU and DFS replica settings",
        epilog="Example: mooncake list env -b l3 -r embedded-client --required",
    )
    listing.add_argument(
        "kind", nargs="?", choices=KINDS, help="env: variables; args: startup flags"
    )
    listing.add_argument(
        "-b", "--backend", choices=BACKENDS,
        metavar="{" + ", ".join(BACKENDS) + "}",
        help="l3: CPU replicas and common settings; l4: DFS additions only.",
    )
    listing.add_argument(
        "-r", "--role", choices=ROLES,
        metavar="{" + ", ".join(ROLES) + "}",
        help="master, standalone client or embedded-client",
    )
    requirements = listing.add_mutually_exclusive_group()
    for key in ("required", "optional"):
        requirements.add_argument(
            f"--{key}", dest="requirement", action="store_const", const=key,
            help=f"Show only {key} settings",
        )
    register_runtime_commands(commands)
    args = parser.parse_args(argv)
    if hasattr(args, "handler"):
        try:
            return args.handler(args)
        except (AdminError, EOFError) as exc:
            parser.exit(1, f"Error: {exc}\n")
    width = shutil.get_terminal_size(fallback=(160, 24)).columns
    groups = [
        (key.upper(), configs) for key, configs in BACKENDS.items()
        if not args.backend or args.backend == key
    ]
    color = _use_color()
    found = False
    for role, label in ROLES.items():
        if args.role and args.role != role:
            continue
        for kind, title in KINDS.items():
            if args.kind and args.kind != kind:
                continue
            for level in ("required", "optional"):
                if args.requirement and args.requirement != level:
                    continue
                for backend, configs in groups:
                    items = [
                        c for c in configs
                        if c.kind == kind and c.roles.get(role) == level
                    ]
                    if not items:
                        continue
                    if found:
                        print("\n")
                    heading = f"{label} - {title} [{backend} | {level.title()}]"
                    print(_style(heading, "1;32", color))
                    print("\n".join(_table(items, width, color)))
                    found = True
    if not found:
        print("No matching replica settings.")


if __name__ == "__main__":
    main()
