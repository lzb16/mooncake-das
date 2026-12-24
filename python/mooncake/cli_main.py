"""Command-line reference for Mooncake L4 deployments."""

import argparse
import shutil
import textwrap
from itertools import zip_longest

from .config_reference import CONFIGS

ROLES = {
    "master": "Mooncake Master",
    "client": "Mooncake Client",
    "prefill": "SGLang Prefill",
}
KINDS = {"env": "Environment Variables", "args": "Command-line Arguments"}


def _table(items, width):
    headers = ("Name", "Type", "Default", "Description")
    rows = [(c.name, c.type, c.default, c.description) for c in items]
    name, dtype, default, _ = [max(map(len, col)) for col in zip(headers, *rows)]
    # Keep identifiers intact even on narrow terminals (use less -S to scroll).
    default = min(default, max(12, width // 6))
    widths = (name, dtype, default, max(32, width - name - dtype - default - 6))

    def line(values):
        return "  ".join(v.ljust(w) for v, w in zip(values, widths)).rstrip()

    yield line(headers)
    yield line("-" * w for w in widths)
    for i, row in enumerate(rows):
        if i:
            yield ""
        columns = [textwrap.wrap(v, w, break_on_hyphens=False) for v, w in zip(row, widths)]
        for values in zip_longest(*columns, fillvalue=""):
            yield line(values)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="mooncake")
    commands = parser.add_subparsers(required=True)
    listing = commands.add_parser(
        "list",
        help="List L4 deployment settings",
        epilog="Example: mooncake list env --master --required",
    )
    listing.add_argument("kind", nargs="?", choices=KINDS, help="env: variables; args: startup flags")
    roles = listing.add_mutually_exclusive_group()
    for key, label in ROLES.items():
        roles.add_argument(f"--{key}", dest="role", action="store_const", const=key, help=label)
    requirements = listing.add_mutually_exclusive_group()
    for key in ("required", "optional"):
        requirements.add_argument(
            f"--{key}", dest="requirement", action="store_const", const=key,
            help=f"Show only {key} settings",
        )
    args = parser.parse_args(argv)
    width = shutil.get_terminal_size(fallback=(160, 24)).columns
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
                items = [c for c in CONFIGS if c.kind == kind and c.roles.get(role) == level]
                if items:
                    if found:
                        print()
                    print(f"{label} - {title} [{level.title()} | L4]")
                    print("\n".join(_table(items, width)))
                    found = True
    if not found:
        print("No matching L4 settings.")


if __name__ == "__main__":
    main()
