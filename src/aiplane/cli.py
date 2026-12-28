"""The `aiplane` console script. Only `--version` for now; services start through their own entrypoints."""
from __future__ import annotations

import argparse
import sys

from . import get_version


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="aiplane", description="Portable AI platform components.")
    parser.add_argument("--version", action="store_true", help="print the version and exit")
    args = parser.parse_args(argv)
    if args.version:
        print(f"aiplane {get_version()}")
        return 0
    parser.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
