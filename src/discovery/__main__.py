"""Command-line entry point for Discovery."""

import argparse
import json
import os
import re
from importlib.metadata import version

from discovery.fixtures import FixtureError, write_fixtures

DATABASE_URL_VARIABLE = "DISCOVERY_DATABASE_URL"


def _parse_seed(value: str) -> int:
    if re.fullmatch(r"[0-9]+", value) is None:
        raise argparse.ArgumentTypeError("seed must be a decimal integer")
    try:
        return int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("seed is too long") from exc


def main() -> int:
    parser = argparse.ArgumentParser(prog="discovery")
    parser.add_argument("--version", action="version", version=version("discovery"))
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check-config", help="check required settings")
    fixtures = commands.add_parser(
        "fixtures", help="write reproducible Iceberg fixtures"
    )
    fixtures.add_argument("--prefix", required=True)
    fixtures.add_argument("--seed", type=_parse_seed, required=True)
    fixtures.add_argument("--reset", action="store_true")
    args = parser.parse_args()

    if args.command == "fixtures":
        try:
            manifest = write_fixtures(args.prefix, args.seed, reset=args.reset)
        except FixtureError as exc:
            fixtures.error(str(exc))
        print(
            json.dumps(
                {
                    "manifest": str(manifest),
                    "ground_truth": str(manifest.with_name("ground_truth.json")),
                }
            )
        )
        return 0

    if os.environ.get(DATABASE_URL_VARIABLE, "").strip() == "":
        parser.error(f"{DATABASE_URL_VARIABLE} must be set to a non-empty value")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
