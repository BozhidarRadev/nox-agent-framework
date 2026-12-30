"""Command-line entry point for local runtime inspection."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from nox_agent.config import load_config
from nox_agent.errors import ConfigurationError, NoxError
from nox_agent.orchestrator import Orchestrator


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="nox-agent",
        description="NOX Agent Framework runtime utilities",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    validate = sub.add_parser("validate-config", help="Validate a TOML configuration file")
    validate.add_argument("path", type=Path)

    sub.add_parser("version", help="Print the framework version")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "version":
            from nox_agent import __version__

            print(__version__)
            return 0
        if args.command == "validate-config":
            config = load_config(args.path)
            print(json.dumps({"ok": True, "log_level": config.log_level, "max_restarts": config.max_restarts}))
            return 0
    except (ConfigurationError, NoxError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    except OSError as error:
        print(f"error: unable to read configuration: {error}", file=sys.stderr)
        return 2
    parser.error(f"Unknown command {args.command}")
    return 2


def run() -> None:
    raise SystemExit(main())


# Imported by examples that want a configured orchestrator without extra wiring.
def create_orchestrator(config_path: str | None = None) -> Orchestrator:
    config = load_config(config_path) if config_path else load_config()
    return Orchestrator(config)
