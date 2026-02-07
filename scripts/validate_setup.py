#!/usr/bin/env python3
"""
Validate the environment and configuration for Watcher execution mode.

Checks that all prerequisites are met: dbt CLI, astronomer-cosmos,
dbt Runner API, and configuration validity. Reports results with
actionable messages for any issues found.

Usage:
    python scripts/validate_setup.py
    python scripts/validate_setup.py --config config/default.yaml
    python scripts/validate_setup.py --help
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/default.yaml",
        help="Path to the YAML configuration file (default: config/default.yaml)",
    )
    args = parser.parse_args()

    from src.utils.validation import validate_environment

    print("\n=== Watcher Execution Mode - Environment Validation ===\n")

    results = validate_environment(args.config)

    if results["passed"]:
        print("  Passed:")
        for check in results["passed"]:
            print(f"    [OK] {check}")

    if results["warnings"]:
        print("\n  Warnings:")
        for warning in results["warnings"]:
            print(f"    [!!] {warning}")

    print()

    if results["warnings"]:
        print("  Some checks produced warnings. Review the messages above.")
        print("  The workflow may still work depending on your setup.\n")
    else:
        print("  All checks passed. Environment is ready for Watcher mode.\n")


if __name__ == "__main__":
    main()
