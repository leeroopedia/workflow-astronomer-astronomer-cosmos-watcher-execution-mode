#!/usr/bin/env python3
"""
Inspect compressed XCom payloads from Watcher mode.

Utility script for decoding and inspecting the zlib-compressed,
base64-encoded XCom values pushed by the producer operator. Useful
for debugging model completion events.

Usage:
    python scripts/inspect_xcom.py --encode '{"status": "success"}'
    python scripts/inspect_xcom.py --decode "eJyrVkpMT..."
    python scripts/inspect_xcom.py --help
"""

from __future__ import annotations

import argparse
import json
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
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--encode",
        type=str,
        metavar="JSON",
        help="Encode a JSON string to compressed XCom format",
    )
    group.add_argument(
        "--decode",
        type=str,
        metavar="BASE64",
        help="Decode a compressed XCom payload to JSON",
    )
    args = parser.parse_args()

    from src.utils.xcom import decode_xcom_payload, encode_xcom_payload

    if args.encode:
        try:
            data = json.loads(args.encode)
        except json.JSONDecodeError as e:
            print(f"Invalid JSON: {e}", file=sys.stderr)
            sys.exit(1)

        encoded = encode_xcom_payload(data)
        print(f"\nEncoded payload ({len(encoded)} chars):")
        print(encoded)
        print()

    elif args.decode:
        try:
            decoded = decode_xcom_payload(args.decode)
        except ValueError as e:
            print(f"Decode error: {e}", file=sys.stderr)
            sys.exit(1)

        print("\nDecoded payload:")
        print(json.dumps(decoded, indent=2))

        # Try to extract model status
        from src.utils.xcom import extract_model_status

        status = extract_model_status(decoded)
        if status:
            print(f"\nModel status: {status}")
        print()


if __name__ == "__main__":
    main()
