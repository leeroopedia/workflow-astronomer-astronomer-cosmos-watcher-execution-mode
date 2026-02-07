"""
XCom utility functions for Watcher execution mode.

Provides helpers for encoding, decoding, and inspecting the compressed
XCom payloads used by the producer-consumer communication channel.

The producer pushes per-model completion events as zlib-compressed,
base64-encoded JSON strings. These utilities allow inspection and
debugging of these payloads outside of the Airflow runtime.

Usage:
    from src.utils.xcom import decode_xcom_payload, encode_xcom_payload

    # Decode a compressed XCom value
    data = decode_xcom_payload(compressed_base64_string)

    # Encode data for testing
    encoded = encode_xcom_payload({"status": "success", "unique_id": "model.test"})
"""

from __future__ import annotations

import base64
import json
import logging
import zlib
from typing import Any

logger = logging.getLogger(__name__)


def encode_xcom_payload(data: dict[str, Any]) -> str:
    """
    Encode a dictionary as a zlib-compressed, base64-encoded JSON string.

    This matches the encoding used by DbtProducerWatcherOperator when
    publishing per-model completion events to XCom.

    Args:
        data: Dictionary to encode.

    Returns:
        Base64-encoded string of the zlib-compressed JSON.

    Example:
        >>> encoded = encode_xcom_payload({"status": "success"})
        >>> isinstance(encoded, str)
        True
    """
    json_bytes = json.dumps(data).encode("utf-8")
    compressed = zlib.compress(json_bytes)
    return base64.b64encode(compressed).decode("ascii")


def decode_xcom_payload(encoded: str) -> dict[str, Any]:
    """
    Decode a zlib-compressed, base64-encoded XCom payload.

    This reverses the encoding used by DbtProducerWatcherOperator.

    Args:
        encoded: Base64-encoded string of zlib-compressed JSON.

    Returns:
        Decoded dictionary.

    Raises:
        ValueError: If the payload cannot be decoded.

    Example:
        >>> payload = encode_xcom_payload({"model": "customers", "status": "success"})
        >>> decode_xcom_payload(payload)
        {'model': 'customers', 'status': 'success'}
    """
    try:
        compressed = base64.b64decode(encoded)
        json_bytes = zlib.decompress(compressed)
        return json.loads(json_bytes)
    except Exception as e:
        raise ValueError(f"Failed to decode XCom payload: {e}") from e


def extract_model_status(xcom_event: dict[str, Any]) -> str | None:
    """
    Extract the model execution status from a decoded XCom event.

    The event structure (from DBT_RUNNER mode) contains the status at
    ``data.run_result.status``.

    Args:
        xcom_event: Decoded XCom event dictionary.

    Returns:
        Status string (e.g., "success", "error", "skipped") or None
        if the status field is not found.

    Example:
        >>> event = {"data": {"run_result": {"status": "success"}}}
        >>> extract_model_status(event)
        'success'
    """
    try:
        return xcom_event["data"]["run_result"]["status"]
    except (KeyError, TypeError):
        return None


def build_xcom_key(unique_id: str) -> str:
    """
    Build the XCom key for a model's completion event.

    The producer publishes events under the key
    ``nodefinished_<unique_id>``.

    Args:
        unique_id: The dbt model unique ID (e.g., "model.my_project.customers").

    Returns:
        XCom key string.

    Example:
        >>> build_xcom_key("model.my_project.customers")
        'nodefinished_model.my_project.customers'
    """
    return f"nodefinished_{unique_id}"
