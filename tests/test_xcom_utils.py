"""Tests for XCom utility functions."""

from __future__ import annotations

import pytest

from src.utils.xcom import (
    build_xcom_key,
    decode_xcom_payload,
    encode_xcom_payload,
    extract_model_status,
)


def test_encode_decode_roundtrip() -> None:
    """Test that encoding and decoding produces the original data."""
    data = {"status": "success", "model": "customers", "timing": [1.2, 3.4]}
    encoded = encode_xcom_payload(data)
    decoded = decode_xcom_payload(encoded)
    assert decoded == data


def test_encode_produces_string() -> None:
    """Test that encoding produces a base64 string."""
    encoded = encode_xcom_payload({"key": "value"})
    assert isinstance(encoded, str)
    assert len(encoded) > 0


def test_decode_invalid_payload() -> None:
    """Test that decoding invalid data raises ValueError."""
    with pytest.raises(ValueError, match="Failed to decode"):
        decode_xcom_payload("not-valid-base64-zlib")


def test_extract_model_status_success() -> None:
    """Test extracting status from a well-formed event."""
    event = {
        "data": {
            "run_result": {
                "status": "success",
                "execution_time": 1.23,
            }
        }
    }
    assert extract_model_status(event) == "success"


def test_extract_model_status_error() -> None:
    """Test extracting error status."""
    event = {"data": {"run_result": {"status": "error"}}}
    assert extract_model_status(event) == "error"


def test_extract_model_status_missing_keys() -> None:
    """Test extracting status from event with missing keys."""
    assert extract_model_status({}) is None
    assert extract_model_status({"data": {}}) is None
    assert extract_model_status({"data": {"run_result": {}}}) is None


def test_build_xcom_key() -> None:
    """Test building XCom keys for model unique IDs."""
    assert build_xcom_key("model.my_project.customers") == "nodefinished_model.my_project.customers"
    assert build_xcom_key("test.my_project.not_null") == "nodefinished_test.my_project.not_null"


def test_encode_empty_dict() -> None:
    """Test encoding an empty dictionary."""
    encoded = encode_xcom_payload({})
    decoded = decode_xcom_payload(encoded)
    assert decoded == {}


def test_encode_nested_data() -> None:
    """Test encoding deeply nested data structures."""
    data = {
        "data": {
            "run_result": {
                "status": "success",
                "adapter_response": {"rows_affected": 100},
                "timing": [
                    {"name": "compile", "started_at": "2024-01-01T00:00:00Z"},
                    {"name": "execute", "started_at": "2024-01-01T00:00:01Z"},
                ],
            }
        }
    }
    encoded = encode_xcom_payload(data)
    decoded = decode_xcom_payload(encoded)
    assert decoded == data
    assert extract_model_status(decoded) == "success"
