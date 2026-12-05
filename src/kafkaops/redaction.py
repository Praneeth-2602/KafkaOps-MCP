"""Redaction and size-capping for untrusted message payloads and headers.

Message payloads and headers are treated as untrusted input (Sec 7.1):
control characters are stripped, output is truncated to a byte cap, and the
only field that may carry them is ``untrusted_data``. These helpers are the
sole producers of ``untrusted_data`` content; callers must never place raw
payload bytes in any other result field.
"""

from __future__ import annotations

import re

# Control characters except tab (0x09), newline (0x0A), and carriage return (0x0D).
_CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


def strip_control_chars(text: str) -> str:
    """Remove control characters other than common whitespace."""
    return _CONTROL_CHARS.sub("", text)


def truncate_bytes(text: str, max_bytes: int) -> str:
    """Truncate ``text`` to at most ``max_bytes`` UTF-8 bytes without splitting a character."""
    if max_bytes < 0:
        return ""
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    cut = encoded[:max_bytes]
    # Decode tolerantly, dropping a trailing partial multi-byte character.
    return cut.decode("utf-8", errors="ignore")


def redact_value(value: object, max_bytes: int) -> str:
    """Coerce ``value`` to a safe, size-capped string for ``untrusted_data``."""
    if isinstance(value, str):
        text = value
    elif isinstance(value, bytes):
        text = value.decode("utf-8", errors="replace")
    else:
        text = str(value)
    return truncate_bytes(strip_control_chars(text), max_bytes)


def untrusted_data(payload: object, max_bytes: int) -> str:
    """Return ``payload`` redacted into the ``untrusted_data`` field only.

    This is the single producer of ``untrusted_data`` content. Callers must
    place its return value only in a field named ``untrusted_data`` and never
    embed raw payload bytes in suggestions, keys, or free text.
    """
    return redact_value(payload, max_bytes)
