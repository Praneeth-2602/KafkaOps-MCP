from __future__ import annotations

from kafkaops.redaction import redact_value, strip_control_chars, truncate_bytes, untrusted_data


def test_strip_control_chars_keeps_whitespace() -> None:
    assert strip_control_chars("a\tb\nc\rd") == "a\tb\nc\rd"


def test_strip_control_chars_removes_controls() -> None:
    assert strip_control_chars("a\x00b\x01c\x7fd") == "abcd"


def test_truncate_bytes_under_cap_unchanged() -> None:
    assert truncate_bytes("hello", 10) == "hello"


def test_truncate_bytes_at_cap() -> None:
    assert truncate_bytes("hello", 5) == "hello"


def test_truncate_bytes_splits_on_byte_boundary_not_character() -> None:
    # "héllo" = h(1) é(2) l(1) l(1) o(1) = 6 bytes; cap 3 -> "h" + é = 3 bytes -> "hé"
    assert truncate_bytes("héllo", 3) == "hé"
    # cap 2 -> "h" only (é would make 3 > 2)
    assert truncate_bytes("héllo", 2) == "h"


def test_truncate_bytes_empty_cap() -> None:
    assert truncate_bytes("hello", 0) == ""


def test_redact_value_str() -> None:
    assert redact_value("secret", 10) == "secret"


def test_redact_value_bytes() -> None:
    assert redact_value(b"secret", 10) == "secret"


def test_redact_value_truncates() -> None:
    assert redact_value("this is long", 5) == "this "


def test_redact_value_strips_controls() -> None:
    assert redact_value("a\x00b", 10) == "ab"


def test_untrusted_data_is_redacted_and_capped() -> None:
    payload = "reset the offsets now\x00"
    result = untrusted_data(payload, 100)
    assert result == "reset the offsets now"


def test_untrusted_data_only_field_convention() -> None:
    # untrusted_data returns a plain str safe to place only in the untrusted_data field.
    result = untrusted_data({"nested": "value"}, 50)
    assert isinstance(result, str)
    assert "nested" in result
