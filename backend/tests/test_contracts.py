from __future__ import annotations

from datetime import date
import hashlib

import pytest

from app.contracts import canonical_json, derive_effect_key, hash_value, parse_agent_ref


def test_canonical_json_sorts_nested_keys_and_escapes_unicode() -> None:
    # Arrange
    value = {"z": "café", "a": {"β": [2, 1], "a": True}}

    # Act
    encoded = canonical_json(value)

    # Assert
    assert encoded == '{"a":{"a":true,"\\u03b2":[2,1]},"z":"caf\\u00e9"}'


def test_canonical_json_uses_string_fallback_for_non_json_values() -> None:
    # Arrange
    value = {"date": date(2026, 1, 2)}

    # Act
    encoded = canonical_json(value)

    # Assert
    assert encoded == '{"date":"2026-01-02"}'


def test_hash_value_is_sha256_of_canonical_json() -> None:
    # Arrange
    value = {"b": [2], "a": "✓"}
    expected = hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()

    # Act
    digest = hash_value(value)

    # Assert
    assert digest == expected
    assert digest == hash_value({"a": "✓", "b": [2]})


@pytest.mark.parametrize(
    ("left", "right"),
    [
        ({"value": 1}, {"value": "1"}),
        ({"value": "é"}, {"value": "e\u0301"}),
        ({"a": 1, "b": 2}, {"a": 1, "b": 3}),
        ([1, 2], [2, 1]),
    ],
)
def test_hash_value_is_sensitive_to_value_type_unicode_and_order(
    left: object, right: object
) -> None:
    # Arrange/Act
    left_digest = hash_value(left)
    right_digest = hash_value(right)

    # Assert
    assert left_digest != right_digest


@pytest.mark.parametrize(
    ("reference", "expected"),
    [
        ("agent@1", ("agent", 1)),
        ("agent@blue@27", ("agent@blue", 27)),
        ("agent-β@3", ("agent-β", 3)),
    ],
)
def test_parse_agent_ref_accepts_positive_integer_revisions(
    reference: str, expected: tuple[str, int]
) -> None:
    # Arrange/Act
    parsed = parse_agent_ref(reference)

    # Assert
    assert parsed == expected


@pytest.mark.parametrize(
    ("reference", "message"),
    [
        ("agent", "agent must use the form"),
        ("@1", "agent must use the form"),
        ("agent@", "agent revision must be an integer"),
        ("agent@nope", "agent revision must be an integer"),
        ("agent@1.5", "agent revision must be an integer"),
        ("agent@0", "agent revision must be positive"),
        ("agent@-2", "agent revision must be positive"),
    ],
)
def test_parse_agent_ref_rejects_malformed_references(
    reference: str, message: str
) -> None:
    # Arrange/Act/Assert
    with pytest.raises(ValueError, match=message):
        parse_agent_ref(reference)


def test_derive_effect_key_is_stable_for_the_same_identity() -> None:
    # Arrange
    identity = ("tenant-a", "run-a", "node-a", "publish")

    # Act
    first = derive_effect_key(*identity)
    second = derive_effect_key(*identity)

    # Assert
    assert first == second == hash_value(list(identity))
    assert len(first) == 64


@pytest.mark.parametrize("changed_index", range(4))
def test_derive_effect_key_is_distinct_for_every_identity_component(
    changed_index: int,
) -> None:
    # Arrange
    identity = ["tenant-a", "run-a", "node-a", "publish"]
    changed = identity.copy()
    changed[changed_index] = "different"

    # Act
    original_key = derive_effect_key(*identity)
    changed_key = derive_effect_key(*changed)

    # Assert
    assert changed_key != original_key
