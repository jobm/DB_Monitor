"""Regression tests for W2-9: At-rest encryption and HMAC integrity."""

from __future__ import annotations

import pytest

from db_monitor.core.crypto import (
    compute_hmac,
    decrypt_value,
    encrypt_value,
    generate_encryption_secret,
    verify_hmac,
)


def test_encrypt_decrypt_round_trip() -> None:
    """encrypt_value followed by decrypt_value returns the original."""
    secret = generate_encryption_secret()
    plaintext = "broker-position-42"
    ciphertext = encrypt_value(plaintext, secret)
    assert ciphertext != plaintext
    assert decrypt_value(ciphertext, secret) == plaintext


def test_different_secrets_produce_different_ciphertexts() -> None:
    """The same plaintext encrypted with different keys differs."""
    plaintext = "position-100"
    secret_a = generate_encryption_secret()
    secret_b = generate_encryption_secret()
    ct_a = encrypt_value(plaintext, secret_a)
    ct_b = encrypt_value(plaintext, secret_b)
    assert ct_a != ct_b


def test_decrypt_with_wrong_secret_raises() -> None:
    """Decrypting with a different secret must fail."""
    secret_a = generate_encryption_secret()
    secret_b = generate_encryption_secret()
    ciphertext = encrypt_value("secret-data", secret_a)
    with pytest.raises(Exception):
        decrypt_value(ciphertext, secret_b)


def test_hmac_verify_round_trip() -> None:
    """compute_hmac followed by verify_hmac returns True."""
    secret = generate_encryption_secret()
    value = "checkpoint-position"
    mac = compute_hmac(value, secret)
    assert verify_hmac(value, mac, secret) is True


def test_hmac_tamper_detection() -> None:
    """verify_hmac returns False for a tampered value."""
    secret = generate_encryption_secret()
    value = "checkpoint-position"
    mac = compute_hmac(value, secret)
    assert verify_hmac("tampered-value", mac, secret) is False


def test_generate_encryption_secret_is_usable() -> None:
    """generate_encryption_secret produces a key that works with encrypt/decrypt."""
    secret = generate_encryption_secret()
    ciphertext = encrypt_value("test-value", secret)
    assert decrypt_value(ciphertext, secret) == "test-value"
