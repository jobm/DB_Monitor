"""At-rest encryption and HMAC integrity for sensitive fields.

Provides symmetric encryption (Fernet) and HMAC-SHA256 integrity
checksums for fields such as checkpoint broker positions that must
be encrypted at rest.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os

from cryptography.fernet import Fernet, InvalidToken

_ENCODING = "utf-8"


def _derive_key(material: str) -> bytes:
    """Derive a 32-byte Fernet key from secret material using SHA-256."""
    digest = hashlib.sha256(material.encode(_ENCODING)).digest()
    return base64.urlsafe_b64encode(digest)


def _get_fernet(secret: str) -> Fernet:
    """Build a Fernet instance from a secret string."""
    return Fernet(_derive_key(secret))


def encrypt_value(plaintext: str, secret: str) -> str:
    """Encrypt a string value using Fernet symmetric encryption.

    Returns a base64-encoded ciphertext token.
    """
    fernet = _get_fernet(secret)
    token = fernet.encrypt(plaintext.encode(_ENCODING))
    return token.decode(_ENCODING)


def decrypt_value(ciphertext: str, secret: str) -> str:
    """Decrypt a Fernet ciphertext token back to plaintext."""
    fernet = _get_fernet(secret)
    token = fernet.decrypt(ciphertext.encode(_ENCODING))
    return token.decode(_ENCODING)


def compute_hmac(value: str, secret: str) -> str:
    """Compute an HMAC-SHA256 integrity checksum for a value."""
    return hmac.new(
        secret.encode(_ENCODING),
        value.encode(_ENCODING),
        hashlib.sha256,
    ).hexdigest()


def verify_hmac(value: str, expected_hmac: str, secret: str) -> bool:
    """Verify an HMAC-SHA256 integrity checksum (constant-time comparison)."""
    actual = compute_hmac(value, secret)
    return hmac.compare_digest(actual, expected_hmac)


def generate_encryption_secret() -> str:
    """Generate a new random encryption secret suitable for ENCRYPTION_KEY."""
    return base64.b64encode(os.urandom(32)).decode(_ENCODING)


class EncryptionError(ValueError):
    """Raised when encryption or decryption fails."""


class IntegrityError(ValueError):
    """Raised when HMAC verification fails (tamper detection)."""
