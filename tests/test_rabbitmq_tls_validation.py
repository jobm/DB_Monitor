"""Regression tests for W1-2: RabbitMQ TLS enforcement.

Covers both config validation (validation.py) and runtime fail-fast
in RabbitMQConsumerAdapter.start() / RabbitMQDeadLetterPublisher.start().
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID


def _make_cafile(tmp_path) -> str:
    """Generate a self-signed CA cert and return its path."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = issuer = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(datetime.now(timezone.utc))
        .not_valid_after(datetime.now(timezone.utc))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    cafile = tmp_path / "kafka_ca.pem"
    cafile.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    return str(cafile)


def _build_settings_from_env(monkeypatch: pytest.MonkeyPatch):
    """Build a fresh AppSettings from the current monkeypatched environment."""
    from db_monitor.core.config import AppSettings, _get_settings

    _get_settings.cache_clear()
    return AppSettings.from_env()


@pytest.fixture(autouse=True)
def _reset_settings():
    """Reset the settings cache after each test to isolate side effects."""
    from db_monitor.core.config import _get_settings

    _get_settings.cache_clear()
    yield
    _get_settings.cache_clear()


def test_config_requires_rabbitmq_url_when_rabbitmq_selected(monkeypatch):
    """RABBITMQ_URL is required when MESSAGE_BROKER=rabbitmq."""
    monkeypatch.setenv("MESSAGE_BROKER", "rabbitmq")
    monkeypatch.delenv("RABBITMQ_URL", raising=False)
    monkeypatch.delenv("RABBITMQ_URL_FILE", raising=False)

    with pytest.raises(ValueError, match="RABBITMQ_URL is required"):
        _build_settings_from_env(monkeypatch)


def test_config_rejects_guest_guest_credentials(monkeypatch):
    """RABBITMQ_URL with guest:guest must be rejected."""
    monkeypatch.setenv("MESSAGE_BROKER", "rabbitmq")
    monkeypatch.setenv("RABBITMQ_URL", "amqp://guest:guest@localhost/")

    with pytest.raises(
        ValueError,
        match="must not use default guest:guest credentials",
    ):
        _build_settings_from_env(monkeypatch)


def test_config_requires_amqps_in_production(monkeypatch, tmp_path):
    """amqps:// scheme required when production and rabbitmq broker."""
    _make_cafile(tmp_path)
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("MESSAGE_BROKER", "rabbitmq")
    monkeypatch.setenv("POSTGRES_URL", "postgresql+asyncpg://user:pass@db:5432/postgres")
    monkeypatch.setenv("JWT_SECRET", "test-secret-123456789012345678901234")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SSL_CAFILE", str(tmp_path / "kafka_ca.pem"))
    monkeypatch.setenv("RABBITMQ_URL", "amqp://user:pass@localhost:5672/")

    with pytest.raises(
        ValueError,
        match="must use amqps:// scheme in production",
    ):
        _build_settings_from_env(monkeypatch)


def test_config_allows_amqps_in_production(monkeypatch, tmp_path):
    """amqps:// URL passes validation in production."""
    _make_cafile(tmp_path)
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("MESSAGE_BROKER", "rabbitmq")
    monkeypatch.setenv("POSTGRES_URL", "postgresql+asyncpg://user:pass@db:5432/postgres")
    monkeypatch.setenv("JWT_SECRET", "test-secret-123456789012345678901234")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SSL_CAFILE", str(tmp_path / "kafka_ca.pem"))
    monkeypatch.setenv(
        "RABBITMQ_URL", "amqps://user:pass@rabbitmq:5671/"
    )
    monkeypatch.setenv(
        "ENCRYPTION_KEY", "test-encryption-key-1234567890123456"
    )

    config = _build_settings_from_env(monkeypatch)
    assert config.broker.rabbitmq_url == "amqps://user:pass@rabbitmq:5671/"


def test_config_allows_amqp_in_development(monkeypatch):
    """amqp:// URL should be allowed outside production (local dev)."""
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.setenv("MESSAGE_BROKER", "rabbitmq")
    monkeypatch.setenv("RABBITMQ_URL", "amqp://user:pass@localhost:5672/")

    config = _build_settings_from_env(monkeypatch)
    assert config.broker.rabbitmq_url == "amqp://user:pass@localhost:5672/"


def test_rabbitmq_consumer_adapter_start_fails_without_amqps(monkeypatch):
    """RabbitMQConsumerAdapter.start() must fail fast without amqps://."""
    from db_monitor.ingestion.brokers.rabbitmq import RabbitMQConsumerAdapter

    adapter = RabbitMQConsumerAdapter(
        connection_url="amqp://guest:guest@localhost/",
        queue_names=["test.queue"],
        prefetch_count=100,
    )

    import asyncio

    with pytest.raises(
        ValueError,
        match="must use amqps:// scheme",
    ):
        asyncio.run(adapter.start())


def test_rabbitmq_dead_letter_publisher_start_fails_without_amqps(
    monkeypatch,
):
    """RabbitMQDeadLetterPublisher.start() must fail fast without amqps://."""
    from db_monitor.ingestion.brokers.rabbitmq import (
        RabbitMQDeadLetterPublisher,
    )

    publisher = RabbitMQDeadLetterPublisher(
        connection_url="amqp://guest:guest@localhost/",
        dlq_destination="test.dlq",
    )

    import asyncio

    with pytest.raises(
        ValueError,
        match="must use amqps:// scheme",
    ):
        asyncio.run(publisher.start())