"""Regression tests for W1-1: Kafka TLS enforcement.

Covers both config validation (validation.py) and runtime fail-fast
in KafkaConsumerAdapter.start() / KafkaDeadLetterPublisher.start().
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from db_monitor.core.config import AppSettings
from db_monitor.core.config_loader import config_error


def _build_settings_from_env(monkeypatch: pytest.MonkeyPatch) -> AppSettings:
    """Build a fresh AppSettings from the current monkeypatched environment."""
    from db_monitor.core.config import _get_settings

    _get_settings.cache_clear()
    return AppSettings.from_env()


@pytest.fixture(autouse=True)
def _reset_settings():
    """Reset the settings cache after each test to isolate side effects."""
    from db_monitor.core.config import _get_settings

    _get_settings.cache_clear()
    yield
    _get_settings.cache_clear()


def _write_cafile(tmp_path: Path) -> str:
    """Generate a real self-signed CA cert and return its path."""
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


def test_config_defaults_to_sasl_ssl_in_non_production(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Default security protocol should be SASL_SSL outside production."""
    monkeypatch.delenv("KAFKA_SECURITY_PROTOCOL", raising=False)
    monkeypatch.delenv("APP_ENV", raising=False)

    config = _build_settings_from_env(monkeypatch)

    assert config.broker.kafka_security_protocol == "SASL_SSL"


def test_config_rejects_plaintext_in_production(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """KAFKA_SECURITY_PROTOCOL=PLAINTEXT must be forbidden in production."""
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    monkeypatch.setenv("POSTGRES_URL", "postgresql+asyncpg://user:pass@db:5432/postgres")
    monkeypatch.setenv("JWT_SECRET", "test-secret-123456789012345678901234")

    with pytest.raises(
        ValueError,
        match="KAFKA_SECURITY_PROTOCOL=PLAINTEXT is forbidden in production",
    ):
        _build_settings_from_env(monkeypatch)


def test_config_requires_cafile_for_ssl_in_production(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """SSL/SASL_SSL requires KAFKA_SSL_CAFILE in production."""
    cafile = _write_cafile(tmp_path)

    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("POSTGRES_URL", "postgresql+asyncpg://user:pass@db:5432/postgres")
    monkeypatch.setenv("JWT_SECRET", "test-secret-123456789012345678901234")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SSL")
    monkeypatch.delenv("KAFKA_SSL_CAFILE", raising=False)
    monkeypatch.delenv("KAFKA_SSL_CAFILE_FILE", raising=False)

    with pytest.raises(
        ValueError,
        match="KAFKA_SSL_CAFILE is required when using SSL/SASL_SSL",
    ):
        _build_settings_from_env(monkeypatch)

    # With CAFILE set, validation should pass
    monkeypatch.setenv("KAFKA_SSL_CAFILE", cafile)
    monkeypatch.setenv(
        "ENCRYPTION_KEY", "test-encryption-key-1234567890123456"
    )

    config = _build_settings_from_env(monkeypatch)
    assert config.broker.kafka_security_protocol == "SSL"
    assert config.broker.kafka_ssl_cafile == cafile


def test_config_allows_plaintext_in_development(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PLAINTEXT should be allowed outside production (local dev)."""
    monkeypatch.delenv("APP_ENV", raising=False)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")

    config = _build_settings_from_env(monkeypatch)

    assert config.broker.kafka_security_protocol == "PLAINTEXT"


def test_kafka_consumer_adapter_start_fails_without_ssl_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """KafkaConsumerAdapter.start() must fail fast when SSL context is None."""
    from db_monitor.core.config import settings
    from db_monitor.ingestion.brokers.kafka import KafkaConsumerAdapter

    monkeypatch.setattr(settings.broker, "kafka_security_protocol", "SASL_SSL")
    # Force kafka_ssl_context to None to simulate misconfiguration.
    monkeypatch.setattr(settings.broker, "kafka_ssl_context", None)

    adapter = KafkaConsumerAdapter(
        bootstrap_servers="kafka:9092",
        consumer_group="test-group",
        topics=["test.topic"],
        topic_partitions=None,
    )

    with pytest.raises(
        ValueError,
        match="requires an SSL context",
    ):
        import asyncio

        asyncio.run(adapter.start())


def test_kafka_dead_letter_publisher_start_fails_without_ssl_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """KafkaDeadLetterPublisher.start() must fail fast when SSL context is None."""
    from db_monitor.core.config import settings
    from db_monitor.ingestion.brokers.kafka import KafkaDeadLetterPublisher

    monkeypatch.setattr(settings.broker, "kafka_security_protocol", "SASL_SSL")
    # Force kafka_ssl_context to None to simulate misconfiguration.
    monkeypatch.setattr(settings.broker, "kafka_ssl_context", None)

    publisher = KafkaDeadLetterPublisher(
        bootstrap_servers="kafka:9092",
        dlq_destination="test.dlq",
    )

    with pytest.raises(
        ValueError,
        match="requires an SSL context",
    ):
        import asyncio

        asyncio.run(publisher.start())


def test_kafka_consumer_adapter_start_ok_with_ssl_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Consumer construction should succeed with SSL context + SASL creds.

    Regression for W1-1: the previous version asserted *any* exception, so it
    passed on the "sasl_plain_username and sasl_plain_password required"
    ValueError and never proved the adapter could actually be constructed.
    """
    import asyncio
    import ssl

    from db_monitor.core.config import settings
    from db_monitor.ingestion.brokers.kafka import KafkaConsumerAdapter

    created: list[dict[str, object]] = []

    class FakeConsumer:
        def __init__(self, *topics: str, **kwargs: object) -> None:
            created.append(kwargs)

        async def start(self) -> None:
            return None

        async def stop(self) -> None:
            return None

        def assign(self, assignments: object) -> None:
            return None

    monkeypatch.setattr(
        "db_monitor.ingestion.brokers.kafka.AIOKafkaConsumer",
        FakeConsumer,
    )
    monkeypatch.setattr(settings.broker, "kafka_security_protocol", "SASL_SSL")
    monkeypatch.setattr(
        settings.broker,
        "kafka_ssl_context",
        ssl.create_default_context(),
    )
    monkeypatch.setattr(settings.broker, "kafka_sasl_mechanism", "SCRAM-SHA-512")
    monkeypatch.setattr(settings.broker, "kafka_sasl_username", "svc-db-monitor")
    monkeypatch.setattr(settings.broker, "kafka_sasl_password", "test-password")

    adapter = KafkaConsumerAdapter(
        bootstrap_servers="kafka:9092",
        consumer_group="test-group",
        topics=["test.topic"],
        topic_partitions=None,
    )

    asyncio.run(adapter.start())

    assert len(created) == 1
    assert created[0]["security_protocol"] == "SASL_SSL"
    assert created[0]["ssl_context"] is not None
    assert created[0]["sasl_mechanism"] == "SCRAM-SHA-512"
    assert created[0]["sasl_plain_username"] == "svc-db-monitor"