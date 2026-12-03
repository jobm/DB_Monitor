"""Regression tests for Kafka SASL configuration and credential plumbing.

W1-1 switched the default Kafka security protocol to ``SASL_SSL`` but never
plumbed SASL credentials, so every adapter failed at construction with
``sasl_plain_username and sasl_plain_password required for PLAIN sasl``.
These tests pin the configuration contract and the aiokafka kwargs.
"""

from __future__ import annotations

import ssl
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from db_monitor.core.config import AppSettings, _get_settings
from db_monitor.core.config.dataclasses import BrokerSettings

KAFKA_SECURITY_ENV_VARS = (
    "APP_ENV",
    "MESSAGE_BROKER",
    "KAFKA_SECURITY_PROTOCOL",
    "KAFKA_SASL_MECHANISM",
    "KAFKA_SASL_USERNAME",
    "KAFKA_SASL_USERNAME_FILE",
    "KAFKA_SASL_PASSWORD",
    "KAFKA_SASL_PASSWORD_FILE",
    "KAFKA_SSL_CAFILE",
    "KAFKA_SSL_CAFILE_FILE",
)

PRODUCTION_ENV = {
    "POSTGRES_URL": "postgresql+asyncpg://user:pass@db:5432/postgres",
    "JWT_SECRET": "test-secret-123456789012345678901234",
    "ENCRYPTION_KEY": "test-encryption-key-1234567890123456",
}


@pytest.fixture(autouse=True)
def _reset_settings() -> Iterator[None]:
    """Reset the settings cache around each test."""
    _get_settings.cache_clear()
    yield
    _get_settings.cache_clear()


def _clear_kafka_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in KAFKA_SECURITY_ENV_VARS:
        monkeypatch.delenv(name, raising=False)


def _build_settings(monkeypatch: pytest.MonkeyPatch) -> AppSettings:
    _get_settings.cache_clear()
    return AppSettings.from_env()


def _write_cafile(tmp_path: Path) -> str:
    """Generate a self-signed CA file so SSL context creation succeeds."""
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


def _set_production(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "production")
    for name, value in PRODUCTION_ENV.items():
        monkeypatch.setenv(name, value)


# ── Configuration contract ───────────────────────────────────────────────


def test_sasl_mechanism_defaults_to_scram_sha_512(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SCRAM-SHA-512 is the recommended default; PLAIN is opt-in only."""
    _clear_kafka_env(monkeypatch)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")

    config = _build_settings(monkeypatch)

    assert config.broker.kafka_sasl_mechanism == "SCRAM-SHA-512"
    assert config.broker.kafka_sasl_username is None
    assert config.broker.kafka_sasl_password is None


def test_sasl_credentials_are_loaded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_kafka_env(monkeypatch)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "svc-db-monitor")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "test-password")

    config = _build_settings(monkeypatch)

    assert config.broker.kafka_sasl_username == "svc-db-monitor"
    assert config.broker.kafka_sasl_password == "test-password"


def test_sasl_password_can_come_from_a_file(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    password_file = tmp_path / "kafka_sasl_password"
    password_file.write_text("file-password\n", encoding="utf-8")

    _clear_kafka_env(monkeypatch)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "svc-db-monitor")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD_FILE", str(password_file))

    config = _build_settings(monkeypatch)

    assert config.broker.kafka_sasl_password == "file-password"


def test_sasl_ssl_requires_credentials_in_production(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _clear_kafka_env(monkeypatch)
    _set_production(monkeypatch)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SSL_CAFILE", _write_cafile(tmp_path))

    with pytest.raises(
        ValueError,
        match="requires KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD",
    ):
        _build_settings(monkeypatch)


def test_sasl_ssl_accepts_credentials_in_production(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _clear_kafka_env(monkeypatch)
    _set_production(monkeypatch)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SSL_CAFILE", _write_cafile(tmp_path))
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "svc-db-monitor")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "test-password")

    config = _build_settings(monkeypatch)

    assert config.broker.kafka_ssl_context is not None
    assert config.broker.kafka_sasl_username == "svc-db-monitor"
    assert config.broker.kafka_sasl_mechanism == "SCRAM-SHA-512"


def test_partial_sasl_credentials_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_kafka_env(monkeypatch)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "svc-db-monitor")

    with pytest.raises(ValueError, match="must be set together"):
        _build_settings(monkeypatch)


def test_unsupported_sasl_mechanism_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_kafka_env(monkeypatch)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SASL_MECHANISM", "GSSAPI")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "svc-db-monitor")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "test-password")

    with pytest.raises(ValueError, match="Invalid KAFKA_SASL_MECHANISM"):
        _build_settings(monkeypatch)


def test_sasl_plain_requires_tls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_kafka_env(monkeypatch)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
    monkeypatch.setenv("KAFKA_SASL_MECHANISM", "PLAIN")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "svc-db-monitor")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "test-password")

    with pytest.raises(ValueError, match="PLAIN requires TLS"):
        _build_settings(monkeypatch)


def test_sasl_plaintext_is_rejected_in_production(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_kafka_env(monkeypatch)
    _set_production(monkeypatch)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "svc-db-monitor")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "test-password")

    with pytest.raises(
        ValueError,
        match="SASL_PLAINTEXT is forbidden in production",
    ):
        _build_settings(monkeypatch)


def test_plaintext_still_allowed_in_development(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_kafka_env(monkeypatch)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")

    config = _build_settings(monkeypatch)

    assert config.broker.kafka_security_protocol == "PLAINTEXT"


# ── aiokafka kwargs ──────────────────────────────────────────────────────


class _FakeConsumer:
    created: list["_FakeConsumer"] = []

    def __init__(self, *topics: str, **kwargs: object) -> None:
        self.topics = topics
        self.kwargs = kwargs
        self.started = False
        self.assigned: list[object] = []
        _FakeConsumer.created.append(self)

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        return None

    def assign(self, assignments: list[object]) -> None:
        self.assigned = list(assignments)


class _FakeProducer:
    created: list["_FakeProducer"] = []

    def __init__(self, **kwargs: object) -> None:
        self.kwargs = kwargs
        self.started = False
        _FakeProducer.created.append(self)

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        return None


@pytest.fixture
def sasl_broker(monkeypatch: pytest.MonkeyPatch) -> BrokerSettings:
    """Point the settings singleton at SASL_SSL with valid credentials."""
    from db_monitor.core.config import settings

    monkeypatch.setattr(settings.broker, "kafka_security_protocol", "SASL_SSL")
    monkeypatch.setattr(
        settings.broker,
        "kafka_ssl_context",
        ssl.create_default_context(),
    )
    monkeypatch.setattr(settings.broker, "kafka_sasl_mechanism", "SCRAM-SHA-512")
    monkeypatch.setattr(settings.broker, "kafka_sasl_username", "svc-db-monitor")
    monkeypatch.setattr(settings.broker, "kafka_sasl_password", "test-password")
    _FakeConsumer.created.clear()
    _FakeProducer.created.clear()
    return settings.broker


@pytest.mark.anyio
async def test_consumer_adapter_passes_sasl_credentials(
    monkeypatch: pytest.MonkeyPatch,
    sasl_broker: BrokerSettings,
) -> None:
    from db_monitor.ingestion.brokers import kafka as kafka_mod

    monkeypatch.setattr(kafka_mod, "AIOKafkaConsumer", _FakeConsumer)

    adapter = kafka_mod.KafkaConsumerAdapter(
        bootstrap_servers="kafka:9092",
        consumer_group="test-group",
        topics=["test.topic"],
        topic_partitions=None,
    )
    await adapter.start()

    assert len(_FakeConsumer.created) == 1
    kwargs = _FakeConsumer.created[0].kwargs
    assert kwargs["security_protocol"] == "SASL_SSL"
    assert kwargs["ssl_context"] is not None
    assert kwargs["sasl_mechanism"] == "SCRAM-SHA-512"
    assert kwargs["sasl_plain_username"] == "svc-db-monitor"
    assert kwargs["sasl_plain_password"] == "test-password"


@pytest.mark.anyio
async def test_consumer_adapter_passes_sasl_credentials_for_partitions(
    monkeypatch: pytest.MonkeyPatch,
    sasl_broker: BrokerSettings,
) -> None:
    """The explicit-partition constructor path shares the same kwargs."""
    from db_monitor.ingestion.brokers import kafka as kafka_mod

    monkeypatch.setattr(kafka_mod, "AIOKafkaConsumer", _FakeConsumer)

    adapter = kafka_mod.KafkaConsumerAdapter(
        bootstrap_servers="kafka:9092",
        consumer_group="test-group",
        topics=["test.topic"],
        topic_partitions={"test.topic": [0]},
    )
    await adapter.start()

    kwargs = _FakeConsumer.created[0].kwargs
    assert kwargs["sasl_plain_username"] == "svc-db-monitor"
    assert _FakeConsumer.created[0].assigned


@pytest.mark.anyio
async def test_dlq_publisher_passes_sasl_credentials(
    monkeypatch: pytest.MonkeyPatch,
    sasl_broker: BrokerSettings,
) -> None:
    from db_monitor.ingestion.brokers import kafka as kafka_mod

    monkeypatch.setattr(kafka_mod, "AIOKafkaProducer", _FakeProducer)

    publisher = kafka_mod.KafkaDeadLetterPublisher(
        bootstrap_servers="kafka:9092",
        dlq_destination="test.dlq",
    )
    await publisher.start()

    assert len(_FakeProducer.created) == 1
    kwargs = _FakeProducer.created[0].kwargs
    assert kwargs["security_protocol"] == "SASL_SSL"
    assert kwargs["sasl_mechanism"] == "SCRAM-SHA-512"
    assert kwargs["sasl_plain_username"] == "svc-db-monitor"
    assert kwargs["sasl_plain_password"] == "test-password"


@pytest.mark.anyio
async def test_adapter_fails_fast_without_sasl_credentials(
    monkeypatch: pytest.MonkeyPatch,
    sasl_broker: BrokerSettings,
) -> None:
    """Non-production defaults stay bootable, so the adapter must be explicit."""
    from db_monitor.ingestion.brokers import kafka as kafka_mod

    monkeypatch.setattr(kafka_mod, "AIOKafkaConsumer", _FakeConsumer)
    monkeypatch.setattr(sasl_broker, "kafka_sasl_username", None)

    adapter = kafka_mod.KafkaConsumerAdapter(
        bootstrap_servers="kafka:9092",
        consumer_group="test-group",
        topics=["test.topic"],
        topic_partitions=None,
    )

    with pytest.raises(ValueError, match="requires SASL credentials"):
        await adapter.start()
    assert _FakeConsumer.created == []


@pytest.mark.anyio
async def test_plaintext_adapter_does_not_send_sasl_kwargs(
    monkeypatch: pytest.MonkeyPatch,
    sasl_broker: BrokerSettings,
) -> None:
    from db_monitor.ingestion.brokers import kafka as kafka_mod

    monkeypatch.setattr(kafka_mod, "AIOKafkaConsumer", _FakeConsumer)
    monkeypatch.setattr(sasl_broker, "kafka_security_protocol", "PLAINTEXT")
    monkeypatch.setattr(sasl_broker, "kafka_ssl_context", None)

    adapter = kafka_mod.KafkaConsumerAdapter(
        bootstrap_servers="kafka:9092",
        consumer_group="test-group",
        topics=["test.topic"],
        topic_partitions=None,
    )
    await adapter.start()

    kwargs = _FakeConsumer.created[0].kwargs
    assert kwargs["security_protocol"] == "PLAINTEXT"
    assert "sasl_mechanism" not in kwargs
    assert "sasl_plain_username" not in kwargs
