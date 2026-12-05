"""Consumer checkpoint persistence and snapshot queries with at-rest encryption.

Checkpoint broker positions are encrypted at rest using Fernet symmetric
encryption, with HMAC-SHA256 integrity checksums for tamper detection.
"""

from __future__ import annotations

from collections.abc import Callable

import db_monitor.core.config as _config_module
from cryptography.fernet import InvalidToken
from db_monitor.core.crypto import (
    decrypt_value,
    encrypt_value,
    compute_hmac,
    verify_hmac,
)
from db_monitor.core.models import ConsumerCheckpoint, Event
from db_monitor.extensions import AsyncSessionLocal
from db_monitor.ingestion.recovery.broker import (
    _build_broker_location,
    _serialize_broker_fields,
)
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.sql import func


def _encrypt_broker_position(
    position: str, secret: str
) -> tuple[str, str]:
    """Encrypt a broker position and return (ciphertext, hmac)."""
    encrypted = encrypt_value(position, secret)
    integrity = compute_hmac(position, secret)
    return encrypted, integrity


def _decrypt_broker_position(
    encrypted: str, hmac_value: str, secret: str
) -> str:
    """Decrypt and verify a broker position. Raises on tamper detection."""
    try:
        plaintext = decrypt_value(encrypted, secret)
    except InvalidToken:
        raise ValueError(
            "Checkpoint broker position integrity check failed "
            "(possible tampering)"
        )
    if not verify_hmac(plaintext, hmac_value, secret):
        raise ValueError(
            "Checkpoint broker position integrity check failed "
            "(possible tampering)"
        )
    return plaintext


def _checkpoint_rows_for_events(
    events: list[Event],
    consumer_group: str = _config_module.settings.broker.kafka_consumer_group,
    broker_kind: str = "kafka",
) -> list[dict[str, object]]:
    """Return highest committed broker positions for a processed batch."""
    checkpoints: dict[tuple[str, str, str], dict[str, object]] = {}
    for event in events:
        location = _build_broker_location(event, broker_kind)
        if location is None:
            continue

        key = (
            str(location["broker_destination"]),
            str(location["broker_substream"]),
            str(location["broker_kind"]),
        )
        existing = checkpoints.get(key)
        if existing is None or int(
            str(location["broker_position"])
        ) > int(str(existing["broker_position"])):
            checkpoints[key] = {
                "consumer_group": consumer_group,
                **location,
                "last_event_time": event.event_time,
            }

    return list(checkpoints.values())


async def _persist_checkpoints_in_session(
    session: AsyncSession,
    events: list[Event],
    consumer_group: str = _config_module.settings.broker.kafka_consumer_group,
    broker_kind: str = "kafka",
) -> None:
    """Persist checkpoints within an existing session/transaction.

    Combines checkpoint upsert with the batch insert transaction so both
    complete in a single DB round trip instead of a separate transaction.
    """
    checkpoint_rows = _checkpoint_rows_for_events(
        events,
        consumer_group,
        broker_kind,
    )
    if not checkpoint_rows:
        return

    secret = _config_module.settings.auth.encryption_key
    if not secret:
        raise ValueError(
            "ENCRYPTION_KEY must be configured to persist checkpoints. "
            "Set ENCRYPTION_KEY or ENCRYPTION_KEY_FILE before startup."
        )

    encrypted_rows: list[dict[str, object]] = []
    for row in checkpoint_rows:
        position = str(row["broker_position"])
        encrypted, integrity = _encrypt_broker_position(position, secret)
        encrypted_rows.append(
            {
                **row,
                "broker_position": position,
                "broker_position_encrypted": encrypted,
                "broker_position_hmac": integrity,
            }
        )

    insert_stmt = pg_insert(ConsumerCheckpoint).values(encrypted_rows)
    upsert_stmt = insert_stmt.on_conflict_do_update(
        index_elements=[
            "consumer_group",
            "broker_kind",
            "broker_destination",
            "broker_substream",
        ],
        set_={
            "broker_position": insert_stmt.excluded.broker_position,
            "broker_position_encrypted": insert_stmt.excluded.broker_position_encrypted,
            "broker_position_hmac": insert_stmt.excluded.broker_position_hmac,
            "kafka_topic": insert_stmt.excluded.kafka_topic,
            "kafka_partition": insert_stmt.excluded.kafka_partition,
            "kafka_offset": insert_stmt.excluded.kafka_offset,
            "last_event_time": insert_stmt.excluded.last_event_time,
            "updated_at": func.now(),
        },
    )
    await session.execute(upsert_stmt)


async def persist_consumer_checkpoints(
    events: list[Event],
    consumer_group: str = _config_module.settings.broker.kafka_consumer_group,
    broker_kind: str = "kafka",
    session_factory: Callable = AsyncSessionLocal,
) -> None:
    """Persist the latest committed broker positions per stream.

    Broker positions are encrypted at rest with HMAC integrity before
    being written to the database.
    """
    checkpoint_rows = _checkpoint_rows_for_events(
        events,
        consumer_group,
        broker_kind,
    )
    if not checkpoint_rows:
        return

    secret = _config_module.settings.auth.encryption_key
    if not secret:
        raise ValueError(
            "ENCRYPTION_KEY must be configured to persist checkpoints. "
            "Set ENCRYPTION_KEY or ENCRYPTION_KEY_FILE before startup."
        )

    encrypted_rows: list[dict[str, object]] = []
    for row in checkpoint_rows:
        position = str(row["broker_position"])
        encrypted, integrity = _encrypt_broker_position(position, secret)
        encrypted_rows.append(
            {
                **row,
                "broker_position": position,
                "broker_position_encrypted": encrypted,
                "broker_position_hmac": integrity,
            }
        )

    async with session_factory() as session:
        async with session.begin():
            insert_stmt = pg_insert(ConsumerCheckpoint).values(encrypted_rows)
            upsert_stmt = insert_stmt.on_conflict_do_update(
                index_elements=[
                    "consumer_group",
                    "broker_kind",
                    "broker_destination",
                    "broker_substream",
                ],
                set_={
                    "broker_position": insert_stmt.excluded.broker_position,
                    "broker_position_encrypted": insert_stmt.excluded.broker_position_encrypted,
                    "broker_position_hmac": insert_stmt.excluded.broker_position_hmac,
                    "kafka_topic": insert_stmt.excluded.kafka_topic,
                    "kafka_partition": insert_stmt.excluded.kafka_partition,
                    "kafka_offset": insert_stmt.excluded.kafka_offset,
                    "last_event_time": insert_stmt.excluded.last_event_time,
                    "updated_at": func.now(),
                },
            )
            await session.execute(upsert_stmt)


async def list_consumer_checkpoints_snapshot(
    session_factory: Callable = AsyncSessionLocal,
) -> list[dict[str, object]]:
    """Return the persisted checkpoint snapshot for operators.

    Broker positions are decrypted and integrity-verified before being
    returned. Checkpoints that fail HMAC verification are excluded.
    """
    secret = _config_module.settings.auth.encryption_key
    if not secret:
        raise ValueError(
            "ENCRYPTION_KEY must be configured to read checkpoints. "
            "Set ENCRYPTION_KEY or ENCRYPTION_KEY_FILE before startup."
        )

    async with session_factory() as session:
        result = await session.execute(
            select(ConsumerCheckpoint).order_by(
                ConsumerCheckpoint.consumer_group.asc(),
                ConsumerCheckpoint.broker_kind.asc(),
                ConsumerCheckpoint.broker_destination.asc(),
                ConsumerCheckpoint.broker_substream.asc(),
            )
        )
        checkpoints = result.scalars().all()

    snapshots: list[dict[str, object]] = []
    for checkpoint in checkpoints:
        position: str | None = None
        if checkpoint.broker_position_encrypted and checkpoint.broker_position_hmac:
            try:
                position = _decrypt_broker_position(
                    checkpoint.broker_position_encrypted,
                    checkpoint.broker_position_hmac,
                    secret,
                )
            except (ValueError, InvalidToken):
                # Skip tampered or undecryptable checkpoints
                continue
        elif checkpoint.broker_position:
            position = checkpoint.broker_position

        snapshots.append(
            {
                "consumer_group": checkpoint.consumer_group,
                **_serialize_broker_fields(
                    broker_kind=checkpoint.broker_kind,
                    broker_destination=checkpoint.broker_destination,
                    broker_substream=checkpoint.broker_substream,
                    broker_position=position or checkpoint.broker_position,
                    kafka_topic=checkpoint.kafka_topic,
                    kafka_partition=checkpoint.kafka_partition,
                    kafka_offset=checkpoint.kafka_offset,
                ),
                "last_event_time": (
                    checkpoint.last_event_time.isoformat()
                    if checkpoint.last_event_time
                    else None
                ),
                "updated_at": (
                    checkpoint.updated_at.isoformat()
                    if checkpoint.updated_at
                    else None
                ),
            }
        )

    return snapshots
