"""
Optional SQLAlchemy models for the schema defined in migrations.sql.
Currently the worker uses raw SQL via SQLAlchemy Core, so these models
are not required at runtime but provided as a reference.
"""

from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import String, JSON, Integer, Text, BIGINT, TIMESTAMP, func


class Base(DeclarativeBase):
    pass


class ProcessedMessage(Base):
    __tablename__ = "processed_messages"

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    item_id: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    message_id: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    ordering_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    producer_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    trace_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    processed_at: Mapped[str] = mapped_column(
        TIMESTAMP, server_default=func.current_timestamp(), nullable=False
    )


class Item(Base):
    __tablename__ = "items"

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    item_id: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    payload_json: Mapped[dict] = mapped_column(JSON, nullable=False)
    schema_version: Mapped[str] = mapped_column(String(16), nullable=False)
    created_at: Mapped[str] = mapped_column(
        TIMESTAMP, server_default=func.current_timestamp(), nullable=False
    )


class FailedMessage(Base):
    __tablename__ = "failed_messages"

    id: Mapped[int] = mapped_column(BIGINT, primary_key=True, autoincrement=True)
    item_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    message_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    error_type: Mapped[str] = mapped_column(String(64), nullable=False)
    error_message: Mapped[str] = mapped_column(Text, nullable=False)
    payload_json: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    delivery_attempt: Mapped[int | None] = mapped_column(Integer, nullable=True)
    created_at: Mapped[str] = mapped_column(
        TIMESTAMP, server_default=func.current_timestamp(), nullable=False
    )

