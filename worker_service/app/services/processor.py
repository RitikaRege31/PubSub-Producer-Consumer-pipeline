import json
from sqlalchemy import text
from sqlalchemy.orm import Session
from sqlalchemy.exc import OperationalError, TimeoutError as SATimeoutError
from .idempotency import IdempotencyStore


class RetryableProcessingError(Exception):
    pass


class PermanentProcessingError(Exception):
    pass


class MessageProcessor:
    def __init__(self):
        self.idempotency = IdempotencyStore()

    def process(self, db: Session, message_id: str, payload_bytes: bytes, attrs: dict):
        # 1) Decode JSON
        try:
            payload = json.loads(payload_bytes.decode("utf-8"))
        except Exception:
            raise PermanentProcessingError("Invalid JSON")

        # 2) Validate schema
        schema_version = payload.get("schema_version")
        if schema_version != "v1":
            raise PermanentProcessingError(f"Unsupported schema_version={schema_version}")

        item_id = payload.get("item_id")
        if not item_id:
            raise PermanentProcessingError("Missing item_id")

        ordering_key = attrs.get("ordering_key")
        producer_id = attrs.get("producer_id")
        trace_id = attrs.get("trace_id")

        # 3) DB transaction
        try:
            # Mark idempotency first
            inserted = self.idempotency.mark_processed(
                db=db,
                item_id=item_id,
                message_id=message_id,
                ordering_key=ordering_key,
                producer_id=producer_id,
                trace_id=trace_id,
            )

            if not inserted:
                # Already processed => exactly-once achieved
                return "DUPLICATE_ACK"

            # Write actual business data
            db.execute(
                text(
                    """
                    INSERT INTO items (item_id, payload_json, schema_version)
                    VALUES (:item_id, CAST(:payload AS JSON), :schema_version)
                    """
                ),
                {
                    "item_id": item_id,
                    "payload": json.dumps(payload),
                    "schema_version": schema_version,
                },
            )

            return "SUCCESS"

        except (OperationalError, SATimeoutError) as e:
            raise RetryableProcessingError(str(e))

