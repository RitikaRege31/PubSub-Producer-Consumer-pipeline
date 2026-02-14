from sqlalchemy.exc import IntegrityError
from sqlalchemy import text
from sqlalchemy.orm import Session


class IdempotencyStore:
    """
    Exactly-once is achieved by:
    - UNIQUE(item_id)
    - UNIQUE(message_id)
    Insert succeeds => first time processing
    Insert fails => duplicate => safe ack
    """

    def mark_processed(
        self,
        db: Session,
        item_id: str,
        message_id: str,
        ordering_key: str | None,
        producer_id: str | None,
        trace_id: str | None,
    ) -> bool:
        try:
            db.execute(
                text(
                    """
                    INSERT INTO processed_messages
                      (item_id, message_id, ordering_key, producer_id, trace_id)
                    VALUES
                      (:item_id, :message_id, :ordering_key, :producer_id, :trace_id)
                    """
                ),
                {
                    "item_id": item_id,
                    "message_id": message_id,
                    "ordering_key": ordering_key,
                    "producer_id": producer_id,
                    "trace_id": trace_id,
                },
            )
            return True
        except IntegrityError:
            return False

