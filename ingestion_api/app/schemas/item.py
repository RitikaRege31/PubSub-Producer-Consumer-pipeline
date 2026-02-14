from pydantic import BaseModel, Field
from typing import Any, Dict, Optional
import time
import uuid


class ItemIn(BaseModel):
    item_id: str = Field(..., min_length=1, max_length=128)
    data: Dict[str, Any]
    producer_id: str = Field(..., min_length=1, max_length=64)
    ordering_key: Optional[str] = Field(default=None, max_length=128)
    schema_version: str = Field(default="v1", max_length=16)


class ItemMessage(BaseModel):
    item_id: str
    data: Dict[str, Any]
    producer_id: str
    trace_id: str
    schema_version: str
    timestamp: float


def build_item_message(item: ItemIn) -> ItemMessage:
    return ItemMessage(
        item_id=item.item_id,
        data=item.data,
        producer_id=item.producer_id,
        trace_id=str(uuid.uuid4()),
        schema_version=item.schema_version,
        timestamp=time.time(),
    )

