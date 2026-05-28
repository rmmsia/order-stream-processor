import json
import uuid
from dataclasses import dataclass, asdict
from datetime import datetime, timezone


@dataclass
class OrderEvent:
    order_id: str
    item: str
    quantity: int
    status: str
    timestamp: str

    @staticmethod
    def create(item: str, quantity: int) -> "OrderEvent":
        return OrderEvent(
            order_id=str(uuid.uuid4()),
            item=item,
            quantity=quantity,
            status="CREATED",
            timestamp=datetime.now(timezone.utc).isoformat(),
        )

    @staticmethod
    def transition(event: "OrderEvent", new_status: str) -> "OrderEvent":
        return OrderEvent(
            order_id=event.order_id,
            item=event.item,
            quantity=event.quantity,
            status=new_status,
            timestamp=datetime.now(timezone.utc).isoformat(),
        )

    def to_bytes(self) -> bytes:
        return json.dumps(asdict(self)).encode()

    @staticmethod
    def from_bytes(data: bytes) -> "OrderEvent":
        return OrderEvent(**json.loads(data.decode()))