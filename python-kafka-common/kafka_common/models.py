from pydantic import BaseModel
from typing import Any, Dict

class KafkaMessage(BaseModel):
    key: str | None = None
    value: Any
    headers: Dict[str, str] | None = None
    topic: str
