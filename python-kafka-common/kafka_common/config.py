from pydantic import BaseModel


class KafkaConfig(BaseModel):
    bootstrap_servers: str
    group_id: str | None = None
    ssl_enabled: bool = False
    ssl_cafile: str | None = None
    ssl_certfile: str | None = None
    ssl_keyfile: str | None = None
