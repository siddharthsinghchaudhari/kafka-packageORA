# kafka_common/producer.py
from aiokafka import AIOKafkaProducer
from .retry import RetryExecutor
from .models import KafkaMessage
import json
import ssl

class KafkaProducerService:
    def __init__(self, config, retry: RetryExecutor = None):
        self.config = config
        self.retry = retry or RetryExecutor()
        self.producer = None

    async def start(self):
        ssl_context = None
        if self.config.ssl_enabled:
            ssl_context = ssl.create_default_context(cafile=self.config.ssl_cafile)
            if self.config.ssl_certfile and self.config.ssl_keyfile:
                ssl_context.load_cert_chain(
                    certfile=self.config.ssl_certfile,
                    keyfile=self.config.ssl_keyfile
                )

        self.producer = AIOKafkaProducer(
            bootstrap_servers=self.config.bootstrap_servers,
            security_protocol="SSL" if self.config.ssl_enabled else "PLAINTEXT",
            ssl_context=ssl_context
        )
        await self.producer.start()

    async def stop(self):
        if self.producer:
            await self.producer.stop()
            self.producer = None

    async def send(self, message: KafkaMessage):
        if not self.producer:
            raise RuntimeError("Producer not started. Call start() first.")

        async def _send():
            return await self.producer.send_and_wait(
                topic=message.topic,
                key=str(message.key).encode() if message.key else None,
                value=json.dumps(message.value).encode(),
                headers=[(k, v.encode()) for k, v in (message.headers or {}).items()]
            )

        return await self.retry.execute(_send)
