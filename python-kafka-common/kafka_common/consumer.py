import asyncio
import json
from aiokafka import AIOKafkaConsumer
from .decorators import handler_registry


class KafkaConsumerService:
    def __init__(self, config):
        self.config = config
        self.consumer = None

    async def start(self):
        self.consumer = AIOKafkaConsumer(
            bootstrap_servers=self.config.bootstrap_servers,
            group_id=self.config.group_id,
            enable_auto_commit=True,
        )

        await self.consumer.start()

        for topic in handler_registry.keys():
            self.consumer.subscribe([topic])

        asyncio.create_task(self._consume())

    async def _consume(self):
        async for msg in self.consumer:
            topic = msg.topic
            handler = handler_registry.get(topic)

            if handler:
                try:
                    value = json.loads(msg.value.decode())
                    await handler(value)
                except Exception as e:
                    print("Handler error:", e)
