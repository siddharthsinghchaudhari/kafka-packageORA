# kafka_common/facade.py
from .producer import KafkaProducerService
from .consumer import KafkaConsumerService

class KafkaServiceFacade:
    def __init__(self, producer: KafkaProducerService, consumer: KafkaConsumerService):
        self.producer = producer
        self.consumer = consumer

    async def start(self):
        await self.producer.start()
        await self.consumer.start()

    async def stop(self):
        await self.producer.stop()
