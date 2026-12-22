from aiokafka import AIOKafkaProducer

from config import kafka_bootstrap_servers


def create_producer() -> AIOKafkaProducer:
    """Создает Kafka-продюсера с адресом брокеров из настроек."""
    return AIOKafkaProducer(bootstrap_servers=kafka_bootstrap_servers())
