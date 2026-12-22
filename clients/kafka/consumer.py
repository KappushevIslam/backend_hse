from aiokafka import AIOKafkaConsumer

from config import kafka_bootstrap_servers


def create_consumer(topic: str, group_id: str) -> AIOKafkaConsumer:
    """Создает Kafka-консьюмера с ручным коммитом offset и чтением с начала."""
    return AIOKafkaConsumer(
        topic,
        bootstrap_servers=kafka_bootstrap_servers(),
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
