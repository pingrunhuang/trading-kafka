"""Protobuf tick consumer 示例。

用法：
    uv run python -m trading_kafka.consumer
    uv run python -m trading_kafka.consumer --from-beginning --group tick-debug
"""

from __future__ import annotations

import argparse
import signal

from loguru import logger

from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry.protobuf import ProtobufDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from google.protobuf.json_format import MessageToDict

from trading_kafka.config import get_settings
from trading_kafka.pb import tick_pb2


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume and print Protobuf ticks")
    parser.add_argument("--group", default="tick-consumer-demo")
    parser.add_argument("--from-beginning", action="store_true")
    args = parser.parse_args()
    settings = get_settings()
    deserializer = ProtobufDeserializer(tick_pb2.Tick, {"use.deprecated.format": False})
    ctx = SerializationContext(settings.tick_topic, MessageField.VALUE)

    consumer = Consumer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": args.group,
            "auto.offset.reset": "earliest" if args.from_beginning else "latest",
            "enable.auto.commit": True,
            **settings.kafka_security_config(),
        }
    )
    consumer.subscribe([settings.tick_topic])

    running = True

    def stop(*_: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    logger.info("consuming {} from {} (Ctrl-C to stop)", settings.tick_topic, settings.bootstrap_servers)
    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("consumer error: {}", msg.error())
                continue
            tick = deserializer(msg.value(), ctx)
            key = msg.key().decode("utf-8") if msg.key() else None
            logger.info(
                "[{} p{} @{}] key={} {}",
                msg.topic(),
                msg.partition(),
                msg.offset(),
                key,
                MessageToDict(tick, preserving_proto_field_name=True),
            )
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
