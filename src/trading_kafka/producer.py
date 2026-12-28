"""Protobuf tick producer，面向上海 -> 香港的跨网发送。

用法：
    uv run python -m trading_kafka.producer            # 发送 10 条示例 tick
    uv run python -m trading_kafka.producer --count 100
"""

from __future__ import annotations

import argparse
import time
from typing import Any, Callable

from loguru import logger

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.protobuf import ProtobufSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from trading_kafka.config import Settings, get_settings
from trading_kafka.pb import tick_pb2

# 跨网（RTT 30-40ms）下的默认参数：
# - linger.ms / batch.size：攒批后再发，减少跨网往返次数
# - compression.type=lz4：压缩批量，省跨境带宽
# - acks=1：leader 写入即确认；单 broker 下与 acks=all 等价
# - 需要幂等去重时，可传 overrides={"acks": "all", "enable.idempotence": True}
WAN_PRODUCER_DEFAULTS: dict[str, Any] = {
    "linger.ms": 20,
    "batch.size": 64 * 1024,
    "compression.type": "lz4",
    "acks": "1",
    "retries": 2_147_483_647,
    "delivery.timeout.ms": 120_000,
    "max.in.flight.requests.per.connection": 5,
    "socket.keepalive.enable": True,
}


class TickProducer:
    def __init__(
        self,
        settings: Settings | None = None,
        overrides: dict[str, Any] | None = None,
        on_delivery: Callable[[Any, Any], None] | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.topic = self.settings.tick_topic
        self._on_delivery = on_delivery or self._default_on_delivery
        self.delivered = 0
        self.failed = 0

        sr_client = SchemaRegistryClient({"url": self.settings.schema_registry_url})
        # 首次发送某个 schema 时向 Schema Registry 注册并拿到 schema id，之后缓存在本地
        self._serializer = ProtobufSerializer(
            tick_pb2.Tick, sr_client, {"use.deprecated.format": False}
        )
        self._ctx = SerializationContext(self.topic, MessageField.VALUE)

        conf = {
            "bootstrap.servers": self.settings.bootstrap_servers,
            **WAN_PRODUCER_DEFAULTS,
            **self.settings.kafka_security_config(),
        }
        if overrides:
            conf.update(overrides)
        self._producer = Producer(conf)

    def _default_on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            self.failed += 1
            logger.error("delivery failed: {}", err)
        else:
            self.delivered += 1
            logger.debug("delivered {} [{}] @ {}", msg.topic(), msg.partition(), msg.offset())

    def produce(self, tick: tick_pb2.Tick, key: str | None = None) -> None:
        """异步发送一条 tick。队列满时 poll 等待后重试。"""
        value = self._serializer(tick, self._ctx)
        record_key = (key if key is not None else (tick.symbol or tick.request_symbol)).encode("utf-8")
        while True:
            try:
                self._producer.produce(
                    self.topic,
                    key=record_key,
                    value=value,
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                # 本地发送队列已满：等已发送的消息完成回调，再重试
                logger.warning("producer queue full, waiting...")
                self._producer.poll(0.5)
        self._producer.poll(0)

    def flush(self, timeout: float = 30.0) -> int:
        """阻塞直到所有已排队消息发送完成，返回仍未发送的条数。"""
        return self._producer.flush(timeout)


def sample_tick(i: int) -> tick_pb2.Tick:
    """示例：一条 CTP 风格的 tick（只填 CTP Parquet schema 里的字段）。"""
    now_ms = int(time.time() * 1000)
    tick = tick_pb2.Tick(
        gateway_name="CTP",
        symbol="rb2505",
        exchange="SHFE",
        trading_day=time.strftime("%Y%m%d"),
        action_day=time.strftime("%Y%m%d"),
        last_price=3500.0 + i,
        volume=1000 + i,
        open_interest=1_500_000.0,
        upper_limit=3800.0,
        lower_limit=3200.0,
        bid_price_1=3499.0 + i,
        bid_volume_1=10,
        ask_price_1=3501.0 + i,
        ask_volume_1=12,
        date=time.strftime("%Y-%m-%d"),
        update_time=time.strftime("%H:%M:%S"),
        update_millisec=now_ms,
        local_time=now_ms,
    )
    for level in range(2, 6):
        setattr(tick, f"bid_price_{level}", 3499.0 + i - (level - 1))
        setattr(tick, f"bid_volume_{level}", 10 + level)
        setattr(tick, f"ask_price_{level}", 3501.0 + i + (level - 1))
        setattr(tick, f"ask_volume_{level}", 12 + level)
    return tick


def sample_ib_tick(i: int) -> tick_pb2.Tick:
    """示例：一条 IB 风格的 tick（只填 IB Parquet schema 里的字段）。"""
    tick = tick_pb2.Tick(
        exchange="COMEX",
        multiplier=100,
        request_symbol="GC_202702_COMEX_100_GC",
        bid=2650.0 + i,
        bidSize=3.0,
        ask=2650.5 + i,
        askSize=4.0,
        last=2650.2 + i,
        lastSize=1.0,
        volume=12000.0 + i,
        date=time.strftime("%Y-%m-%d"),
        time=time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
    )
    for level in range(2, 6):
        setattr(tick, f"bid{level}", 2650.0 + i - (level - 1) * 0.1)
        setattr(tick, f"bidSize{level}", 3.0 + level)
        setattr(tick, f"ask{level}", 2650.5 + i + (level - 1) * 0.1)
        setattr(tick, f"askSize{level}", 4.0 + level)
    return tick


def main() -> None:
    parser = argparse.ArgumentParser(description="Send sample Protobuf ticks")
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--interval", type=float, default=0.2, help="seconds between ticks")
    args = parser.parse_args()
    producer = TickProducer()
    logger.info(
        "producing {} ticks to {} via {}",
        args.count,
        producer.topic,
        producer.settings.bootstrap_servers,
    )
    try:
        for i in range(args.count):
            producer.produce(sample_tick(i))
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        remaining = producer.flush()
        logger.info("delivered={} failed={} remaining={}", producer.delivered, producer.failed, remaining)


if __name__ == "__main__":
    main()
