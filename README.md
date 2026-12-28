# trading-kafka

香港单机部署用的 Kafka 起步仓库：单节点 KRaft Kafka + Schema Registry（Docker Compose），以及用 Protobuf + Schema Registry 读写 tick 的 Python 示例。上海的 proxy 之后可以直接复用 `TickProducer`，在收到 tick 时攒批并发送到香港。

## 目录结构

```
docker-compose.yml        单节点 Kafka、Schema Registry、可选 kafka-ui
.env.example              端口、对外地址、保留策略、客户端地址
Makefile                  proto / up / ui / down / producer / consumer
proto/tick.proto          trading.v1.Tick
scripts/gen_proto.sh      与 make proto 相同
src/trading_kafka/
  config.py               读取 .env 和环境变量
  producer.py             TickProducer + 示例 CLI
  consumer.py             解码并打印 Tick 的示例 CLI
  pb/                     make proto 生成的 tick_pb2.py
```

## 快速开始（本地 Mac）

```bash
cp .env.example .env
uv sync
make proto
docker compose up -d          # 或 make up；带 UI：make ui
make consumer                 # 另开一个终端
make producer
make down
```

本机 `kafka-lab` 已经占用 `127.0.0.1:9092` 和 `8080`。要和它同时运行，在 `.env` 里改端口，例如：

```
KAFKA_PORT=49092
KAFKA_UI_PORT=48080
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:49092
```

`KAFKA_PORT` 同时用于宿主机端口映射和 broker 对外广播的端口，客户端地址要和它一致。

镜像：

- `mirror.gcr.io/apache/kafka:3.9.1`
- `mirror.gcr.io/confluentinc/cp-schema-registry:7.7.1`（本机可以解析到这个镜像；Schema Registry 把 schema 存在 Kafka 的 `_schemas` topic，单 broker 下已设 `SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR=1`）
- `mirror.gcr.io/provectuslabs/kafka-ui:latest`（`profiles: ["ui"]`，默认 `docker compose up` 不会启动）

## tick schema

`proto/tick.proto` 是 `shenkong/ibkr-proxy/scripts/export_ticks_parquet.py` 和 `shenkong/ctp-proxy/scripts/export_ticks_parquet.py` 写出的 Parquet schema 的全集。字段名保持 Parquet 列名原样，包括 IB 的驼峰名 `bidSize`、`askSize`、`lastSize` 及 2–5 档。

- 两边都有：`exchange`、`volume`、`date`。`volume` 在 CTP 是 int64、在 IB 是 double，proto 里用 `double`。
- 仅 CTP：`gateway_name`、`symbol`、`trading_day`、`action_day`、`last_price`、`open_interest`、`upper_limit`、`lower_limit`、1–5 档 `bid_price_N` / `bid_volume_N` / `ask_price_N` / `ask_volume_N`、`update_time`、`update_millisec`、`int_time`、`local_time`。
- 仅 IB：`multiplier`、`request_symbol`、1 档 `bid` / `bidSize` / `ask` / `askSize`、2–5 档 `bidN` / `bidSizeN` / `askN` / `askSizeN`、`last`、`lastSize`、`time`、`time_int`。

所有字段都是 `optional`，因为一条 tick 只来自其中一个来源，而且 Parquet 列可以为 null。消费端用 `tick.HasField("last_price")` 判断字段是否存在。producer 的消息 key 默认用 `symbol`，没有 `symbol` 时用 `request_symbol`。

修改 `.proto` 后重新执行 `make proto`。

## 以后新增 schema

1. 在 `proto/` 下新增文件，例如 `proto/bar.proto`，`package trading.v1;`。
2. `make proto`。
3. 在 producer / consumer 里换成对应的生成类，例如 `ProtobufSerializer(bar_pb2.Bar, sr_client, {"use.deprecated.format": False})`。
4. 默认 subject 名是 `<topic>-value`，不同 topic 的 schema 互不影响。兼容策略默认 `BACKWARD`：新增字段要带默认值（proto3 标量天然如此），旧消费者仍能读新数据。

## 香港单机部署检查清单

- 数据持久化：`KAFKA_LOG_DIRS=/var/lib/kafka/data` 已挂到命名卷 `kafka-data`。不要 `docker compose down -v`，否则会删掉数据卷。
- 对外地址：`.env` 里把 `KAFKA_EXTERNAL_HOST` 设成上海 producer 实际连接的地址（WireGuard/Tailscale 内网 IP 或香港机器 IP）。填错时客户端能连上 bootstrap，但随后连 metadata 里广播的地址会失败。
- 端口绑定：默认 `KAFKA_BIND_HOST=127.0.0.1`。需要上海访问时改成隧道网卡地址。
- 保留策略：`KAFKA_LOG_RETENTION_HOURS`（默认 168 小时）和 `KAFKA_LOG_RETENTION_BYTES`（默认 -1 不限），按磁盘大小调整，让 Kafka 自动清理。
- 安全：当前监听是 PLAINTEXT，没有认证。优先让 9092 和 8081 只走 WireGuard/Tailscale，并且安全组/防火墙只放行上海机器的 IP。若必须走公网，再给 Kafka 配 SASL_SSL，并在 Schema Registry 前加 HTTPS 反向代理（或给 8081 配 TLS + Basic Auth）。
- 单机就是单点：宿主机或磁盘故障会同时丢掉 broker。重要数据需要另外的备份或以后的多机集群。
