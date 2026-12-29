# trading-kafka

单机部署用的 Kafka 起步仓库：单节点 KRaft Kafka + Schema Registry（Docker Compose），以及用 Protobuf + Schema Registry 读写 tick 的 Python 示例。上海的 proxy 之后可以直接复用 `TickProducer`，在收到 tick 时攒批并发送到香港。

## 快速开始（本地 Mac）

```bash
cp .env.example .env
uv sync
make proto
./scripts/gen_ssl.sh          # 先生成 SASL_SSL 证书
docker compose up -d          # 或 make up；带 UI：make ui
make consumer                 # 另开一个终端
make producer
make down
```

## 以后新增 schema

1. 在 `proto/` 下新增文件，例如 `proto/bar.proto`，`package trading.v1;`。
2. `make proto`。
3. 在 producer / consumer 里换成对应的生成类，例如 `ProtobufSerializer(bar_pb2.Bar, sr_client, {"use.deprecated.format": False})`。
4. 默认 subject 名是 `<topic>-value`，不同 topic 的 schema 互不影响。兼容策略默认 `BACKWARD`：新增字段要带默认值（proto3 标量天然如此），旧消费者仍能读新数据。

## Schema Registry 使用说明

Schema Registry 用来保存每条消息所用的 schema，并给每个 schema 分配一个 ID。本仓库用的是 Confluent Schema Registry，schema 存在 Kafka 内部的 `_schemas` topic 里。默认地址是 `http://127.0.0.1:8081`，端口由 `SCHEMA_REGISTRY_PORT` 决定。

### 注册和缓存是怎么工作的

- **producer（`src/trading_kafka/producer.py`）**：`TickProducer` 创建 `SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})` 和 `ProtobufSerializer(tick_pb2.Tick, sr_client, {"use.deprecated.format": False})`。第一次序列化某个 topic 的 tick 时，serializer 把 `Tick` 的 schema 注册到 subject `<topic>-value`（默认 topic 是 `ticks`，所以是 `ticks-value`），拿到 schema ID 后缓存在本地。之后每条消息直接用缓存的 ID，不再访问 Schema Registry。如果 schema 内容一样，重复注册会返回已有的 ID，不会产生新版本。
- **消息格式**：因为设置了 `"use.deprecated.format": False`，每条消息的 value 前面是：1 字节 magic byte（0）+ 4 字节 schema ID + message index（表示用的是文件里的哪个 message；`Tick` 是文件里的第一个 message 时，这一段是 1 个字节 `0x00`，所以常见情况下头部共 6 字节）。后面才是 Protobuf 编码的内容。旧格式（`use.deprecated.format: True`）没有 message index，头部固定 5 字节。producer 和 consumer 两边的这个设置必须一致。
- **consumer（`src/trading_kafka/consumer.py`）**：`ProtobufDeserializer(tick_pb2.Tick, {"use.deprecated.format": False})` 不连接 Schema Registry。它按本地的 `tick_pb2.Tick` 解码，并跳过消息头部。所以 consumer 不需要 `SCHEMA_REGISTRY_URL` 也能工作；代价是 consumer 代码里的 `tick_pb2` 要和新字段保持兼容（见下文）。
- Schema Registry 只在 producer 第一次注册时被访问，跨网延迟不影响之后每条 tick 的发送。

### 常用 curl 命令

以下假设 Schema Registry 在 `http://127.0.0.1:8081`。

```bash
# 列出所有 subject
curl -s http://127.0.0.1:8081/subjects

# 查看 ticks-value 的所有版本号
curl -s http://127.0.0.1:8081/subjects/ticks-value/versions

# 查看 ticks-value 的最新版本（含 schema ID 和 schema 内容）
curl -s http://127.0.0.1:8081/subjects/ticks-value/versions/latest

# 查看指定版本，例如版本 1
curl -s http://127.0.0.1:8081/subjects/ticks-value/versions/1

# 按 schema ID 查看 schema，例如 ID 1
curl -s http://127.0.0.1:8081/schemas/ids/1

# 查看全局兼容策略（默认 BACKWARD）
curl -s http://127.0.0.1:8081/config

# 查看某个 subject 的兼容策略（没有单独设置时返回 404，表示沿用全局设置）
curl -s http://127.0.0.1:8081/config/ticks-value

# 检查一个新 schema 是否和 ticks-value 的最新版本兼容
curl -s -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data "$(uv run python -c 'import json; print(json.dumps({"schemaType": "PROTOBUF", "schema": open("proto/tick.proto").read()}))')" \
  http://127.0.0.1:8081/compatibility/subjects/ticks-value/versions/latest
```

兼容性检查返回 `{"is_compatible":true}` 表示可以注册。返回 `false` 时，可以加查询参数 `?verbose=true` 查看原因。

如需给 `ticks-value` 单独设置兼容策略：

```bash
curl -s -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility": "BACKWARD"}' \
  http://127.0.0.1:8081/config/ticks-value
```

### 在 BACKWARD 兼容下安全地修改 schema

默认兼容策略是 `BACKWARD`：用新 schema 的 consumer 能读用旧 schema 写出的数据。修改 `proto/tick.proto` 时：

1. 新增字段一律用 `optional`，并使用一个**从未用过的字段编号**，例如 `optional double turnover = 76;`。
2. **不要修改、复用或重新编号已有字段**，也不要改变已有字段的类型。删除字段时，把它的编号写进 `reserved`，以后不要再用。
3. 不要改字段名的含义。改名不影响 Protobuf 二进制编码，但会让按字段名读取的代码对不上。
4. 执行 `make proto` 重新生成 `src/trading_kafka/pb/tick_pb2.py` 和 `tick_pb2.pyi`。
5. 用上面的兼容性检查 curl 确认新 schema 兼容，再启动新的 producer。producer 第一次发送时会自动注册新版本。
6. 建议先升级 consumer，再升级 producer。旧 consumer 读到新字段时会把它们当作未知字段保留，不会报错。

### 新增一种 schema

1. 在 `proto/` 下新增文件，例如 `proto/order.proto`，使用 `syntax = "proto3";` 和 `package trading.v1;`。
2. 执行 `make proto`，生成 `src/trading_kafka/pb/order_pb2.py`。
3. 为它准备单独的 topic，例如 `orders`。默认 subject 是 `<topic>-value`，所以它会注册为 `orders-value`，和 `ticks-value` 互不影响。
4. 在 producer 里使用 `ProtobufSerializer(order_pb2.Order, sr_client, {"use.deprecated.format": False})`，consumer 里使用对应的 `ProtobufDeserializer(order_pb2.Order, {"use.deprecated.format": False})`。

### 在 Kafka UI 里查看 schema

```bash
make ui
```

然后打开 `http://127.0.0.1:8080`（端口由 `KAFKA_UI_PORT` 决定，默认 `8080`）。UI 已经配置了 `KAFKA_CLUSTERS_0_SCHEMAREGISTRY: http://schema-registry:8081`，在 Schema Registry 页面可以看到各个 subject、版本和兼容策略。

## 环境变量说明

Docker Compose 会自动读取仓库根目录的 `.env`。Python 客户端的 `config.py` 也会读取当前目录的 `.env`，但已经存在的环境变量优先。先执行 `cp .env.example .env`。

### Docker Compose（服务端）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `KAFKA_BIND_HOST` | `127.0.0.1` | Kafka、Schema Registry、kafka-ui 在宿主机上绑定的地址。本地开发保持 `127.0.0.1`；香港部署要让上海访问时，改成 WireGuard/Tailscale 网卡地址，或 `0.0.0.0` 并配合防火墙/安全组。 |
| `KAFKA_EXTERNAL_HOST` | `127.0.0.1` | broker 广播给客户端的地址。本地用 `127.0.0.1`；香港部署填上海 producer 实际连接的 IP 或域名。填错时客户端能连上 bootstrap，但之后会连到错误的地址。 |
| `KAFKA_PORT` | `9092` | 宿主机上的 Kafka 端口，同时也是广播给客户端的端口。本机 `kafka-lab` 已占用 `9092`，本地同时运行时可以改成 `49092`，并同步修改 `KAFKA_BOOTSTRAP_SERVERS`。 |
| `SCHEMA_REGISTRY_PORT` | `8081` | 宿主机上的 Schema Registry 端口。 |
| `KAFKA_HOST_PORT` | `29093` | 同一台宿主机上的进程（例如 `uv run src/main.py` 启动的 ib-proxy）连接 Kafka 用的端口，对应 `HOST` listener。固定绑定 `127.0.0.1`，不跟随 `KAFKA_BIND_HOST`。默认 `29093`，因为本机 `kafka-lab` 已占用 `29092`。 |
| `KAFKA_UI_PORT` | `8080` | 宿主机上的 kafka-ui 端口（`make ui`）。本机 `kafka-lab` 已占用 `8080`，本地同时运行时可以改成 `48080`。 |
| `KAFKA_CLUSTER_ID` | `4L6g3nShT-eMCtK--X86sw` | KRaft cluster id。只在 `docker-compose.yml` 里有默认值，`.env.example` 里没有列出。数据目录已经格式化后不要再改，否则 broker 会因为 cluster id 不一致而启动失败。 |
| `KAFKA_DATA_DIR` | `./data/kafka` | 宿主机上保存 Kafka 数据的目录，挂载到容器内的 `/var/lib/kafka/data`。 |
| `KAFKA_LOG_RETENTION_HOURS` | `168` | 数据保留时间（小时），默认 7 天。 |
| `KAFKA_LOG_RETENTION_BYTES` | `-1` | 每个分区的保留大小上限（字节），`-1` 表示不按大小限制。 |
| `KAFKA_LOG_SEGMENT_BYTES` | `1073741824` | 单个日志 segment 的大小（字节），默认 1 GiB。保留清理以 segment 为单位进行。 |
| `KAFKA_SSL_KEYSTORE_PASSWORD` | 无默认值，必须设置 | broker keystore 密码，必须和 `scripts/gen_ssl.sh` 生成 keystore 时使用的密码一致。未设置时 `docker compose` 会报错。 |
| `KAFKA_SASL_USERNAME` | 无默认值，必须设置 | SASL PLAIN 用户名。broker 和 Python 客户端使用同一个值。`.env.example` 里的占位值是 `tick_producer`。 |
| `KAFKA_SASL_PASSWORD` | 无默认值，必须设置 | SASL PLAIN 密码。broker 和 Python 客户端使用同一个值。部署时换成强密码，不要包含双引号。 |

### Python 客户端（上海 proxy / 本地示例）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | 客户端连接的 Kafka 地址。本地如果改了 `KAFKA_PORT`，这里要改成相同端口；上海连接香港时填香港的地址和端口。 |
| `SCHEMA_REGISTRY_URL` | `http://127.0.0.1:8081` | producer 注册 schema 用的 Schema Registry 地址。当前 consumer 不连接 Schema Registry。 |
| `TICK_TOPIC` | `ticks` | tick 写入和读取的 topic。对应的 subject 是 `<TICK_TOPIC>-value`。 |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | 客户端安全协议。对外 listener 是 SASL_SSL，所以应设为 `SASL_SSL`。`.env.example` 已设为 `SASL_SSL`。代码默认值是 `PLAINTEXT`，只适用于 PLAINTEXT listener。 |
| `KAFKA_SASL_MECHANISM` | `PLAIN` | SASL 机制。 |
| `KAFKA_SASL_USERNAME` | 空 | SASL 用户名，与 broker 使用同一个值。SASL_SSL 时必填。 |
| `KAFKA_SASL_PASSWORD` | 空 | SASL 密码，与 broker 使用同一个值。SASL_SSL 时必填。 |
| `KAFKA_SSL_CA_LOCATION` | 空 | CA 证书路径，本地是 `secrets/ca.crt`。SASL_SSL 时必填。 |

## SASL_SSL 配置

对外的 9092 端口使用 **SASL_SSL**：TLS 加密连接，SASL PLAIN 用用户名和密码认证。docker 网络内部的 `INTERNAL`（29092，Schema Registry 和 kafka-ui 使用）和 `CONTROLLER`（9093）仍然是 PLAINTEXT。SASL_SSL 在 broker 上始终开启，不能通过环境变量关掉。

### 生成证书

顺序是：先生成证书，再启动。没有 `secrets/kafka.keystore.p12` 时 broker 无法启动 SASL_SSL listener。

```bash
cp .env.example .env
# 编辑 .env，把 KAFKA_SSL_KEYSTORE_PASSWORD、KAFKA_SASL_USERNAME、KAFKA_SASL_PASSWORD 换成自己的值
./scripts/gen_ssl.sh
docker compose up -d
```

`scripts/gen_ssl.sh` 会生成：

| 文件 | 用途 | 是否保密 |
| --- | --- | --- |
| `secrets/ca.crt` | CA 证书。客户端用它验证 broker | 否，需要复制到上海的客户端机器 |
| `secrets/ca.key` | CA 私钥，用来签发 broker 证书 | 是，不要发给客户端，不要提交到 git |
| `secrets/kafka.keystore.p12` | broker 的证书和私钥，挂载到容器内 `/etc/kafka/secrets/` | 是 |

`secrets/` 已加入 `.gitignore`。keystore 权限是 644，broker 容器以 uid 1000 运行时可以读取。

默认 SAN 包含 `localhost` 和 `127.0.0.1`。客户端会校验证书里的 SAN 是否等于它连接的地址，所以**香港部署时必须把香港的公网 IP 或域名加进 SAN 后重新生成**：

```bash
FORCE=1 ./scripts/gen_ssl.sh <香港公网IP或域名>
```

参数里是 IPv4 地址时写成 `IP:`，否则写成 `DNS:`。可以一次给多个。重新生成会创建新的 CA，客户端上的 `ca.crt` 也要一起更换。keystore 密码取 `KAFKA_SSL_KEYSTORE_PASSWORD`（环境变量或 `.env`）。

已有的 `./data` 数据目录不受影响。如果之前用 PLAINTEXT 启动过，换成 SASL_SSL 不需要清空数据。

### 客户端设置

Python 客户端在 `KAFKA_SECURITY_PROTOCOL=SASL_SSL` 时启用 TLS 和 SASL。`.env.example` 已经这样设置。需要同时设置：

```
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SASL_USERNAME=tick_producer
KAFKA_SASL_PASSWORD=<与 broker 相同的密码>
KAFKA_SSL_CA_LOCATION=secrets/ca.crt
```

对应 confluent-kafka 的 `security.protocol`、`sasl.mechanisms`、`sasl.username`、`sasl.password`、`ssl.ca.location`。上海的 proxy 连接香港时，`KAFKA_SSL_CA_LOCATION` 指向复制过去的 `ca.crt`，`KAFKA_BOOTSTRAP_SERVERS` 里的主机名或 IP 必须出现在证书 SAN 中。

SASL_SSL 缺少用户名、密码或 CA 文件时，producer 和 consumer 会直接报错，不会悄悄退回 PLAINTEXT。

### 仍然是明文的部分

- Schema Registry 的 8081 仍是 HTTP，没有 TLS 和认证。它和 broker 之间走 docker 网络内的 PLAINTEXT。
- kafka-ui 仍是 HTTP。
- `HOST` listener（`127.0.0.1:<KAFKA_HOST_PORT>`，默认 `29093`）是 PLAINTEXT，没有 TLS 和认证，但只绑定宿主机的 `127.0.0.1`，只有同一台机器上的进程能连接。
- 如果上海要访问 Schema Registry，请让 8081 只走 WireGuard/Tailscale，或在前面加 HTTPS 反向代理。

### 同一台机器上的宿主机进程（例如 ib-proxy）

ib-proxy 如果用 `uv run src/main.py` 直接在宿主机上启动，它不在 `trading-kafka` 的 docker 网络里，解析不了服务名 `kafka`。

为什么不直接把 `INTERNAL`（29092）映射到宿主机：Kafka 客户端连接分两步。第一步连上 bootstrap 地址，第二步 broker 返回 metadata，里面是这个 listener 广播的地址，客户端随后改连广播的地址。`INTERNAL` 广播的是 `kafka:29092`，宿主机上的进程解析不了 `kafka`，所以即使把 29092 映射出来，第二步也会失败。如果把 `INTERNAL` 的广播地址改成 `127.0.0.1`，宿主机进程能连上，但 docker 网络里的 `schema-registry` 和 `kafka-ui` 会去连它们自己容器里的 `127.0.0.1`，从而连不上 broker。一个 listener 只能广播一个地址，所以另外加了一个 `HOST` listener（容器内 29093），专门广播 `127.0.0.1:<KAFKA_HOST_PORT>`。

宿主机上的进程这样连接：

```bash
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:29093
SCHEMA_REGISTRY_URL=http://127.0.0.1:8081
TICK_TOPIC=ticks
KAFKA_SECURITY_PROTOCOL=PLAINTEXT
```

如果在 `.env` 里改了 `KAFKA_HOST_PORT` 或 `SCHEMA_REGISTRY_PORT`，上面的端口要跟着改。`HOST` 是 PLAINTEXT，不需要 SASL 用户名、密码和 CA 证书。

`KAFKA_HOST_PORT` 始终只绑定 `127.0.0.1`，即使香港机器把 `KAFKA_BIND_HOST` 设成 `0.0.0.0` 也不会暴露到公网。上海的远程客户端仍然走 `EXTERNAL`（`9092`，SASL_SSL）。

## 单机部署检查清单

- 数据持久化：`KAFKA_LOG_DIRS=/var/lib/kafka/data` 已挂载到宿主机目录 `KAFKA_DATA_DIR`（默认 `./data/kafka`）。删除或清空这个目录会丢掉 Kafka 数据。
- 对外地址：`.env` 里把 `KAFKA_EXTERNAL_HOST` 设成上海 producer 实际连接的地址（WireGuard/Tailscale 内网 IP 或香港机器 IP）。填错时客户端能连上 bootstrap，但随后连 metadata 里广播的地址会失败。
- 端口绑定：默认 `KAFKA_BIND_HOST=127.0.0.1`。需要上海访问时改成隧道网卡地址。
- 保留策略：`KAFKA_LOG_RETENTION_HOURS`（默认 168 小时）和 `KAFKA_LOG_RETENTION_BYTES`（默认 -1 不限），按磁盘大小调整，让 Kafka 自动清理。
- 安全：对外 9092 已启用 SASL_SSL，见上文「SASL_SSL 配置」。香港部署要重新生成证书，把香港 IP 或域名加入 SAN。Schema Registry 的 8081 仍是 HTTP，优先只走 WireGuard/Tailscale，或在前面加 HTTPS 反向代理。
- 单机就是单点：宿主机或磁盘故障会同时丢掉 broker。重要数据需要另外的备份或以后的多机集群。
