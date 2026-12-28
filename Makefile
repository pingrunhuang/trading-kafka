.PHONY: proto certs up ui down logs ps producer consumer

# 用 grpcio-tools 自带的 protoc 编译，不需要系统安装 protoc
proto:
	mkdir -p src/trading_kafka/pb
	uv run python -m grpc_tools.protoc -I proto --python_out=src/trading_kafka/pb --pyi_out=src/trading_kafka/pb proto/*.proto
	touch src/trading_kafka/pb/__init__.py

certs:
	./scripts/gen_ssl.sh

up:
	docker compose up -d

ui:
	docker compose --profile ui up -d

down:
	docker compose --profile ui down

logs:
	docker compose logs -f

ps:
	docker compose --profile ui ps

producer:
	uv run python -m trading_kafka.producer

consumer:
	uv run python -m trading_kafka.consumer
