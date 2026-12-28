"""从环境变量（以及当前目录的 .env）读取客户端配置。"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def load_dotenv(path: str | Path = ".env") -> None:
    """读取 KEY=VALUE 形式的 .env；已存在的环境变量优先，不会被覆盖。"""
    p = Path(path)
    if not p.is_file():
        return
    for raw in p.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str
    schema_registry_url: str
    tick_topic: str
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str = "PLAIN"
    sasl_username: str = ""
    sasl_password: str = ""
    ssl_ca_location: str = ""

    def kafka_security_config(self) -> dict[str, str]:
        """返回 librdkafka 的安全配置。PLAINTEXT 时返回空 dict。"""
        protocol = self.security_protocol.upper()
        if protocol in ("", "PLAINTEXT"):
            return {}
        if protocol != "SASL_SSL":
            raise ValueError(f"不支持的 KAFKA_SECURITY_PROTOCOL: {self.security_protocol}（支持 PLAINTEXT、SASL_SSL）")
        missing = [
            name
            for name, value in (
                ("KAFKA_SASL_USERNAME", self.sasl_username),
                ("KAFKA_SASL_PASSWORD", self.sasl_password),
                ("KAFKA_SSL_CA_LOCATION", self.ssl_ca_location),
            )
            if not value
        ]
        if missing:
            raise ValueError("KAFKA_SECURITY_PROTOCOL=SASL_SSL 时必须设置: " + ", ".join(missing))
        if not Path(self.ssl_ca_location).is_file():
            raise FileNotFoundError(f"找不到 CA 证书: {self.ssl_ca_location}")
        return {
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": self.sasl_mechanism or "PLAIN",
            "sasl.username": self.sasl_username,
            "sasl.password": self.sasl_password,
            "ssl.ca.location": self.ssl_ca_location,
        }


def get_settings() -> Settings:
    load_dotenv()
    return Settings(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        schema_registry_url=os.getenv("SCHEMA_REGISTRY_URL", "http://127.0.0.1:8081"),
        tick_topic=os.getenv("TICK_TOPIC", "ticks"),
        security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
        sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
        sasl_username=os.getenv("KAFKA_SASL_USERNAME", ""),
        sasl_password=os.getenv("KAFKA_SASL_PASSWORD", ""),
        ssl_ca_location=os.getenv("KAFKA_SSL_CA_LOCATION", ""),
    )
