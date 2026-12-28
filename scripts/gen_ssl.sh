#!/usr/bin/env bash
# 生成本地自签名 CA 和 broker 证书，并打包成 PKCS12 keystore。
#
# 用法：
#   ./scripts/gen_ssl.sh                         # SAN: localhost, 127.0.0.1
#   ./scripts/gen_ssl.sh 203.0.113.10            # 额外加入香港公网 IP
#   ./scripts/gen_ssl.sh kafka.example.com 10.0.0.5
#   FORCE=1 ./scripts/gen_ssl.sh                 # 覆盖已有证书
#
# keystore 密码取 KAFKA_SSL_KEYSTORE_PASSWORD（环境变量或 .env），没有则用 change-me-keystore。
set -euo pipefail
cd "$(dirname "$0")/.."

if [ -z "${KAFKA_SSL_KEYSTORE_PASSWORD:-}" ] && [ -f .env ]; then
  KAFKA_SSL_KEYSTORE_PASSWORD="$(grep -E '^KAFKA_SSL_KEYSTORE_PASSWORD=' .env | tail -n1 | cut -d= -f2- | sed -e 's/^"//' -e 's/"$//' -e "s/^'//" -e "s/'$//")"
fi
STOREPASS="${KAFKA_SSL_KEYSTORE_PASSWORD:-change-me-keystore}"

OUT="${SECRETS_DIR:-secrets}"
mkdir -p "$OUT"

if [ -f "$OUT/kafka.keystore.p12" ] && [ "${FORCE:-0}" != "1" ]; then
  echo "$OUT/kafka.keystore.p12 已存在。要重新生成请加 FORCE=1。" >&2
  exit 1
fi

SAN="DNS:localhost,IP:127.0.0.1"
for item in "$@"; do
  if [[ "$item" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || [[ "$item" == *:* ]]; then
    SAN="$SAN,IP:$item"
  else
    SAN="$SAN,DNS:$item"
  fi
done

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

# CA
openssl req -x509 -newkey rsa:3072 -sha256 -days 3650 -nodes \
  -keyout "$OUT/ca.key" -out "$OUT/ca.crt" \
  -subj "/CN=trading-kafka-ca" >/dev/null 2>&1

# broker key + CSR
openssl req -newkey rsa:3072 -sha256 -nodes \
  -keyout "$TMP/broker.key" -out "$TMP/broker.csr" \
  -subj "/CN=trading-kafka-broker" >/dev/null 2>&1

cat > "$TMP/broker.ext" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=$SAN
EOF

openssl x509 -req -in "$TMP/broker.csr" -CA "$OUT/ca.crt" -CAkey "$OUT/ca.key" \
  -CAcreateserial -out "$TMP/broker.crt" -days 825 -sha256 \
  -extfile "$TMP/broker.ext" >/dev/null 2>&1

# broker 证书 + CA 链 + 私钥 -> PKCS12
openssl pkcs12 -export \
  -in "$TMP/broker.crt" -inkey "$TMP/broker.key" -certfile "$OUT/ca.crt" \
  -name kafka -out "$OUT/kafka.keystore.p12" \
  -passout "pass:$STOREPASS"

# Kafka 容器以 uid 1000 运行，keystore 和 CA 证书需要可读
chmod 755 "$OUT"
chmod 644 "$OUT/kafka.keystore.p12" "$OUT/ca.crt"
chmod 600 "$OUT/ca.key"

echo "已生成："
echo "  $OUT/ca.crt              CA 证书，复制给客户端（上海 producer / consumer）"
echo "  $OUT/ca.key              CA 私钥，保密，不要发给客户端"
echo "  $OUT/kafka.keystore.p12  broker keystore，挂载进 broker"
echo "  SAN: $SAN"
openssl x509 -in "$TMP/broker.crt" -noout -text | grep -A1 "Subject Alternative Name" || true
