FROM quay.io/debezium/connect:3.7.1.Final

ARG CLICKHOUSE_CONNECT_VERSION=1.7.0

USER root
RUN set -eux; \
    mkdir -p /kafka/connect/clickhouse-kafka-connect; \
    curl -fL "https://github.com/ClickHouse/clickhouse-kafka-connect/releases/download/v${CLICKHOUSE_CONNECT_VERSION}/clickhouse-kafka-connect-v${CLICKHOUSE_CONNECT_VERSION}.zip" \
      -o /tmp/ch-connect.zip; \
    cd /kafka/connect/clickhouse-kafka-connect; \
    jar xf /tmp/ch-connect.zip; \
    rm -f /tmp/ch-connect.zip; \
    chown -R kafka:kafka /kafka/connect/clickhouse-kafka-connect

USER kafka
