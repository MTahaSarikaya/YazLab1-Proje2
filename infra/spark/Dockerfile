# Spark imajı — CONTRACT.md §1
#
# Kafka bağımlılık JAR'ları BUILD SIRASINDA imaja gömülüyor. Çalışma anında
# --packages kullanmıyoruz; o yöntem her başlatmada Maven'dan indirme
# yapıyor ve 18 koşunun hepsinde ağa bağımlı hale geliyoruz. Jüri önünde
# internet olmayabilir, koşular arasında da indirme süresi gecikme
# ölçümlerini kirletir.

FROM apache/spark:3.5.1

USER root

ARG SPARK_VERSION=3.5.1
ARG SCALA_VERSION=2.12
# Kafka istemci sürümü Spark 3.5.1'in spark-sql-kafka bağımlılığıyla uyumlu olmalı.
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends curl; \
    rm -rf /var/lib/apt/lists/*

# Dört JAR da gerekli: spark-sql-kafka asıl connector, token-provider onun
# bağımlılığı, kafka-clients protokol katmanı, commons-pool2 ise consumer
# havuzu için. Biri eksik olursa hata "ClassNotFound" olarak çalışma anında
# çıkar, build sırasında değil.
RUN set -eux; \
    cd /opt/spark/jars; \
    base=https://repo1.maven.org/maven2; \
    curl -fsSLO "$base/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar"; \
    curl -fsSLO "$base/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar"; \
    curl -fsSLO "$base/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar"; \
    curl -fsSLO "$base/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar"

# Taban imajın kendi Python'ı kullanılıyor; üzerine yalnızca iki paket.
# clickhouse-connect: JDBC yerine HTTP üzerinden yazıyoruz (CONTRACT §1).
#
# SÜRÜM SABİTLEMESİ ZORUNLU: apache/spark:3.5.1 imajının Python'ı 3.8.10.
# clickhouse-connect'in 0.9+ sürümleri metadata'da "python>=3.8" dediği
# halde kodda 3.9 sözdizimi kullanıyor (list[...] builtin generic), bu
# yüzden pip onları kuruyor ama "import clickhouse_connect" anında
# "TypeError: 'type' object is not subscriptable" ile düşüyor.
# 0.8.18 bu makinede 3.8 ile sorunsuz import edildi, doğrulandı.
# Diğer servisler python:3.11-slim üzerinde olduğu için daha yeni sürüm
# kullanabiliyor; aynı olmaları gerekmiyor, hepsi ClickHouse'a HTTP konuşuyor.
RUN python3 -m pip install --no-cache-dir \
      "clickhouse-connect==0.8.18" \
      "PyYAML==6.0.3"

# Script LF satır sonuyla gömülmeli. .gitattributes bunu garantiliyor;
# CRLF ile gelirse container açılışta "exec format error" verir.
COPY infra/spark/run_spark.sh /usr/local/bin/run_spark.sh
RUN chmod +x /usr/local/bin/run_spark.sh

USER spark
WORKDIR /opt/spark-app
