"""Aşama 1 kanıt testi iskeleti — Kafka → Spark → ClickHouse yolunu doğrular.

Bu dosya gerçek gösterge hesabını YAPMAZ. Tek işi, CONTRACT.md'nin 3. kanıt
testini geçirmek:

  1. Kafka'dan traffic.raw topic'ini okuyabiliyor muyuz?
  2. clickhouse-connect ile ClickHouse'a satır yazabiliyor muyuz?
  3. batch_id = -1 hazır sinyali mekanizması çalışıyor mu?
  4. MATERIALIZED event_time sütunu doluyor mu?

Gerçek pencere tabanlı iş spark/streaming_job.py olarak ayrıca yazılacak.
İkisi de aynı CLI'ı kullanır (CONTRACT §7), böylece run_spark.sh gerçek
işten önce burada doğrulanmış olur.

Çalıştırma:
    docker compose exec -e SPARK_APP=/opt/spark-app/spark_skeleton.py \\
      spark /usr/local/bin/run_spark.sh \\
      --config /app/config.yaml --run-id smoke_test \\
      --checkpoint-dir /tmp/spark_checkpoints/smoke_test
"""

import argparse
import os
import time

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Hazır sinyali için ayrılmış özel batch numarası (CONTRACT §3).
# run_experiments.py bu satırı görmeden SUMO'yu başlatmaz; aksi halde
# simülasyonun ilk saniyeleri Spark daha dinlemeye başlamadan akar ve
# o pencereler kalıcı olarak kaybolur.
READY_BATCH_ID = -1

SYSTEM_METRICS_COLUMNS = [
    "run_id",
    "batch_id",
    "wall_time_ms",
    "input_rows",
    "processed_rows_per_sec",
    "batch_duration_ms",
    "is_empty_batch",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Asama 1 kanit testi iskeleti")
    parser.add_argument("--config", default="/app/config.yaml")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--checkpoint-dir", required=True)
    # Gerçek iş kendi kapanma koşuluyla durur; iskelet sabit süre koşar.
    parser.add_argument("--duration", type=int, default=45,
                        help="Kac saniye dinlenecek (varsayilan 45)")
    return parser.parse_args()


def load_config(path: str) -> dict:
    """config.yaml'ı okur; ortam değişkenleri dosyadaki değerleri ezer."""
    with open(path, encoding="utf-8") as handle:
        config = yaml.safe_load(handle)

    if os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        config["kafka"]["bootstrap_servers"] = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    if os.environ.get("CLICKHOUSE_HOST"):
        config["clickhouse"]["host"] = os.environ["CLICKHOUSE_HOST"]
    if os.environ.get("CLICKHOUSE_PORT"):
        config["clickhouse"]["port"] = int(os.environ["CLICKHOUSE_PORT"])

    return config


def clickhouse_client(config: dict):
    """ClickHouse bağlantısı açar.

    JDBC değil HTTP kullanıyoruz (CONTRACT §1): sürücü JAR'ı derdi yok,
    foreachBatch içinden doğrudan çağrılabiliyor.
    """
    import clickhouse_connect

    ch = config["clickhouse"]
    return clickhouse_connect.get_client(
        host=ch["host"],
        port=ch["port"],
        database=ch["database"],
    )


def write_system_metric(client, run_id: str, batch_id: int, input_rows: int,
                        rows_per_sec: float, duration_ms: int) -> None:
    """spark_system_metrics tablosuna tek satır yazar."""
    row = [
        run_id,
        batch_id,
        int(time.time() * 1000),
        input_rows,
        float(rows_per_sec),
        duration_ms,
        1 if input_rows == 0 else 0,
    ]
    client.insert(
        "spark_system_metrics",
        [row],
        column_names=SYSTEM_METRICS_COLUMNS,
    )


def main() -> None:
    args = parse_args()
    config = load_config(args.config)

    spark = (
        SparkSession.builder
        .appName(f"smoke-{args.run_id}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    client = clickhouse_client(config)
    print(f"ClickHouse baglantisi acildi: {config['clickhouse']['host']}:"
          f"{config['clickhouse']['port']}/{config['clickhouse']['database']}")

    raw_topic = config["kafka"]["topics"]["raw"]
    bootstrap = config["kafka"]["bootstrap_servers"]

    # Kafka'dan ham akışı okuyoruz. İskelet mesajın içeriğini çözmüyor;
    # yalnızca "okunabiliyor mu" sorusunu yanıtlıyor.
    stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", raw_topic)
        .option("startingOffsets", "earliest")
        .load()
        .select(
            F.col("key").cast("string").alias("message_key"),
            F.col("value").cast("string").alias("message_value"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )

    def process_batch(batch_df, batch_id: int) -> None:
        """Her micro-batch için akış sağlığı satırı yazar.

        foreachBatch sürücüde (driver) çalışır, bu yüzden ClickHouse
        istemcisini doğrudan kullanabiliyoruz.
        """
        started = time.time()
        row_count = batch_df.count()
        duration_ms = int((time.time() - started) * 1000)
        rows_per_sec = row_count / max(duration_ms / 1000.0, 0.001)

        write_system_metric(client, args.run_id, batch_id, row_count,
                            rows_per_sec, duration_ms)
        print(f"  batch {batch_id}: {row_count} satir, {duration_ms} ms")

    query = (
        stream.writeStream
        .outputMode("append")
        .option("checkpointLocation", args.checkpoint_dir)
        .trigger(processingTime=f"{config['spark']['trigger_interval_s']} seconds")
        .foreachBatch(process_batch)
        .start()
    )

    # Hazır sinyali: sorgu başlar başlamaz yazılır, ilk batch beklenmez.
    write_system_metric(client, args.run_id, READY_BATCH_ID, 0, 0.0, 0)
    print(f"Hazir sinyali yazildi (batch_id={READY_BATCH_ID}, "
          f"run_id={args.run_id}).")

    print(f"{args.duration} saniye dinleniyor...")
    query.awaitTermination(timeout=args.duration)
    query.stop()

    # Kanıt testi 3'ün son adımı: MATERIALIZED sütun gerçekten dolu mu?
    # SELECT * bu sütunu göstermediği için adıyla sorguluyoruz.
    result = client.query(
        "SELECT batch_id, input_rows, event_time "
        "FROM spark_system_metrics WHERE run_id = %(run_id)s "
        "ORDER BY batch_id",
        parameters={"run_id": args.run_id},
    )
    print(f"ClickHouse'da {len(result.result_rows)} satir bulundu:")
    for batch_id, input_rows, event_time in result.result_rows:
        print(f"  batch_id={batch_id} input_rows={input_rows} event_time={event_time}")

    if not result.result_rows:
        raise SystemExit("HATA: ClickHouse'a hic satir yazilamadi.")
    if any(event_time is None for _, _, event_time in result.result_rows):
        raise SystemExit("HATA: MATERIALIZED event_time sutunu bos kaldi.")

    print("Kanit testi 3 gecti.")
    spark.stop()


if __name__ == "__main__":
    main()
