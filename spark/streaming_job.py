"""Spark Structured Streaming pencere tabanlı trafik analiz işi (CONTRACT.md §3-6).

Bu iş YALNIZCA analiz katmanıdır: Kafka `traffic.raw` ham şerit verisini
sim_time_ms tabanlı 10 saniyelik tumbling pencerelerde (5 sn watermark, 1 sn
trigger) toplar; ağırlıklı kavşak göstergelerini hesaplayıp:
  1) ClickHouse `traffic_db.junction_metrics` tablosuna,
  2) Kafka `traffic.metrics` topic'ine
yazar. Sinyal planı kararı VERMEZ (karar ayrı decision_service sürecindedir).

Ayrıca:
  - writeStream.start() hemen ardından `spark_system_metrics` tablosuna
    `batch_id = -1` hazır sinyali yazar (run_experiments.py handshake'i).
  - query.lastProgress izleme döngüsüyle gerçek `numInputRows`,
    `processedRowsPerSecond` ve `batchDuration` değerlerini `batch_id`
    bazında tekilleştirerek `spark_system_metrics` tablosuna kaydeder.
  - Tüm tanımlı kavşaklar hedef simülasyon ufkuna (900.000 ms) ulaşınca
    kendini temiz biçimde kapatır.

Not: apache/spark:3.5.1 taban imajı Python 3.8.10 içerir; bu dosya Python 3.8
uyumluluğunu korur.

Çalıştırma (CONTRACT.md §7):
    docker compose exec -d spark /usr/local/bin/run_spark.sh \\
      --config /app/config.yaml \\
      --run-id <run_id> \\
      --checkpoint-dir /tmp/spark_checkpoints/<run_id>
"""

from __future__ import annotations

import argparse
import json
import math
import os
import signal
import threading
import time
from typing import Any, Dict, List, Optional, Set

import clickhouse_connect
import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

READY_BATCH_ID = -1

JUNCTION_METRICS_COLUMNS = [
    "run_id",
    "scenario",
    "mode",
    "seed",
    "junction_id",
    "active_plan",
    "window_start_sim_ms",
    "window_end_sim_ms",
    "source_max_wall_ms",
    "processed_wall_ms",
    "processing_latency_ms",
    "avg_queue_length",
    "main_queue_per_lane",
    "side_queue_per_lane",
    "avg_waiting_time_s",
    "avg_speed_mps",
    "avg_lane_occupancy_pct",
    "record_count",
]

SPARK_SYSTEM_METRICS_COLUMNS = [
    "run_id",
    "batch_id",
    "wall_time_ms",
    "input_rows",
    "processed_rows_per_sec",
    "batch_duration_ms",
    "is_empty_batch",
]

RAW_SCHEMA = StructType([
    StructField("run_id", StringType(), True),
    StructField("scenario", StringType(), True),
    StructField("mode", StringType(), True),
    StructField("seed", IntegerType(), True),
    StructField("junction_id", StringType(), True),
    StructField("lane_id", StringType(), True),
    StructField("approach", StringType(), True),
    StructField("active_plan", StringType(), True),
    StructField("sim_time_ms", LongType(), True),
    StructField("wall_time_ms", LongType(), True),
    StructField("halting_count", IntegerType(), True),
    StructField("vehicle_count", IntegerType(), True),
    StructField("waiting_time_sum_s", DoubleType(), True),
    StructField("mean_speed_mps", DoubleType(), True),
    StructField("lane_occupancy_pct", DoubleType(), True),
])

KAFKA_OUT_SCHEMA = StructType([
    StructField("key", StringType(), False),
    StructField("value", StringType(), False),
])


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Spark Structured Streaming trafik pencere analizi (CONTRACT.md §7)"
    )
    parser.add_argument("--config", default="/app/config.yaml",
                        help="config.yaml dosya yolu")
    parser.add_argument("--run-id", required=True,
                        help="İşlenecek koşunun benzersiz run_id değeri")
    parser.add_argument("--checkpoint-dir", required=True,
                        help="Koşuya özel temiz Spark checkpoint dizini")
    parser.add_argument("--target-sim-ms", type=int, default=None,
                        help="Kapanış hedef simülasyon zamanı (varsayılan simulation_duration_s * 1000)")
    parser.add_argument("--safety-timeout-s", type=int, default=600,
                        help="Güvenlik zaman aşımı (saniye, varsayılan 600)")
    return parser.parse_args()


def load_config(path: str) -> Dict[str, Any]:
    """config.yaml'ı yükler; ortam değişkenleri dosya değerlerini ezer (CONTRACT §1)."""
    with open(path, encoding="utf-8") as handle:
        config = yaml.safe_load(handle)

    if os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        config["kafka"]["bootstrap_servers"] = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    if os.environ.get("CLICKHOUSE_HOST"):
        config["clickhouse"]["host"] = os.environ["CLICKHOUSE_HOST"]
    if os.environ.get("CLICKHOUSE_PORT"):
        config["clickhouse"]["port"] = int(os.environ["CLICKHOUSE_PORT"])

    return config


def create_clickhouse_client(config: Dict[str, Any]):
    """HTTP üzerinden clickhouse-connect istemcisi açar (CONTRACT §1)."""
    ch = config["clickhouse"]
    return clickhouse_connect.get_client(
        host=ch["host"],
        port=int(ch["port"]),
        database=ch["database"],
    )


def safe_float(value: Any, default: float = 0.0) -> float:
    """NaN veya sonsuz float değerlerini ClickHouse'a yazmadan önce temizler."""
    if value is None:
        return default
    try:
        num = float(value)
    except (TypeError, ValueError):
        return default
    if math.isnan(num) or math.isinf(num):
        return default
    return num


def write_spark_system_metric(
    client,
    run_id: str,
    batch_id: int,
    input_rows: int,
    rows_per_sec: float,
    batch_duration_ms: int,
) -> None:
    """spark_system_metrics tablosuna tek bir izleme satırı yazar."""
    row = [
        run_id,
        int(batch_id),
        int(time.time() * 1000),
        int(input_rows),
        safe_float(rows_per_sec, 0.0),
        int(batch_duration_ms),
        1 if input_rows == 0 else 0,
    ]
    client.insert(
        "spark_system_metrics",
        [row],
        column_names=SPARK_SYSTEM_METRICS_COLUMNS,
    )


def build_aggregated_stream(
    spark: SparkSession,
    config: Dict[str, Any],
    target_run_id: str,
) -> DataFrame:
    """traffic.raw akışını okuyup 10 sn sim_time_ms pencerelerinde toplar."""
    bootstrap = config["kafka"]["bootstrap_servers"]
    raw_topic = config["kafka"]["topics"]["raw"]
    window_s = int(config["spark"]["window_duration_s"])
    watermark_s = int(config["spark"]["watermark_delay_s"])

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", raw_topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("data"))
        .select("data.*")
        # CONTRACT §3: run_id filtresi MUTLAKA withWatermark'tan önce uygulanır.
        .filter(F.col("run_id") == F.lit(target_run_id))
        .filter(F.col("sim_time_ms").isNotNull())
        .withColumn("event_ts", F.expr("timestamp_millis(sim_time_ms)"))
        .withWatermark("event_ts", f"{watermark_s} seconds")
    )

    # CONTRACT §4 formülleri (streaming'de COUNT(DISTINCT) kullanılmaz):
    valid_speed_veh = F.when(
        F.col("mean_speed_mps").isNotNull(), F.col("vehicle_count")
    ).otherwise(F.lit(0))
    valid_speed_weighted = F.when(
        F.col("mean_speed_mps").isNotNull(),
        F.col("mean_speed_mps") * F.col("vehicle_count").cast("double"),
    ).otherwise(F.lit(0.0))

    total_veh_sum = F.sum(F.col("vehicle_count"))
    valid_speed_veh_sum = F.sum(valid_speed_veh)

    aggregated = (
        parsed
        .groupBy(
            F.col("run_id"),
            F.col("scenario"),
            F.col("mode"),
            F.col("seed"),
            F.col("junction_id"),
            F.window(F.col("event_ts"), f"{window_s} seconds").alias("win"),
        )
        .agg(
            F.max_by(F.col("active_plan"), F.col("sim_time_ms")).alias("active_plan"),
            F.max(F.col("wall_time_ms")).cast("long").alias("source_max_wall_ms"),
            (F.sum(F.col("halting_count")).cast("double") / F.lit(float(window_s))).alias("avg_queue_length"),
            F.coalesce(
                F.avg(F.when(F.col("approach") == F.lit("main"), F.col("halting_count").cast("double"))),
                F.lit(0.0),
            ).alias("main_queue_per_lane"),
            F.coalesce(
                F.avg(F.when(F.col("approach") == F.lit("side"), F.col("halting_count").cast("double"))),
                F.lit(0.0),
            ).alias("side_queue_per_lane"),
            F.coalesce(
                F.sum(F.col("waiting_time_sum_s"))
                / F.when(total_veh_sum > F.lit(0), total_veh_sum.cast("double")),
                F.lit(0.0),
            ).alias("avg_waiting_time_s"),
            (
                F.sum(valid_speed_weighted)
                / F.when(valid_speed_veh_sum > F.lit(0), valid_speed_veh_sum.cast("double"))
            ).alias("avg_speed_mps"),
            F.coalesce(F.avg(F.col("lane_occupancy_pct")), F.lit(0.0)).alias("avg_lane_occupancy_pct"),
            F.count(F.lit(1)).cast("int").alias("record_count"),
        )
        .select(
            "run_id",
            "scenario",
            "mode",
            "seed",
            "junction_id",
            "active_plan",
            (F.unix_timestamp(F.col("win.start")) * F.lit(1000)).cast("long").alias("window_start_sim_ms"),
            (F.unix_timestamp(F.col("win.end")) * F.lit(1000)).cast("long").alias("window_end_sim_ms"),
            "source_max_wall_ms",
            "avg_queue_length",
            "main_queue_per_lane",
            "side_queue_per_lane",
            "avg_waiting_time_s",
            "avg_speed_mps",
            "avg_lane_occupancy_pct",
            "record_count",
        )
    )
    return aggregated


def record_progress_if_new(
    progress: Optional[Dict[str, Any]],
    recorded_batches: Set[int],
    monitor_client,
    run_id: str,
) -> None:
    """query.lastProgress değerini batchId bazında tekilleştirip ClickHouse'a yazar."""
    if not progress:
        return
    batch_id = progress.get("batchId")
    if batch_id is None or batch_id < 0 or batch_id in recorded_batches:
        return

    input_rows = int(progress.get("numInputRows") or 0)
    processed_rps = safe_float(progress.get("processedRowsPerSecond"), 0.0)
    # lastProgress sözlüğünde "batchDuration" anahtarı bulunmuyor; süre
    # durationMs altındaki triggerExecution alanında geliyor. Eski okuma
    # yüzünden batch_duration_ms sütunu her satırda 0 kalıyordu.
    # İki anahtar da denenip ilk bulunan kullanılıyor.
    duration = progress.get("batchDuration")
    if duration is None:
        duration = (progress.get("durationMs") or {}).get("triggerExecution")
    batch_duration_ms = int(duration or 0)

    write_spark_system_metric(
        client=monitor_client,
        run_id=run_id,
        batch_id=batch_id,
        input_rows=input_rows,
        rows_per_sec=processed_rps,
        batch_duration_ms=batch_duration_ms,
    )
    recorded_batches.add(batch_id)


def main() -> None:
    args = parse_args()
    config = load_config(args.config)

    bootstrap = config["kafka"]["bootstrap_servers"]
    metrics_topic = config["kafka"]["topics"]["metrics"]
    trigger_s = int(config["spark"]["trigger_interval_s"])
    sim_duration_s = int(config["project"]["simulation_duration_s"])
    target_sim_ms = (
        int(args.target_sim_ms)
        if args.target_sim_ms is not None
        else sim_duration_s * 1000
    )
    expected_junctions = [j["id"] for j in config["network"]["junctions"]]

    spark = (
        SparkSession.builder
        .appName(f"atc-streaming-{args.run_id}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # foreachBatch ve ana izleme döngüsü farklı thread'lerde çalıştığı için
    # her biri kendi clickhouse-connect istemcisini kullanır.
    batch_ch_client = create_clickhouse_client(config)
    monitor_ch_client = create_clickhouse_client(config)

    state_lock = threading.Lock()
    max_window_end: Dict[str, int] = {jid: 0 for jid in expected_junctions}
    written_windows = 0
    stop_requested = False

    def handle_stop_signal(signum, _frame):
        nonlocal stop_requested
        print(f"Durdurma sinyali alindi (signal={signum}); temiz kapanis basliyor.", flush=True)
        stop_requested = True

    signal.signal(signal.SIGTERM, handle_stop_signal)
    signal.signal(signal.SIGINT, handle_stop_signal)

    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        nonlocal written_windows
        rows = batch_df.collect()
        if not rows:
            return

        processed_wall_ms = int(time.time() * 1000)
        ch_rows: List[List[Any]] = []
        kafka_rows: List[tuple] = []

        for row in rows:
            source_max_wall_ms = int(row["source_max_wall_ms"])
            processing_latency_ms = max(0, processed_wall_ms - source_max_wall_ms)

            avg_speed = (
                round(safe_float(row["avg_speed_mps"]), 3)
                if row["avg_speed_mps"] is not None
                else None
            )
            avg_queue = round(safe_float(row["avg_queue_length"]), 3)
            main_qpl = round(safe_float(row["main_queue_per_lane"]), 3)
            side_qpl = round(safe_float(row["side_queue_per_lane"]), 3)
            avg_wait = round(safe_float(row["avg_waiting_time_s"]), 3)
            avg_occ = round(safe_float(row["avg_lane_occupancy_pct"]), 3)
            record_count = int(row["record_count"])
            win_start_ms = int(row["window_start_sim_ms"])
            win_end_ms = int(row["window_end_sim_ms"])
            junction_id = str(row["junction_id"])
            active_plan = str(row["active_plan"])

            payload = {
                "run_id": str(row["run_id"]),
                "scenario": str(row["scenario"]),
                "mode": str(row["mode"]),
                "seed": int(row["seed"]),
                "junction_id": junction_id,
                "active_plan": active_plan,
                "window_start_sim_ms": win_start_ms,
                "window_end_sim_ms": win_end_ms,
                "source_max_wall_ms": source_max_wall_ms,
                "processed_wall_ms": processed_wall_ms,
                "processing_latency_ms": processing_latency_ms,
                "avg_queue_length": avg_queue,
                "main_queue_per_lane": main_qpl,
                "side_queue_per_lane": side_qpl,
                "avg_waiting_time_s": avg_wait,
                "avg_speed_mps": avg_speed,
                "avg_lane_occupancy_pct": avg_occ,
                "record_count": record_count,
            }

            ch_rows.append([payload[col] for col in JUNCTION_METRICS_COLUMNS])
            kafka_rows.append((junction_id, json.dumps(payload)))

            with state_lock:
                if win_end_ms > max_window_end.get(junction_id, 0):
                    max_window_end[junction_id] = win_end_ms

        # 1) ClickHouse junction_metrics tablosuna toplu yazım
        batch_ch_client.insert(
            "junction_metrics",
            ch_rows,
            column_names=JUNCTION_METRICS_COLUMNS,
        )

        # 2) Kafka traffic.metrics topic'ine Spark'ın yerleşik Kafka sink'i ile yazım
        kafka_df = spark.createDataFrame(kafka_rows, schema=KAFKA_OUT_SCHEMA)
        (
            kafka_df.write
            .format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("topic", metrics_topic)
            .save()
        )

        written_windows += len(ch_rows)
        sample_end = max(int(r["window_end_sim_ms"]) for r in rows)
        print(
            f"  [batch {batch_id}] {len(ch_rows)} pencere yazildi "
            f"(toplam={written_windows}, max_win_end={sample_end} ms)",
            flush=True,
        )

    aggregated = build_aggregated_stream(spark, config, args.run_id)
    query = (
        aggregated.writeStream
        .outputMode("append")
        .option("checkpointLocation", args.checkpoint_dir)
        .trigger(processingTime=f"{trigger_s} seconds")
        .foreachBatch(process_batch)
        .start()
    )

    # CONTRACT §3: writeStream.start() hemen ardından hazır sinyali (batch_id = -1).
    write_spark_system_metric(
        client=monitor_ch_client,
        run_id=args.run_id,
        batch_id=READY_BATCH_ID,
        input_rows=0,
        rows_per_sec=0.0,
        batch_duration_ms=0,
    )
    print(
        f"Spark akis isi hazir: run_id={args.run_id} (batch_id={READY_BATCH_ID} yazildi, "
        f"hedef={target_sim_ms} ms, kavsaklar={expected_junctions})",
        flush=True,
    )

    recorded_batches: Set[int] = set()
    started_monotonic = time.monotonic()

    try:
        while query.isActive:
            record_progress_if_new(
                query.lastProgress, recorded_batches, monitor_ch_client, args.run_id
            )

            with state_lock:
                all_reached = all(
                    max_window_end.get(jid, 0) >= target_sim_ms
                    for jid in expected_junctions
                )

            if all_reached:
                print(
                    f"Tum kavsaklar {target_sim_ms} ms ufkuna ulasti; "
                    f"son metrik kaydi sonrasi kapaniliyor.",
                    flush=True,
                )
                time.sleep(1.0)
                record_progress_if_new(
                    query.lastProgress, recorded_batches, monitor_ch_client, args.run_id
                )
                query.stop()
                break

            if stop_requested:
                query.stop()
                break

            if (time.monotonic() - started_monotonic) >= args.safety_timeout_s:
                print(
                    f"Guvenlik zaman asimi ({args.safety_timeout_s}s) doldu; "
                    f"mevcut durum={max_window_end}, kapaniliyor.",
                    flush=True,
                )
                query.stop()
                break

            time.sleep(0.5)

        if query.exception() is not None:
            raise query.exception()
    finally:
        if query.isActive:
            query.stop()
        batch_ch_client.close()
        monitor_ch_client.close()
        spark.stop()

    print(
        f"Spark akis isi tamamlandi: run_id={args.run_id} "
        f"pencere={written_windows} kaydedilen_batch={len(recorded_batches)}",
        flush=True,
    )


if __name__ == "__main__":
    main()
