"""Dashboard geliştirme için demo veri üreteci — YALNIZCA GELİŞTİRME AMAÇLI.

Normalde `junction_metrics` tablosunu Spark, `system_latency` tablosunu da
TraCI köprüsü doldurur. İkisi de henüz yazılmadığı için dashboard'u boş
tablolar üzerinde tasarlamak zorunda kalıyorduk; "sorgu hata vermiyor" ile
"panel doğru gösteriyor" ise aynı şey değil.

Bu script o iki tablonun ve `spark_system_metrics`'in yerine geçip
tutarlı bir koşu üretiyor. Plan değişiklikleri uydurulmuyor: üretilen
göstergeler gerçek karar motoruna (decision_service.rules) veriliyor ve
`signal_decisions` satırları onun kararlarından çıkıyor. Böylece
dashboard'da görünen kuyruk eğrisiyle plan değişim çizelgesi birbirini
tutuyor.

Üretilen veri deneylere karışmasın diye `run_id` değerleri "demo_" ile
başlar ve `--temizle` ile hepsi silinir.

Kullanım:
    python infra/grafana/seed_demo_data.py            # iki kosu uretir
    python infra/grafana/seed_demo_data.py --temizle  # demo_ kosularini siler
"""

import argparse
import math
import os
import random
import sys
import time

import clickhouse_connect
import yaml

# Projenin kökünü yola ekle ki karar motorunu içeri alabilelim.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))))

from decision_service.rules import (  # noqa: E402
    DecisionConfig,
    JunctionState,
    evaluate,
)

WINDOW_S = 10
HORIZON_S = 900          # değerlendirme ufku, CONTRACT §3
DEMO_PREFIX = "demo_"

JUNCTION_METRICS_COLUMNS = [
    "run_id", "scenario", "mode", "seed", "junction_id", "active_plan",
    "window_start_sim_ms", "window_end_sim_ms", "source_max_wall_ms",
    "processed_wall_ms", "processing_latency_ms", "avg_queue_length",
    "main_queue_per_lane", "side_queue_per_lane", "avg_waiting_time_s",
    "avg_speed_mps", "avg_lane_occupancy_pct", "record_count",
]

SIGNAL_DECISION_COLUMNS = [
    "command_id", "run_id", "junction_id", "from_plan", "target_plan",
    "congestion_level", "dominant_approach", "reason", "sim_time_ms",
    "decided_wall_ms",
]

SYSTEM_LATENCY_COLUMNS = [
    "command_id", "run_id", "junction_id", "target_plan", "sim_time_ms",
    "source_max_wall_ms", "decided_wall_ms", "applied_wall_ms",
    "e2e_latency_ms",
]

SPARK_METRICS_COLUMNS = [
    "run_id", "batch_id", "wall_time_ms", "input_rows",
    "processed_rows_per_sec", "batch_duration_ms", "is_empty_batch",
]

# Kavşak profilleri: yoğunluğun ne zaman tepe yaptığı ve hangi kolun
# baskın olduğu. Üçü farklı olsun ki dashboard'da ayırt edilebilsinler.
JUNCTIONS = [
    # (id, tepe zamani sn, tepe siddeti, ana yol payi)
    ("J1", 380, 1.00, 0.72),   # ana arter tikanir
    ("J2", 520, 0.85, 0.35),   # yan yol agir basar
    ("J3", 300, 0.60, 0.55),   # dengeli ve daha hafif
]


def load_config(path: str) -> dict:
    with open(path, encoding="utf-8") as handle:
        config = yaml.safe_load(handle)
    if os.environ.get("CLICKHOUSE_HOST"):
        config["clickhouse"]["host"] = os.environ["CLICKHOUSE_HOST"]
    if os.environ.get("CLICKHOUSE_PORT"):
        config["clickhouse"]["port"] = int(os.environ["CLICKHOUSE_PORT"])
    return config


def demand_curve(sim_s: int, peak_s: int, intensity: float) -> float:
    """0..1 arasi yogunluk egrisi.

    Çan eğrisi kullanılıyor: trafik yavaş yükselip tepe yapıyor ve
    yavaşça dağılıyor. Ani basamak verseydik hysteresis'in işe yaradığı
    hiç görünmezdi — asıl mesele eşiğin etrafındaki gri bölge.
    """
    width = 170.0
    bell = math.exp(-((sim_s - peak_s) ** 2) / (2 * width ** 2))
    # Talep 720. sn'de kesiliyor (config: demand_end_s); sonrası boşalma.
    drain = 1.0 if sim_s <= 720 else max(0.0, 1.0 - (sim_s - 720) / 150.0)
    return bell * intensity * drain


def build_window(run_id, scenario, mode, seed, junction_id, sim_s,
                 level, main_share, active_plan, wall_ms):
    """junction_metrics satırı üretir (traffic.metrics şemasıyla aynı)."""
    jitter = random.uniform(0.9, 1.1)

    # Göstergeler aynı yoğunluktan türetiliyor ki birbiriyle tutarlı olsun:
    # kuyruk uzunken bekleme süresi de uzun, hız da düşük olmalı.
    queue = round(24.0 * level * jitter, 2)
    waiting = round(48.0 * level * jitter + 2.0, 2)
    occupancy = round(min(95.0, 80.0 * level * jitter + 5.0), 2)
    speed = round(max(1.2, 13.5 - 11.0 * level), 2)

    # Şerit başına kuyruk: ana yol 2 şerit, yan yol 1 şerit (config.yaml).
    main_per_lane = round(queue * main_share / 2.0, 2)
    side_per_lane = round(queue * (1.0 - main_share) / 1.0, 2)

    # İşleme gecikmesi watermark beklemesini de içerir (CONTRACT §4).
    processing_latency = random.randint(5200, 6400)
    source_max_wall = wall_ms
    processed_wall = source_max_wall + processing_latency

    return {
        "run_id": run_id, "scenario": scenario, "mode": mode, "seed": seed,
        "junction_id": junction_id, "active_plan": active_plan,
        "window_start_sim_ms": (sim_s - WINDOW_S) * 1000,
        "window_end_sim_ms": sim_s * 1000,
        "source_max_wall_ms": source_max_wall,
        "processed_wall_ms": processed_wall,
        "processing_latency_ms": processing_latency,
        "avg_queue_length": queue,
        "main_queue_per_lane": main_per_lane,
        "side_queue_per_lane": side_per_lane,
        "avg_waiting_time_s": waiting,
        "avg_speed_mps": speed,
        "avg_lane_occupancy_pct": occupancy,
        "record_count": 30,
    }


def generate_run(config, run_id, scenario, mode, seed, wall_start_ms):
    """Tek bir koşunun dört tablosunu da üretir."""
    decision_config = DecisionConfig.from_config(config)
    states = {jid: JunctionState(junction_id=jid) for jid, _, _, _ in JUNCTIONS}

    metrics_rows, decision_rows, latency_rows = [], [], []

    # Simülasyon hızlandırılmış çalışıyor (speed_factor 4): 10 sim sn,
    # 2.5 gerçek saniyeye denk geliyor.
    speed_factor = float(config["project"]["speed_factor"])
    wall_per_window_ms = int(WINDOW_S * 1000 / speed_factor)

    for index, sim_s in enumerate(range(WINDOW_S, HORIZON_S + 1, WINDOW_S)):
        wall_ms = wall_start_ms + index * wall_per_window_ms

        for junction_id, peak_s, intensity, main_share in JUNCTIONS:
            level = demand_curve(sim_s, peak_s, intensity)
            state = states[junction_id]

            row = build_window(run_id, scenario, mode, seed, junction_id,
                               sim_s, level, main_share, state.active_plan,
                               wall_ms)
            metrics_rows.append(row)

            if mode != "adaptive":
                continue

            # Planlar uydurulmuyor: gerçek karar motoru çalıştırılıyor.
            decision = evaluate(state, row, decision_config)
            if decision is None:
                continue

            command_id = (f"cmd_{run_id}_{junction_id}"
                          f"_{decision.sim_time_ms}")
            decided_wall = row["processed_wall_ms"] + random.randint(3, 25)
            # TraCI komutu bir sonraki poll'da uyguluyor (~250 ms).
            applied_wall = decided_wall + random.randint(180, 320)

            decision_rows.append({
                "command_id": command_id, "run_id": run_id,
                "junction_id": junction_id,
                "from_plan": decision.from_plan,
                "target_plan": decision.target_plan,
                "congestion_level": decision.congestion_level,
                "dominant_approach": decision.dominant_approach,
                "reason": decision.reason,
                "sim_time_ms": decision.sim_time_ms,
                "decided_wall_ms": decided_wall,
            })
            latency_rows.append({
                "command_id": command_id, "run_id": run_id,
                "junction_id": junction_id,
                "target_plan": decision.target_plan,
                "sim_time_ms": decision.sim_time_ms,
                "source_max_wall_ms": row["source_max_wall_ms"],
                "decided_wall_ms": decided_wall,
                "applied_wall_ms": applied_wall,
                "e2e_latency_ms": applied_wall - row["source_max_wall_ms"],
            })

    # Spark akış sağlığı: önce hazır sinyali, sonra batch'ler.
    spark_rows = [{
        "run_id": run_id, "batch_id": -1, "wall_time_ms": wall_start_ms - 2000,
        "input_rows": 0, "processed_rows_per_sec": 0.0,
        "batch_duration_ms": 0, "is_empty_batch": 1,
    }]
    batch_count = HORIZON_S // WINDOW_S
    for batch_id in range(batch_count):
        input_rows = random.randint(80, 120)
        duration = random.randint(1800, 2600)
        spark_rows.append({
            "run_id": run_id, "batch_id": batch_id,
            "wall_time_ms": wall_start_ms + batch_id * wall_per_window_ms,
            "input_rows": input_rows,
            "processed_rows_per_sec": round(input_rows / (duration / 1000.0), 2),
            "batch_duration_ms": duration,
            "is_empty_batch": 0,
        })

    return metrics_rows, decision_rows, latency_rows, spark_rows


def insert(client, table, columns, rows):
    if not rows:
        return 0
    client.insert(table, [[row[c] for c in columns] for row in rows],
                  column_names=columns)
    return len(rows)


def clear(client):
    for table in ("junction_metrics", "signal_decisions", "system_latency",
                  "spark_system_metrics"):
        client.command(
            f"ALTER TABLE {table} DELETE WHERE run_id LIKE "
            f"'{DEMO_PREFIX}%' SETTINGS mutations_sync = 2")
        print(f"  temizlendi: {table}")


def main():
    parser = argparse.ArgumentParser(description="Dashboard demo verisi")
    parser.add_argument("--config", default="config.yaml")
    parser.add_argument("--temizle", action="store_true",
                        help="demo_ ile baslayan tum kosulari siler")
    args = parser.parse_args()

    config = load_config(args.config)
    ch = config["clickhouse"]
    client = clickhouse_connect.get_client(
        host=ch["host"], port=ch["port"], database=ch["database"])

    if args.temizle:
        print("Demo verisi siliniyor...")
        clear(client)
        print("Bitti.")
        return

    random.seed(42)  # her calistirmada ayni egri cikacak
    now_ms = int(time.time() * 1000)
    total_wall_ms = int(HORIZON_S * 1000 / float(config["project"]["speed_factor"]))
    stamp = time.strftime("%Y%m%d%H%M%S")

    # İki koşu: biri adaptif, biri sabit zamanlı. Dashboard'daki run_id
    # seçicisinin gerçekten çalıştığını görebilmek için ikisi de gerekli.
    runs = [
        (f"{DEMO_PREFIX}surge_adaptive_101_{stamp}", "surge", "adaptive", 101,
         now_ms - total_wall_ms),
        (f"{DEMO_PREFIX}surge_fixed_101_{stamp}", "surge", "fixed", 101,
         now_ms - 2 * total_wall_ms - 60_000),
    ]

    for run_id, scenario, mode, seed, wall_start in runs:
        metrics, decisions, latency, spark = generate_run(
            config, run_id, scenario, mode, seed, wall_start)
        n1 = insert(client, "junction_metrics", JUNCTION_METRICS_COLUMNS, metrics)
        n2 = insert(client, "signal_decisions", SIGNAL_DECISION_COLUMNS, decisions)
        n3 = insert(client, "system_latency", SYSTEM_LATENCY_COLUMNS, latency)
        n4 = insert(client, "spark_system_metrics", SPARK_METRICS_COLUMNS, spark)
        print(f"{run_id}")
        print(f"  junction_metrics      : {n1} satir")
        print(f"  signal_decisions      : {n2} satir")
        print(f"  system_latency        : {n3} satir")
        print(f"  spark_system_metrics  : {n4} satir")


if __name__ == "__main__":
    main()
