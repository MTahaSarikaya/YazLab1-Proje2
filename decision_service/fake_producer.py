"""Sahte pencere üreteci — karar servisini SUMO ve Spark olmadan test eder.

Aşama 2'de gerçek veri yolu henüz yok: SUMO ağı çizilmemiş, Spark işi
yazılmamış. Bu script `traffic.metrics` topic'ine CONTRACT.md §5'teki
şemada pencere basarak karar servisini tek başına çalıştırılabilir hale
getiriyor.

Sahte veriyle test etmenin gerçek simülasyona göre bir üstünlüğü de var:
istenen deseni tam olarak kurabiliyoruz. "Tam üç pencere yüksek kalsın,
sonra rahatlasın" gibi bir senaryoyu SUMO'da ayarlamak zorken burada
senaryo tablosunda bir satır.

Kullanım:
    python decision_service/fake_producer.py --scenario surge
    python decision_service/fake_producer.py --scenario switch --speed 10

Senaryolar:
    normal   Sakin trafik; hiç plan değişikliği beklenmiyor.
    surge    Yoğunluk yükselir, plan devreye girer, sonra rahatlayıp
             sabit plana dönülür.
    switch   Önce ana yol, sonra yan yol tıkanır; plan_1'den plan_2'ye
             doğrudan geçiş beklenir.
    flap     Yoğunluk eşiğin etrafında gidip gelir; hysteresis ve kilit
             sayesinde plan salınmamalı.
"""

import argparse
import json
import os
import time

import yaml
from kafka import KafkaProducer

CONFIG_PATH = os.environ.get("CONFIG_PATH", "config.yaml")

WINDOW_MS = 10_000

# Hazır gösterge setleri. Değerler config.yaml'daki eşiklere göre
# seçildi: "high" üç göstergeyi de giriş eşiğinin üstüne çıkarır,
# "calm" üçünü de çıkış eşiğinin altına indirir, "edge" ise giriş ile
# çıkış eşiği ARASINDA kalır — hysteresis'in test edildiği yer burası.
LEVELS = {
    "calm": {"avg_queue_length": 2.0, "avg_waiting_time_s": 4.0,
             "avg_lane_occupancy_pct": 12.0},
    "medium": {"avg_queue_length": 7.0, "avg_waiting_time_s": 13.0,
               "avg_lane_occupancy_pct": 33.0},
    "edge": {"avg_queue_length": 10.0, "avg_waiting_time_s": 20.0,
             "avg_lane_occupancy_pct": 48.0},
    "high": {"avg_queue_length": 18.0, "avg_waiting_time_s": 38.0,
             "avg_lane_occupancy_pct": 68.0},
}

# (seviye, ana yol şerit başı kuyruk, yan yol şerit başı kuyruk, kaç pencere)
SCENARIOS = {
    "normal": [
        ("calm", 1.0, 0.8, 30),
    ],
    "surge": [
        ("calm", 1.0, 0.8, 5),
        ("medium", 4.0, 2.0, 3),
        ("high", 11.0, 3.0, 12),
        ("calm", 1.5, 1.0, 20),
    ],
    "switch": [
        ("calm", 1.0, 0.8, 3),
        ("high", 11.0, 2.0, 12),    # ana yol tikali -> plan_1
        ("high", 3.0, 13.0, 20),    # yan yol tikali -> plan_2'ye gecis
        ("calm", 1.0, 1.0, 20),
    ],
    "flap": [
        ("calm", 1.0, 0.8, 3),
        # Giriş ve çıkış eşiği arasında gidip gelen değerler. Tek eşikli
        # bir sistem burada sürekli plan değiştirirdi.
        ("high", 9.0, 3.0, 2),
        ("edge", 8.0, 3.0, 2),
        ("high", 9.0, 3.0, 2),
        ("edge", 8.0, 3.0, 2),
        ("high", 9.0, 3.0, 2),
        ("edge", 8.0, 3.0, 2),
        ("calm", 1.0, 1.0, 10),
    ],
}


def load_config(path: str) -> dict:
    with open(path, encoding="utf-8") as handle:
        config = yaml.safe_load(handle)
    if os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        config["kafka"]["bootstrap_servers"] = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    return config


def build_window(run_id: str, junction_id: str, sim_time_ms: int,
                 level: str, main_queue: float, side_queue: float,
                 mode: str = "adaptive") -> dict:
    """CONTRACT §5'teki traffic.metrics şemasında bir pencere üretir."""
    metrics = LEVELS[level]
    now_ms = int(time.time() * 1000)
    return {
        "run_id": run_id,
        "scenario": "fake",
        "mode": mode,
        "seed": 0,
        "junction_id": junction_id,
        # Gerçek işte Spark bunu son görülen plandan türetir; burada sabit,
        # karar servisi kendi durumunu zaten kendi tutuyor.
        "active_plan": "fixed",
        "window_start_sim_ms": sim_time_ms - WINDOW_MS,
        "window_end_sim_ms": sim_time_ms,
        "source_max_wall_ms": now_ms,
        "processed_wall_ms": now_ms,
        "processing_latency_ms": 0,
        "avg_queue_length": metrics["avg_queue_length"],
        "main_queue_per_lane": main_queue,
        "side_queue_per_lane": side_queue,
        "avg_waiting_time_s": metrics["avg_waiting_time_s"],
        "avg_speed_mps": 4.5,
        "avg_lane_occupancy_pct": metrics["avg_lane_occupancy_pct"],
        "record_count": 30,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Sahte traffic.metrics ureteci")
    parser.add_argument("--config", default=CONFIG_PATH)
    parser.add_argument("--scenario", default="surge", choices=sorted(SCENARIOS))
    parser.add_argument("--run-id", default=None,
                        help="Varsayilan: fake_<senaryo>_<zaman damgasi>")
    parser.add_argument("--junctions", default="J1",
                        help="Virgulle ayrilmis kavsak listesi, orn. J1,J2,J3")
    parser.add_argument("--speed", type=float, default=5.0,
                        help="Saniyede kac pencere basilsin (varsayilan 5)")
    # fixed modda karar servisi hicbir komut uretmemeli; bu bayrak o
    # kurali sahte veriyle dogrulamak icin var.
    parser.add_argument("--mode", default="adaptive",
                        choices=("adaptive", "fixed"))
    args = parser.parse_args()

    config = load_config(args.config)
    bootstrap = config["kafka"]["bootstrap_servers"]
    topic = config["kafka"]["topics"]["metrics"]

    run_id = args.run_id or f"fake_{args.scenario}_{time.strftime('%Y%m%d%H%M%S')}"
    junctions = [j.strip() for j in args.junctions.split(",") if j.strip()]

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        linger_ms=5,
    )

    print(f"Senaryo   : {args.scenario}")
    print(f"Mod       : {args.mode}")
    print(f"run_id    : {run_id}")
    print(f"Kavsaklar : {', '.join(junctions)}")
    print(f"Topic     : {topic} @ {bootstrap}")
    print(f"Hiz       : saniyede {args.speed} pencere\n")

    delay = 1.0 / args.speed if args.speed > 0 else 0.0
    sim_time_ms = 0
    total = 0

    for level, main_queue, side_queue, count in SCENARIOS[args.scenario]:
        print(f"-- {count} pencere x {level} "
              f"(ana {main_queue}, yan {side_queue}) --")
        for _ in range(count):
            sim_time_ms += WINDOW_MS
            for junction_id in junctions:
                window = build_window(run_id, junction_id, sim_time_ms,
                                      level, main_queue, side_queue,
                                      mode=args.mode)
                producer.send(topic, key=junction_id, value=window)
                total += 1
            producer.flush()
            if delay:
                time.sleep(delay)

    print(f"\nToplam {total} pencere basildi "
          f"({sim_time_ms // 1000} simulasyon saniyesi).")
    producer.close()


if __name__ == "__main__":
    main()
