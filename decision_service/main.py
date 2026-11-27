"""Karar servisi — eşik kurallarını uygulayıp sinyal planını değiştirir.

AŞAMA 1 YER TUTUCUSU. Gerçek karar mantığı Aşama 2'de yazılacak:
traffic.metrics akışını dinleyip kavşakları low/medium/high sınıflandırma,
ardışık pencere sayımı, hysteresis, minimum plan tutma süresi ve
signal.commands topic'ine komut yazma.

Şu an yalnızca ayakta duruyor ki "docker compose up" tüm yığını eksiksiz
kaldırabilsin ve Aşama 1 kanıt testleri sırasında servis listesi gerçek
haliyle görünsün.
"""

import os
import time

import yaml

CONFIG_PATH = os.environ.get("CONFIG_PATH", "/app/config.yaml")


def load_config(path: str) -> dict:
    """config.yaml'ı okur.

    Ortam değişkenleri dosyadaki değerleri ezer (CONTRACT §1): container
    içinden kafka:9092, host'tan localhost:29092 ile çalışabilmek için.
    """
    with open(path, encoding="utf-8") as handle:
        config = yaml.safe_load(handle)

    kafka = config.setdefault("kafka", {})
    clickhouse = config.setdefault("clickhouse", {})

    if os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        kafka["bootstrap_servers"] = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    if os.environ.get("CLICKHOUSE_HOST"):
        clickhouse["host"] = os.environ["CLICKHOUSE_HOST"]
    if os.environ.get("CLICKHOUSE_PORT"):
        clickhouse["port"] = int(os.environ["CLICKHOUSE_PORT"])

    return config


def main() -> None:
    config = load_config(CONFIG_PATH)
    decision = config["decision"]

    print("Karar servisi basladi (Asama 1 yer tutucusu).")
    print(f"  Kafka      : {config['kafka']['bootstrap_servers']}")
    print(f"  Metrik akisi: {config['kafka']['topics']['metrics']}")
    print(f"  Komut akisi : {config['kafka']['topics']['commands']}")
    print(
        "  Esik kurallari: "
        f"escalate={decision['consecutive_windows_to_escalate']} pencere, "
        f"relax={decision['consecutive_windows_to_relax']} pencere, "
        f"min_plan_hold={decision['min_plan_hold_sim_s']} sn"
    )
    print("Karar mantigi Asama 2'de eklenecek; servis bekleme modunda.")

    # Konteyner ayakta kalsın diye bekliyoruz. Aşama 2'de burası Kafka
    # consumer döngüsüyle değişecek.
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
