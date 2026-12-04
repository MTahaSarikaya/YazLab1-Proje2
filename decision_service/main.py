"""Karar servisi — eşik kurallarını uygulayıp sinyal planını değiştirir.

Spark'tan tamamen ayrı bir süreç. Bu ayrım bilinçli ve puanlanan bir
gereksinim: analiz katmanı (Spark) yalnızca gösterge üretir, kontrol
kararını bu servis verir.

Akış:
    traffic.metrics  -->  [eşik kuralları]  -->  signal.commands  -->  TraCI
                                      |
                                      +-------->  ClickHouse (signal_decisions)

Kuralların kendisi rules.py içinde ve hiçbir G/Ç bilmiyor; burada sadece
Kafka ve ClickHouse bağlantıları kuruluyor.
"""

import json
import os
import signal
import sys
import time

import clickhouse_connect
import yaml
from kafka import KafkaConsumer, KafkaProducer

from decision_service.rules import DecisionConfig, JunctionState, evaluate

CONFIG_PATH = os.environ.get("CONFIG_PATH", "/app/config.yaml")

# Kafka ve ClickHouse, compose sağlık kontrollerine rağmen ilk saniyelerde
# bağlantı reddedebiliyor. Servis bu yüzden hemen pes etmiyor.
CONNECT_RETRIES = 30
CONNECT_RETRY_DELAY_S = 2

SIGNAL_DECISION_COLUMNS = [
    "command_id",
    "run_id",
    "junction_id",
    "from_plan",
    "target_plan",
    "congestion_level",
    "dominant_approach",
    "reason",
    "sim_time_ms",
    "decided_wall_ms",
]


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


def _retry(description: str, factory):
    """Bağlantıyı birkaç kez dener; her denemeyi loglar."""
    last_error = None
    for attempt in range(1, CONNECT_RETRIES + 1):
        try:
            return factory()
        except Exception as exc:  # noqa: BLE001 - sebebi loglanıp yeniden denenir
            last_error = exc
            print(f"  {description} baglanamadi "
                  f"({attempt}/{CONNECT_RETRIES}): {exc.__class__.__name__}")
            time.sleep(CONNECT_RETRY_DELAY_S)
    raise RuntimeError(f"{description} baglantisi kurulamadi: {last_error}")


def connect_consumer(config: dict) -> KafkaConsumer:
    topics = config["kafka"]["topics"]
    bootstrap = config["kafka"]["bootstrap_servers"]

    def factory():
        return KafkaConsumer(
            topics["metrics"],
            bootstrap_servers=bootstrap,
            # Servis koşular arasında ayakta kalıyor. "latest" ile
            # başlıyoruz ki yeniden başlatıldığında eski koşuların
            # pencerelerini yeniden işlemesin.
            auto_offset_reset="latest",
            enable_auto_commit=True,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            # consumer_timeout_ms AYARLANMIYOR. Varsayılanı sonsuz; bir
            # değer verilirse o süre kadar mesaj gelmediğinde döngü biter,
            # süreç kapanır ve compose servisi sürekli yeniden başlatır.
            # Bu servis koşular arasında da ayakta kalmalı.
        )

    return _retry("Kafka consumer", factory)


def connect_producer(config: dict) -> KafkaProducer:
    bootstrap = config["kafka"]["bootstrap_servers"]
    linger_ms = int(config["kafka"].get("producer_linger_ms", 5))

    def factory():
        return KafkaProducer(
            bootstrap_servers=bootstrap,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
            # Düşük linger: komut TraCI'ye bekletilmeden gitsin. Her
            # milisaniye uçtan uca gecikme ölçümüne giriyor.
            linger_ms=linger_ms,
        )

    return _retry("Kafka producer", factory)


def connect_clickhouse(config: dict):
    ch = config["clickhouse"]

    def factory():
        client = clickhouse_connect.get_client(
            host=ch["host"], port=ch["port"], database=ch["database"])
        client.command("SELECT 1")
        return client

    return _retry("ClickHouse", factory)


def build_command(decision, metrics: dict, decided_wall_ms: int) -> dict:
    """signal.commands mesajını kurar (CONTRACT §5)."""
    run_id = metrics["run_id"]
    return {
        "command_id": (f"cmd_{run_id}_{decision.junction_id}"
                       f"_{decision.sim_time_ms}"),
        "run_id": run_id,
        "junction_id": decision.junction_id,
        "from_plan": decision.from_plan,
        "target_plan": decision.target_plan,
        "congestion_level": decision.congestion_level,
        "dominant_approach": decision.dominant_approach,
        "reason": decision.reason,
        "sim_time_ms": decision.sim_time_ms,
        # Kararı tetikleyen en son ham ölçümün gerçek saati. TraCI planı
        # uyguladığında bu damgadan uçtan uca gecikmeyi hesaplayacak.
        "source_max_wall_ms": metrics.get("source_max_wall_ms"),
        "decided_wall_ms": decided_wall_ms,
    }


class DecisionService:
    """Metrik akışını dinleyip plan komutları üreten servis."""

    def __init__(self, config: dict):
        self.config = config
        self.decision_config = DecisionConfig.from_config(config)
        self.topics = config["kafka"]["topics"]

        self.consumer = None
        self.producer = None
        self.clickhouse = None

        # Aktif koşu ve o koşuya ait kavşak durumları.
        self.run_id = None
        self.states = {}
        self.decision_count = 0
        self.running = True

    def connect(self) -> None:
        print("Baglantilar kuruluyor...")
        self.clickhouse = connect_clickhouse(self.config)
        self.producer = connect_producer(self.config)
        self.consumer = connect_consumer(self.config)
        print(f"  Kafka      : {self.config['kafka']['bootstrap_servers']}")
        print(f"  ClickHouse : {self.config['clickhouse']['host']}:"
              f"{self.config['clickhouse']['port']}")
        print(f"  Dinlenen   : {self.topics['metrics']}")
        print(f"  Yazilan    : {self.topics['commands']} + signal_decisions")

    def reset_for_run(self, run_id: str) -> None:
        """Yeni koşu görülünce hafızayı sıfırlar (CONTRACT §7).

        Ardışık pencere sayaçları ve son plan değişim zamanı koşuya özel.
        Taşınırlarsa yeni koşunun ilk kararları önceki koşunun geçmişine
        göre verilir ve deney kirlenir.
        """
        self.run_id = run_id
        self.states = {}
        self.decision_count = 0
        print(f"\n[{run_id}] yeni kosu — karar hafizasi sifirlandi")

    def handle(self, metrics: dict) -> None:
        run_id = metrics.get("run_id")
        if run_id is None:
            return

        if run_id != self.run_id:
            self.reset_for_run(run_id)

        # Sabit zamanlı koşuda karar üretilmez ve tabloya yazılmaz; bu
        # koşular adaptif kontrolün karşılaştırma tabanı.
        if metrics.get("mode") != "adaptive":
            return

        junction_id = metrics.get("junction_id")
        if junction_id is None:
            return

        state = self.states.get(junction_id)
        if state is None:
            state = JunctionState(junction_id=junction_id)
            self.states[junction_id] = state

        decision = evaluate(state, metrics, self.decision_config)
        if decision is None:
            return

        self.emit(decision, metrics)

    def emit(self, decision, metrics: dict) -> None:
        decided_wall_ms = int(time.time() * 1000)
        command = build_command(decision, metrics, decided_wall_ms)

        # Önce kontrol yolu: komut Kafka'ya gitsin. Analitik yazma
        # başarısız olsa bile simülasyon doğru planla devam etmeli.
        self.producer.send(self.topics["commands"],
                           key=decision.junction_id, value=command)
        self.producer.flush()

        self.decision_count += 1
        print(f"  [{decision.sim_time_ms // 1000:>4} sn] {decision.junction_id}: "
              f"{decision.from_plan} -> {decision.target_plan} "
              f"({decision.congestion_level}, {decision.dominant_approach}, "
              f"{decision.reason})")

        try:
            row = [command[name] for name in SIGNAL_DECISION_COLUMNS]
            self.clickhouse.insert("signal_decisions", [row],
                                   column_names=SIGNAL_DECISION_COLUMNS)
        except Exception as exc:  # noqa: BLE001
            # Komut zaten gönderildi; burada durursak simülasyon yanlış
            # planla devam eder. Kaydı kaybettiğimizi yüksek sesle
            # söyleyip devam ediyoruz, sessizce yutmuyoruz.
            print(f"  UYARI: signal_decisions yazilamadi "
                  f"({exc.__class__.__name__}: {exc}) — komut gonderildi, "
                  f"kayit kayboldu: {command['command_id']}", file=sys.stderr)

    def run(self) -> None:
        print("Karar servisi dinlemede.\n")
        for message in self.consumer:
            if not self.running:
                break
            try:
                self.handle(message.value)
            except Exception as exc:  # noqa: BLE001
                # Tek bir bozuk mesaj servisi düşürmemeli: 18 koşuluk
                # deney gecenin ortasında yarıda kalmasın.
                print(f"  UYARI: mesaj islenemedi "
                      f"({exc.__class__.__name__}: {exc})", file=sys.stderr)

    def stop(self, *_args) -> None:
        self.running = False
        if self.consumer is not None:
            self.consumer.close()


def main() -> None:
    config = load_config(CONFIG_PATH)
    decision = config["decision"]

    print("Karar servisi basliyor.")
    print(f"  Esik kurallari: "
          f"escalate={decision['consecutive_windows_to_escalate']} pencere, "
          f"relax={decision['consecutive_windows_to_relax']} pencere, "
          f"min_plan_hold={decision['min_plan_hold_sim_s']} sn")
    print(f"  Gecis marji   : {decision['approach_switch_margin']}x, "
          f"taban {decision['approach_switch_min_queue_per_lane']} arac/serit")

    service = DecisionService(config)
    # docker compose down sırasında düzgün kapanmak için.
    signal.signal(signal.SIGTERM, service.stop)
    signal.signal(signal.SIGINT, service.stop)

    service.connect()
    service.run()


if __name__ == "__main__":
    main()
