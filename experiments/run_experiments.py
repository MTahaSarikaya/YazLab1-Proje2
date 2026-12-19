"""18 final deney koşusunu sırayla alan otomasyon (CONTRACT.md §3 ve §7).

Koşu sırası: 3 senaryo × 2 mod × 3 tohum. Her koşu kendi `run_id`'siyle
izole edilir ve geçerli koşuların listesi `run_manifest.json`'a yazılır;
`analyze_results.py` yalnızca o listedeki koşuları işler.

Koşu başına yapılanlar ve sebepleri:

  1. Kafka topic'leri silinip yeniden açılır. `startingOffsets=earliest`
     olduğu için topic birikirse ilk batch önceki koşuların kayıtlarını
     tarar; ölçüldü, 113 bin kayıtta yaklaşık 19 saniye sürüyor.
  2. Karar servisi yeniden başlatılır; silinen topic'e abone kalmış bir
     consumer'la koşuya girilmesin diye.
  3. Spark başlatılır ve çıktısı koşunun kendi klasörüne yazılır.
     `docker compose exec -d` çıktıyı yutuyor; bir koşu çöktüğünde sebebi
     ancak bu logdan görülebiliyor.
  4. `batch_id = -1` hazır sinyali beklenir. Bu sinyal görülmeden SUMO
     başlatılmaz, yoksa simülasyonun ilk saniyeleri Spark dinlemeye
     başlamadan akar ve o pencereler kalıcı olarak kaybolur.
  5. SUMO koşturulur, ardından Spark'ın kendi kendine kapanması beklenir;
     15 saniyede kapanmazsa süreç sonlandırılır (CONTRACT §3).
  6. Koşunun sağlık göstergeleri kaydedilir: pencere tamlığı, işleme
     gecikmesi dağılımı, üretilen ve uygulanan komut sayısı.

Kullanım:
    python experiments/run_experiments.py                 # 18 final kosu
    python experiments/run_experiments.py --quick         # kisa duman testi
    python experiments/run_experiments.py --scenarios surge --modes adaptive
"""

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import clickhouse_connect
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TOPIC_RESET_WAIT_S = 3
READY_TIMEOUT_S = 180
READY_POLL_S = 3
# CONTRACT §3: SUMO bittikten en fazla 15 sn sonra Spark hâlâ canlıysa
# ilgili süreç sonlandırılır.
SPARK_SHUTDOWN_GRACE_S = 15

# Bu eşiğin üzerindeki p90 işleme gecikmesi koşuyu şüpheli yapar. Ölçülen
# sağlıklı koşularda ortanca 3.7-5.1 sn; bir koşuda p90 243 sn'ye fırladı
# ve o gecikme adaptif bir koşuda yaşansa kararlar dakikalarca geç ulaşır.
LATENCY_P90_WARN_MS = 30_000

# Duman testi ayarları: otomasyonun kendisini sınamak için kısa ve hızlı.
QUICK_END_S = 150
QUICK_SPEED_FACTOR = 12


def run(cmd, **kwargs):
    """docker compose komutunu proje kökünden çalıştırır."""
    return subprocess.run(cmd, cwd=str(PROJECT_ROOT), shell=False,
                          capture_output=True, text=True, **kwargs)


def compose(*args, **kwargs):
    return run(["docker", "compose", *args], **kwargs)


def load_config(path: Path) -> dict:
    with path.open(encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def clickhouse(config: dict):
    ch = config["clickhouse"]
    # Script host'ta çalışıyor; container adı değil yayınlanan port.
    host = os.environ.get("CLICKHOUSE_HOST", "localhost")
    port = int(os.environ.get("CLICKHOUSE_PORT", ch["port"]))
    return clickhouse_connect.get_client(host=host, port=port,
                                         database=ch["database"])


def reset_topics(config: dict) -> None:
    """Topic'leri silip yeniden açar (bkz. modül başındaki 1. madde)."""
    topics = " ".join(config["kafka"]["topics"].values())
    script = (
        f'for t in {topics}; do '
        f'  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 '
        f'    --delete --topic "$t" >/dev/null 2>&1; '
        f'done; sleep {TOPIC_RESET_WAIT_S}; '
        f'for t in {topics}; do '
        f'  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 '
        f'    --create --if-not-exists --topic "$t" '
        f'    --partitions 1 --replication-factor 1 >/dev/null 2>&1; '
        f'done'
    )
    compose("exec", "-T", "kafka", "bash", "-c", script)


def wait_for_ready(client, run_id: str) -> float:
    """Spark'ın batch_id = -1 hazır sinyalini bekler; geçen süreyi döndürür."""
    started = time.monotonic()
    deadline = started + READY_TIMEOUT_S
    query = ("SELECT count() FROM spark_system_metrics "
             "WHERE run_id = %(run_id)s AND batch_id = -1")
    while time.monotonic() < deadline:
        result = client.query(query, parameters={"run_id": run_id})
        if result.result_rows and result.result_rows[0][0] >= 1:
            return time.monotonic() - started
        time.sleep(READY_POLL_S)
    raise TimeoutError(
        f"{run_id}: hazir sinyali {READY_TIMEOUT_S} sn icinde gelmedi")


def spark_alive() -> bool:
    out = compose("exec", "-T", "spark", "bash", "-c",
                  'ps aux | grep -c "[s]treaming_job.py"')
    return out.stdout.strip() not in ("0", "")


def start_spark(run_id: str, horizon_s: int) -> None:
    # Hedef ufku açıkça veriyoruz: duman testinde Spark 900 sn beklemeyip
    # kısa koşunun sonunda da kendi kendine kapanabilsin, böylece temiz
    # kapanış yolu da sınanmış olsun.
    command = (
        f"/usr/local/bin/run_spark.sh "
        f"--config /app/config.yaml --run-id {run_id} "
        f"--checkpoint-dir /tmp/spark_checkpoints/{run_id} "
        f"--target-sim-ms {horizon_s * 1000} "
        f"> /tmp/spark_{run_id}.log 2>&1"
    )
    compose("exec", "-d", "spark", "bash", "-c", command)


def collect_spark_log(run_id: str, log_path: Path) -> None:
    """Spark logunu container'dan koşunun çıktı klasörüne alır."""
    out = compose("exec", "-T", "spark", "bash", "-c",
                  f"cat /tmp/spark_{run_id}.log 2>/dev/null")
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text(out.stdout, encoding="utf-8")
    compose("exec", "-T", "spark", "bash", "-c",
            f"rm -f /tmp/spark_{run_id}.log; "
            f"rm -rf /tmp/spark_checkpoints/{run_id}")


def stop_spark(run_id: str) -> bool:
    """Spark'ın temiz kapanmasını bekler; kapanmazsa sonlandırır."""
    deadline = time.monotonic() + SPARK_SHUTDOWN_GRACE_S
    while time.monotonic() < deadline:
        if not spark_alive():
            return True
        time.sleep(1)
    compose("exec", "-T", "spark", "bash", "-c",
            "pkill -f streaming_job.py >/dev/null 2>&1")
    return False


def run_sumo(run_id: str, scenario: str, mode: str, seed: int,
             quick: bool, flush_extra_s: int) -> subprocess.CompletedProcess:
    args = [
        "run", "--rm", "-T", "sumo",
        "python", "/app/sumo/traci_bridge.py",
        "--config", "/app/config.yaml",
        "--scenario", scenario,
        "--mode", mode,
        "--seed", str(seed),
        "--run-id", run_id,
        "--output-dir", f"/app/experiments/outputs/{run_id}",
    ]
    if quick:
        # Duman testi: otomasyonun kendisini sinamak icin kisa ve hizli.
        # Gerçek koşuda SUMO ufku flush payı kadar aşar (--end 920, ufuk
        # 900): son pencerenin kapanabilmesi için watermark'ı ilerletecek
        # olaylar gerekiyor. Duman testi de aynı şekli taklit etmezse son
        # pencere hiç yazılmaz ve test boş yere "pencere eksik" der.
        args += ["--end-override", str(QUICK_END_S + flush_extra_s),
                 "--speed-factor", str(QUICK_SPEED_FACTOR)]
    return compose(*args)


def run_health(client, config: dict, run_id: str, horizon_s: int) -> dict:
    """Koşu bittikten sonra sağlık göstergelerini toplar.

    `horizon_s` koşunun gerçek ufku; duman testinde kısaltıldığı için
    beklenen pencere sayısı da ona göre hesaplanır, yoksa her kısa koşu
    yanlışlıkla "pencere eksik" diye işaretlenir.
    """
    junction_count = len(config["network"]["junctions"])
    horizon_ms = horizon_s * 1000
    window_ms = int(config["spark"]["window_duration_s"]) * 1000
    expected = junction_count * (horizon_ms // window_ms)

    row = client.query(
        "SELECT uniqExact((junction_id, window_end_sim_ms)) AS pencere, "
        "       quantile(0.5)(processing_latency_ms) AS ortanca, "
        "       quantile(0.9)(processing_latency_ms) AS p90, "
        "       max(processing_latency_ms) AS maks "
        "FROM junction_metrics "
        "WHERE run_id = %(run_id)s AND window_end_sim_ms <= %(horizon)s",
        parameters={"run_id": run_id, "horizon": horizon_ms},
    ).result_rows[0]

    kararlar = client.query(
        "SELECT count() FROM signal_decisions WHERE run_id = %(run_id)s",
        parameters={"run_id": run_id}).result_rows[0][0]
    uygulanan = client.query(
        "SELECT count() FROM system_latency WHERE run_id = %(run_id)s",
        parameters={"run_id": run_id}).result_rows[0][0]

    pencere = int(row[0] or 0)
    p90 = float(row[2] or 0.0)
    return {
        "pencere": pencere,
        "beklenen_pencere": expected,
        "tamlik_pct": round(100.0 * pencere / expected, 1) if expected else 0.0,
        "ortanca_isleme_ms": round(float(row[1] or 0.0)),
        "p90_isleme_ms": round(p90),
        "maks_isleme_ms": round(float(row[3] or 0.0)),
        "uretilen_karar": kararlar,
        "uygulanan_komut": uygulanan,
        # Gecikme fırlayan koşu sessizce rapora girmesin.
        "supheli": p90 > LATENCY_P90_WARN_MS,
    }


def execute_run(client, config: dict, scenario: str, mode: str, seed: int,
                stamp: str, quick: bool) -> dict:
    run_id = f"{scenario}_{mode}_{seed}_{stamp}"
    out_dir = PROJECT_ROOT / "experiments" / "outputs" / run_id
    print(f"\n>>> {run_id}")

    reset_topics(config)
    compose("restart", "decision_service")
    time.sleep(5)

    horizon_s = (QUICK_END_S if quick
                 else int(config["project"]["simulation_duration_s"]))
    start_spark(run_id, horizon_s)
    ready_s = wait_for_ready(client, run_id)
    print(f"    hazir sinyali: {ready_s:.0f} sn")

    started = time.monotonic()
    result = run_sumo(run_id, scenario, mode, seed, quick,
                      int(config["project"]["flush_extra_s"]))
    sumo_s = time.monotonic() - started
    if result.returncode != 0:
        print(f"    SUMO HATA (rc={result.returncode})")
        print("    " + (result.stderr or result.stdout)[-400:].replace("\n", "\n    "))

    temiz = stop_spark(run_id)
    collect_spark_log(run_id, out_dir / "spark.log")

    health = run_health(client, config, run_id, horizon_s)
    print(f"    sumo {sumo_s:.0f} sn | pencere {health['pencere']}/"
          f"{health['beklenen_pencere']} (%{health['tamlik_pct']}) | "
          f"karar {health['uretilen_karar']} uygulanan {health['uygulanan_komut']} | "
          f"gecikme ortanca {health['ortanca_isleme_ms']} ms p90 {health['p90_isleme_ms']} ms"
          + ("" if temiz else " | spark zorla kapatildi")
          + ("  [SUPHELI]" if health["supheli"] else ""))

    return {
        "run_id": run_id, "scenario": scenario, "mode": mode, "seed": seed,
        # Koşunun gerçek değerlendirme ufku manifest'e yazılıyor: duman
        # testinde kısaltıldığı için analiz 900 sn varsayarsa tamlığı ve
        # throughput'u yanlış hesaplar.
        "horizon_s": horizon_s,
        "sumo_rc": result.returncode, "sumo_sure_s": round(sumo_s, 1),
        "spark_temiz_kapandi": temiz, **health,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="18 final deney kosusu")
    parser.add_argument("--config", default=str(PROJECT_ROOT / "config.yaml"))
    parser.add_argument("--scenarios", nargs="*", default=None)
    parser.add_argument("--modes", nargs="*", default=None)
    parser.add_argument("--seeds", nargs="*", type=int, default=None)
    parser.add_argument("--quick", action="store_true",
                        help="Kisa ve hizli kosu: otomasyonu sinamak icin")
    args = parser.parse_args()

    config = load_config(Path(args.config))
    exp = config["experiments"]
    scenarios = args.scenarios or exp["scenarios"]
    modes = args.modes or exp["modes"]
    seeds = args.seeds or exp["evaluation_seeds"]

    stamp = datetime.now().strftime("%Y%m%d%H%M%S")
    client = clickhouse(config)

    toplam = len(scenarios) * len(modes) * len(seeds)
    print(f"{toplam} kosu alinacak: senaryo={scenarios} mod={modes} tohum={seeds}")
    if args.quick:
        print("DUMAN TESTI: kisa kosular, sonuclar rapora girmez.")

    kayitlar, basarisiz = [], []
    basladi = time.monotonic()
    for seed in seeds:
        for scenario in scenarios:
            for mode in modes:
                try:
                    kayit = execute_run(client, config, scenario, mode, seed,
                                        stamp, args.quick)
                except Exception as exc:  # noqa: BLE001
                    print(f"    KOSU BASARISIZ: {exc.__class__.__name__}: {exc}")
                    basarisiz.append(f"{scenario}_{mode}_{seed}")
                    continue
                if kayit["sumo_rc"] != 0:
                    basarisiz.append(kayit["run_id"])
                else:
                    kayitlar.append(kayit)

    # Manifest: analiz YALNIZCA buradaki kosulari isler.
    manifest_path = PROJECT_ROOT / config["experiments"]["manifest_path"]
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest = {
        "olusturuldu": datetime.now().isoformat(timespec="seconds"),
        "duman_testi": args.quick,
        "kosular": kayitlar,
        "basarisiz": basarisiz,
    }
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    gecen = (time.monotonic() - basladi) / 60.0
    supheli = [k["run_id"] for k in kayitlar if k["supheli"]]
    eksik = [k["run_id"] for k in kayitlar if k["tamlik_pct"] < 100.0]

    print(f"\n{'='*60}")
    print(f"{len(kayitlar)}/{toplam} kosu basarili, {gecen:.0f} dakika")
    print(f"manifest: {manifest_path}")
    if basarisiz:
        print(f"BASARISIZ: {basarisiz}")
    if eksik:
        print(f"PENCERE EKSIK: {eksik}")
    if supheli:
        print(f"GECIKME SUPHELI (p90 > {LATENCY_P90_WARN_MS} ms): {supheli}")
        print("Bu kosular tekrarlanmali; gec ulasan kararlar sonucu bozar.")
    if not (basarisiz or eksik or supheli):
        print("Tum kosular temiz.")

    sys.exit(1 if basarisiz else 0)


if __name__ == "__main__":
    main()
