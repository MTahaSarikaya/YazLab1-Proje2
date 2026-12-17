"""SUMO TraCI <-> Kafka veri köprüsü ve canlı sinyal kontrolü (CONTRACT.md §3-7).

Bu modül SUMO simülasyonunu sabit hız faktörüyle (varsayılan speed_factor=4.0)
çalıştırır ve kapalı döngünün iki ucunu yönetir:
  1) Her simülasyon saniyesinde (1 Hz) config.yaml'da tanımlı tüm giriş
     şeritlerinin ham ölçümlerini Kafka `traffic.raw` topic'ine basar.
  2) `--mode adaptive` iken Kafka `signal.commands` topic'ini simülasyon
     döngüsünde non-blocking `poll(timeout_ms=0)` ile dinler; yalnızca aktif
     `run_id`'ye ait komutları sarı fazı atlamadan (`safe_set_program`) canlı
     uygular ve uçtan uca gecikmeyi (`applied_wall_ms - source_max_wall_ms`)
     ClickHouse `traffic_db.system_latency` tablosuna kaydeder.
  3) `--mode fixed` iken hiçbir komut dinlemez/uygulamaz ve `system_latency`
     tablosuna yazmaz.

Çalıştırma (CONTRACT.md §7):
    docker compose run --rm sumo python /app/sumo/traci_bridge.py \\
      --config /app/config.yaml \\
      --scenario <normal|surge|lane_drop> \\
      --mode <fixed|adaptive> \\
      --seed <int> \\
      --run-id <run_id> \\
      --output-dir /app/experiments/outputs/<run_id>
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import clickhouse_connect
import traci
import yaml
from kafka import KafkaConsumer, KafkaProducer

CONNECT_RETRIES = 20
CONNECT_RETRY_DELAY_S = 2.0

SYSTEM_LATENCY_COLUMNS = [
    "command_id",
    "run_id",
    "junction_id",
    "target_plan",
    "sim_time_ms",
    "source_max_wall_ms",
    "decided_wall_ms",
    "applied_wall_ms",
    "e2e_latency_ms",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="SUMO TraCI <-> Kafka veri ve kontrol köprüsü (CONTRACT.md §7)"
    )
    parser.add_argument("--config", default="/app/config.yaml",
                        help="config.yaml dosya yolu")
    parser.add_argument("--scenario", required=True,
                        choices=["normal", "surge", "lane_drop"],
                        help="Koşulacak trafik senaryosu")
    parser.add_argument("--mode", required=True,
                        choices=["fixed", "adaptive"],
                        help="Kontrol modu (fixed komut uygulamaz)")
    parser.add_argument("--seed", required=True, type=int,
                        help="SUMO rastgelelik tohumu")
    parser.add_argument("--run-id", required=True,
                        help="Koşuya özgü benzersiz run_id")
    parser.add_argument("--output-dir", required=True,
                        help="tripinfo.xml ve summary.xml çıktı klasörü")
    parser.add_argument("--gui", action="store_true",
                        help="Yerel görsel doğrulama için sumo-gui kullan")
    parser.add_argument("--speed-factor", type=float, default=None,
                        help="config.yaml'daki speed_factor değerini ezer (0 = sınırsız hız)")
    parser.add_argument("--end-override", type=int, default=None,
                        help="Yalnızca kısa smoke test için bitiş saniyesini ezer")
    return parser.parse_args()


def load_config(path: str) -> tuple[dict, Path]:
    """config.yaml'ı yükler; ortam değişkenleri dosya değerlerini ezer (CONTRACT §1)."""
    config_path = Path(path).resolve()
    with config_path.open(encoding="utf-8") as handle:
        config = yaml.safe_load(handle)

    kafka_cfg = config.setdefault("kafka", {})
    ch_cfg = config.setdefault("clickhouse", {})

    if os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        kafka_cfg["bootstrap_servers"] = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    if os.environ.get("CLICKHOUSE_HOST"):
        ch_cfg["host"] = os.environ["CLICKHOUSE_HOST"]
    if os.environ.get("CLICKHOUSE_PORT"):
        ch_cfg["port"] = int(os.environ["CLICKHOUSE_PORT"])

    return config, config_path.parent


def resolve_project_path(base_dir: Path, raw_path: str) -> str:
    """Göreli yolları config.yaml kök dizinine göre mutlak yola çevirir."""
    p = Path(raw_path)
    if p.is_absolute():
        return str(p)
    return str((base_dir / p).resolve())


def _retry_connect(description: str, factory):
    """Geçici başlangıç bağlantı hatalarında kontrollü yeniden deneme yapar."""
    last_exc: Exception | None = None
    for attempt in range(1, CONNECT_RETRIES + 1):
        try:
            return factory()
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            print(
                f"{description} baglanamadi ({attempt}/{CONNECT_RETRIES}): "
                f"{exc.__class__.__name__}: {exc}",
                file=sys.stderr,
                flush=True,
            )
            time.sleep(CONNECT_RETRY_DELAY_S)
    raise RuntimeError(f"{description} baglantisi kurulamadi: {last_exc}")


def connect_producer(config: dict) -> KafkaProducer:
    """Düşük gecikmeli (linger_ms=5) Kafka producer bağlantısı açar."""
    bootstrap = config["kafka"]["bootstrap_servers"]
    linger_ms = int(config["kafka"].get("producer_linger_ms", 5))
    return _retry_connect(
        f"Kafka producer ({bootstrap})",
        lambda: KafkaProducer(
            bootstrap_servers=bootstrap,
            linger_ms=linger_ms,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        ),
    )


def connect_command_consumer(config: dict) -> KafkaConsumer:
    """signal.commands topic'ini dinleyen Kafka consumer açar ve partition'ları ısındırır."""
    bootstrap = config["kafka"]["bootstrap_servers"]
    commands_topic = config["kafka"]["topics"]["commands"]

    def factory():
        consumer = KafkaConsumer(
            commands_topic,
            bootstrap_servers=bootstrap,
            auto_offset_reset="latest",
            enable_auto_commit=True,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )
        # Partition atamasının döngüden önce oturması için kısa ısındırma poll'u.
        consumer.poll(timeout_ms=200)
        return consumer

    return _retry_connect(f"Kafka command consumer ({commands_topic})", factory)


def connect_clickhouse(config: dict):
    """system_latency kaydı için HTTP üzerinden clickhouse-connect istemcisi açar."""
    ch = config["clickhouse"]
    return _retry_connect(
        f"ClickHouse ({ch['host']}:{ch['port']}/{ch['database']})",
        lambda: clickhouse_connect.get_client(
            host=ch["host"],
            port=int(ch["port"]),
            database=ch["database"],
        ),
    )


def safe_set_program(tls_id: str, target_plan: str) -> None:
    """Sarı ışığı atlamadan yeni sinyal programına güvenli geçiş yapar.

    Tüm planlar ortak 4 fazlı (0: main G, 1: main y, 2: side G, 3: side y)
    ve ortak 60 sn çevrimli yapıdadır. setProgram() ardından aktif faz indeksi
    korunarak doğrudan G -> r (sarı atlama) anomalisi engellenir.
    """
    cur_phase = traci.trafficlight.getPhase(tls_id)
    now = traci.simulation.getTime()
    next_switch = traci.trafficlight.getNextSwitch(tls_id)
    remaining = max(1.0, next_switch - now)

    traci.trafficlight.setProgram(tls_id, target_plan)
    traci.trafficlight.setPhase(tls_id, cur_phase)

    logics = traci.trafficlight.getAllProgramLogics(tls_id)
    prog_logic = next((lg for lg in logics if lg.programID == target_plan), None)
    if prog_logic is not None and cur_phase < len(prog_logic.phases):
        new_dur = prog_logic.phases[cur_phase].duration
        if cur_phase in (1, 3):
            # Sarı faz yarıda kesilmez.
            traci.trafficlight.setPhaseDuration(tls_id, remaining)
        else:
            traci.trafficlight.setPhaseDuration(tls_id, min(remaining, new_dur))


def build_sumo_command(
    config: dict,
    base_dir: Path,
    scenario: str,
    seed: int,
    end_sim_s: int,
    output_dir: Path,
    use_gui: bool,
) -> list[str]:
    """CONTRACT.md §3 ve §7'ye uygun SUMO başlatma komutunu üretir."""
    net_cfg = config["network"]
    net_file = resolve_project_path(base_dir, net_cfg["net_file"])
    tls_file = resolve_project_path(base_dir, net_cfg["tls_file"])
    rou_file = resolve_project_path(base_dir, net_cfg["scenarios"][scenario])

    add_files = [tls_file]
    extra_add = net_cfg.get("scenario_additionals", {}).get(scenario)
    if extra_add:
        add_files.append(resolve_project_path(base_dir, extra_add))

    output_dir.mkdir(parents=True, exist_ok=True)
    tripinfo_path = str(output_dir / "tripinfo.xml")
    summary_path = str(output_dir / "summary.xml")

    binary = "sumo-gui" if use_gui else "sumo"
    cmd = [
        binary,
        "--net-file", net_file,
        "--route-files", rou_file,
        "--additional-files", ",".join(add_files),
        "--seed", str(seed),
        "--end", str(end_sim_s),
        "--time-to-teleport", "-1",
        "--tripinfo-output", tripinfo_path,
        "--tripinfo-output.write-unfinished", "true",
        "--summary-output", summary_path,
        "--no-step-log", "true",
    ]
    if use_gui:
        cmd.append("--start")
    return cmd


def collect_step_records(
    junctions: list[dict],
    run_id: str,
    scenario: str,
    mode: str,
    seed: int,
    sim_time_ms: int,
    wall_time_ms: int,
) -> list[tuple[str, dict]]:
    """O simülasyon saniyesinde tüm giriş şeritlerinin ölçümlerini okur (CONTRACT §4-5)."""
    records: list[tuple[str, dict]] = []
    for junction in junctions:
        junction_id = junction["id"]
        tls_id = junction["tls_id"]
        active_plan = traci.trafficlight.getProgram(tls_id)

        for approach in ("main", "side"):
            for lane_id in junction["lanes"][approach]:
                vehicle_count = int(traci.lane.getLastStepVehicleNumber(lane_id))
                halting_count = int(traci.lane.getLastStepHaltingNumber(lane_id))
                if vehicle_count > 0:
                    waiting_time_sum_s = round(float(traci.lane.getWaitingTime(lane_id)), 3)
                    mean_speed_mps: float | None = round(
                        float(traci.lane.getLastStepMeanSpeed(lane_id)), 3
                    )
                else:
                    waiting_time_sum_s = 0.0
                    mean_speed_mps = None
                # SUMO 1.20.0 getLastStepOccupancy() 0.0-1.0 oranı döner; CONTRACT §4 0.0-100.0 (%) bekler.
                lane_occupancy_pct = round(
                    float(traci.lane.getLastStepOccupancy(lane_id)) * 100.0, 3
                )

                payload = {
                    "run_id": run_id,
                    "scenario": scenario,
                    "mode": mode,
                    "seed": seed,
                    "junction_id": junction_id,
                    "lane_id": lane_id,
                    "approach": approach,
                    "active_plan": active_plan,
                    "sim_time_ms": sim_time_ms,
                    "wall_time_ms": wall_time_ms,
                    "halting_count": halting_count,
                    "vehicle_count": vehicle_count,
                    "waiting_time_sum_s": waiting_time_sum_s,
                    "mean_speed_mps": mean_speed_mps,
                    "lane_occupancy_pct": lane_occupancy_pct,
                }
                records.append((junction_id, payload))
    return records


def poll_and_apply_commands(
    consumer: KafkaConsumer,
    ch_client: Any,
    active_run_id: str,
    junction_lookup: dict[str, dict],
    applied_command_ids: set[str],
    current_sim_s: float,
) -> int:
    """signal.commands topic'ini non-blocking okur, aktif run_id komutlarını uygular."""
    polled = consumer.poll(timeout_ms=0)
    if not polled:
        return 0

    applied_count = 0
    latency_rows: list[list[Any]] = []

    for records in polled.values():
        for msg in records:
            cmd = msg.value
            if not isinstance(cmd, dict):
                continue
            if cmd.get("run_id") != active_run_id:
                continue

            command_id = str(cmd.get("command_id", ""))
            if command_id and command_id in applied_command_ids:
                continue

            junction_id = str(cmd.get("junction_id", ""))
            target_plan = str(cmd.get("target_plan", ""))
            j_info = junction_lookup.get(junction_id)
            if j_info is None:
                print(
                    f"  [UYARI] Bilinmeyen kavsak komutu yoksayildi: {junction_id}",
                    file=sys.stderr,
                    flush=True,
                )
                continue

            allowed_plans = set(j_info["plans"].values())
            if target_plan not in allowed_plans:
                print(
                    f"  [UYARI] Gecersiz plan komutu yoksayildi: "
                    f"{junction_id} -> {target_plan}",
                    file=sys.stderr,
                    flush=True,
                )
                continue

            tls_id = j_info["tls_id"]
            safe_set_program(tls_id, target_plan)
            applied_wall_ms = int(time.time() * 1000)
            if command_id:
                applied_command_ids.add(command_id)

            source_max_wall_ms = int(cmd.get("source_max_wall_ms", applied_wall_ms))
            decided_wall_ms = int(cmd.get("decided_wall_ms", applied_wall_ms))
            cmd_sim_time_ms = int(cmd.get("sim_time_ms", int(round(current_sim_s * 1000))))
            e2e_latency_ms = max(0, applied_wall_ms - source_max_wall_ms)

            latency_rows.append([
                command_id,
                active_run_id,
                junction_id,
                target_plan,
                cmd_sim_time_ms,
                source_max_wall_ms,
                decided_wall_ms,
                applied_wall_ms,
                e2e_latency_ms,
            ])
            applied_count += 1
            print(
                f"  [sim={current_sim_s:5.0f}s] KOMUT UYGULANDI: {junction_id} "
                f"{cmd.get('from_plan', '?')} -> {target_plan} "
                f"(e2e={e2e_latency_ms} ms, reason={cmd.get('reason', '')})",
                flush=True,
            )

    if latency_rows and ch_client is not None:
        try:
            ch_client.insert(
                "system_latency",
                latency_rows,
                column_names=SYSTEM_LATENCY_COLUMNS,
            )
        except Exception as exc:  # noqa: BLE001
            print(
                f"  [UYARI] system_latency yazilamadi: {exc.__class__.__name__}: {exc}",
                file=sys.stderr,
                flush=True,
            )

    return applied_count


def main() -> None:
    args = parse_args()
    config, base_dir = load_config(args.config)

    proj_cfg = config["project"]
    sim_duration_s = int(proj_cfg["simulation_duration_s"])
    flush_extra_s = int(proj_cfg["flush_extra_s"])
    end_sim_s = args.end_override if args.end_override is not None else (sim_duration_s + flush_extra_s)
    speed_factor = (
        float(args.speed_factor)
        if args.speed_factor is not None
        else float(proj_cfg.get("speed_factor", 4.0))
    )
    step_wall_interval_s = (1.0 / speed_factor) if speed_factor > 0 else 0.0

    raw_topic = config["kafka"]["topics"]["raw"]
    junctions = config["network"]["junctions"]
    junction_lookup = {j["id"]: j for j in junctions}
    output_dir = Path(args.output_dir)

    producer = connect_producer(config)
    cmd_consumer: KafkaConsumer | None = None
    ch_client: Any = None
    if args.mode == "adaptive":
        cmd_consumer = connect_command_consumer(config)
        ch_client = connect_clickhouse(config)

    sumo_cmd = build_sumo_command(
        config=config,
        base_dir=base_dir,
        scenario=args.scenario,
        seed=args.seed,
        end_sim_s=end_sim_s,
        output_dir=output_dir,
        use_gui=args.gui,
    )

    print(
        f"TraCI koprusu basliyor: run_id={args.run_id} scenario={args.scenario} "
        f"mode={args.mode} seed={args.seed} end={end_sim_s}s speed_factor={speed_factor}",
        flush=True,
    )

    total_messages = 0
    total_commands_applied = 0
    applied_command_ids: set[str] = set()
    started_monotonic = time.monotonic()
    traci.start(sumo_cmd)

    try:
        # Tüm kavşakları başlangıçta sözleşmedeki varsayılan plana (fixed) al.
        for junction in junctions:
            default_plan = junction["plans"]["default"]
            traci.trafficlight.setProgram(junction["tls_id"], default_plan)

        # CONTRACT §8.1: Döngü getMinExpectedNumber() ile değil getTime() < 920 ile biter.
        step_index = 0
        while traci.simulation.getTime() < end_sim_s:
            # Adaptive modda gelen komutları non-blocking dinle ve canlı uygula.
            if cmd_consumer is not None:
                total_commands_applied += poll_and_apply_commands(
                    consumer=cmd_consumer,
                    ch_client=ch_client,
                    active_run_id=args.run_id,
                    junction_lookup=junction_lookup,
                    applied_command_ids=applied_command_ids,
                    current_sim_s=traci.simulation.getTime(),
                )

            traci.simulationStep()
            step_index += 1

            sim_time_s = traci.simulation.getTime()
            sim_time_ms = int(round(sim_time_s * 1000))
            wall_time_ms = int(time.time() * 1000)

            step_records = collect_step_records(
                junctions=junctions,
                run_id=args.run_id,
                scenario=args.scenario,
                mode=args.mode,
                seed=args.seed,
                sim_time_ms=sim_time_ms,
                wall_time_ms=wall_time_ms,
            )
            for key, payload in step_records:
                producer.send(raw_topic, key=key, value=payload)
            total_messages += len(step_records)

            if step_index % 100 == 0:
                elapsed = time.monotonic() - started_monotonic
                print(
                    f"  sim={sim_time_s:5.0f}s/{end_sim_s}s | "
                    f"gonderilen={total_messages} | komut={total_commands_applied} | "
                    f"gecen={elapsed:5.1f}s",
                    flush=True,
                )

            # Sabit hız faktörüyle gerçek zamanlı pacing (speed_factor=4.0 -> ~0.25s/adım)
            if step_wall_interval_s > 0.0:
                target_monotonic = started_monotonic + step_index * step_wall_interval_s
                sleep_s = target_monotonic - time.monotonic()
                if sleep_s > 0.0:
                    time.sleep(sleep_s)

        producer.flush(timeout=15)
    finally:
        traci.close()
        producer.close()
        if cmd_consumer is not None:
            cmd_consumer.close()
        if ch_client is not None:
            ch_client.close()

    total_elapsed = time.monotonic() - started_monotonic
    print(
        f"TraCI koprusu tamamlandi: run_id={args.run_id} "
        f"mesaj={total_messages} uygulanan_komut={total_commands_applied} "
        f"sure={total_elapsed:.2f}s cikti={output_dir}",
        flush=True,
    )


if __name__ == "__main__":
    main()
