# Interface Contract (CONTRACT.md — v2.2 FINAL FROZEN)

Bu dosya servisler arası arayüzleri, sabit imaj/paket sürümlerini, kesin metrik tanımlarını ve deney izolasyon kurallarını dondurur.

- Çalışma zamanı ayarları: `config.yaml`
- Ortam değişkeni önceliği: `KAFKA_BOOTSTRAP_SERVERS`, `CLICKHOUSE_HOST`, `CLICKHOUSE_PORT` tanımlıysa `config.yaml` değerlerini ezer.
- Veritabanı tablo DDL'leri (tek şema kaynağı): `infra/clickhouse/init.sql`

---

## 1. Sabit İmaj ve Paket Sürümleri (Bitnami Kullanılmayacak)

- **SUMO / Karar / Deney Python:** `python:3.11-slim`
- **SUMO Container Bağımlılıkları:** `eclipse-sumo==1.20.0`, `kafka-python-ng`, `clickhouse-connect`, `pyyaml` (yerelde de birebir `eclipse-sumo==1.20.0`)
- **Apache Kafka:** Resmi `apache/kafka:3.7.1` (KRaft modu, Zookeeper yok; çift listener: container içi `kafka:9092`, host için `localhost:29092`)
- **Apache Spark:** Resmi `apache/spark:3.5.1` (Scala 2.12; taban imajın kendi Python sürümü kullanılır, içine `clickhouse-connect` ve `pyyaml` kurulur). Kafka bağımlılık JAR'ları (`spark-sql-kafka-0-10_2.12`, `kafka-clients`, `commons-pool2`, `spark-token-provider-kafka-0-10_2.12`) **build sırasında `/opt/spark/jars/` içine gömülür**; çalışma anında `--packages` kullanılmaz.
- **ClickHouse:** `clickhouse/clickhouse-server:24.8` (HTTP 8123; tüm yazımlar JDBC yerine `clickhouse-connect` ile yapılır)
- **Grafana:** `grafana/grafana:11.2.0` + `grafana-clickhouse-datasource` eklentisi
- **Satır Sonu Kuralı:** Repo kökünde `.gitattributes` (`*.sh text eol=lf`) bulunur.

### Aşama 1 İlk Gün Kanıt Testleri (Smoke Tests)

1. Kafka'ya hem host'tan (`localhost:29092`) hem container içinden (`kafka:9092`) mesaj yaz-oku doğrulaması.
2. `pip install eclipse-sumo==1.20.0` sonrası `sumo --version` çıktısının yerelde ve SUMO container'ında eşitlenmesi.
3. `spark_skeleton.py` iskeletinin Kafka'dan okuyup `clickhouse-connect` ile ClickHouse'a en az 1 satır yazması, `SELECT event_time` sorgusuyla MATERIALIZED sütununun dolduğunun doğrulanması ve Grafana ClickHouse veri kaynağının yeşil olması.

---

## 2. Container Mount ve Script Sınırları

- `./sumo` → SUMO container `/app/sumo` (container içinde headless `sumo`; `sumo-gui` yalnızca yerel geliştirme içindir)
- `./spark` → Spark container `/opt/spark-app` (`streaming_job.py` / `spark_skeleton.py`)
- `infra/spark/run_spark.sh` → Spark imajı içine `/usr/local/bin/run_spark.sh` olarak kopyalanır (LF satır sonu)
- `./config.yaml` → tüm servis container'larına `/app/config.yaml` olarak mount edilir
- `./experiments/outputs` → SUMO ve analiz servisi arasında `/app/experiments/outputs` olarak paylaşılır

---

## 3. Zaman Damgası, Başlama/Durma Sırası ve Koşu İzolasyonu

- Tüm zaman damgaları `int64` milisaniye olacak; ISO tarih metni kullanılmayacak.
- `sim_time_ms`: SUMO simülasyon saati × 1000 (Spark event-time pencereleri ve watermark bunu kullanır).
- `wall_time_ms`: UTC Unix epoch milisaniye (gecikme ve canlı Grafana akışı bunu kullanır).
- **Benzersiz run_id ve Manifest:** Her koşu `{scenario}_{mode}_{seed}_{YYYYMMDDHHMMSS}` formatında benzersiz `run_id` alır. `run_experiments.py`, final 18 koşunun geçerli `run_id` listesini `experiments/outputs/run_manifest.json` dosyasına yazar; `analyze_results.py` yalnızca bu manifestteki koşuları işler. (Manuel silme gerekirse `SETTINGS mutations_sync = 2` kullanılır.)
- **Spark Başlama, Hazır Sinyali ve Temiz Kapanış:**
  - Spark her koşu için `--run-id <run_id>` ve temiz checkpoint (`/tmp/spark_checkpoints/<run_id>`) ile başlar; `startingOffsets=earliest` kullanır.
  - `filter(col("run_id") == target_run_id)` **mutlaka `withWatermark` çağrısından önce** uygulanır.
  - **Hazır Sinyali (Deadlock Önlemi):** `streaming_job.py`, `writeStream.start()` hemen ardından ClickHouse `spark_system_metrics` tablosuna `batch_id = -1` (hazır işareti) satırı yazar. `run_experiments.py` bu `batch_id = -1` kaydını görmeden SUMO container'ını başlatmaz.
  - **Spark Sistem Metrikleri:** `streaming_job.py` içindeki hafif izleme döngüsü `query.lastProgress` değerini `batchId` bazında tekilleştirerek `spark_system_metrics` tablosuna yazar (`numInputRows`, `processedRowsPerSecond`, `batchDuration`). Hız analizlerinde `batch_id >= 1 AND input_rows > 0` filtresi uygulanır.
  - **Temiz Kapanış:** `streaming_job.py` tüm tanımlı kavşaklar için `window_end_sim_ms >= simulation_duration_s * 1000` penceresini yazdıktan sonra (veya güvenlik zaman aşımında) kendini durdurur; `run_experiments.py` de SUMO bittikten en fazla 15 sn sonra hâlâ canlıysa container'daki ilgili `--run-id` sürecini sonlandırır.
- **SUMO, Boşalma (Drain), Kapatma (Flush) ve İstemci Kuralları:**
  - Araç akışları `probability="..."` ile tanımlanır (seed 101 vs 102 farklılığı Aşama 2'de `tripinfo.xml` ile doğrulanır; aynı seed'de fixed ve adaptive eşleştirilmiş karşılaştırma yapar).
  - Araç üretimi `demand_end_s` (720 sn) anında durur; değerlendirme ufku `simulation_duration_s` (900 sn), SUMO `--end` parametresi ise `simulation_duration_s + flush_extra_s` (**920 sn**) olarak verilir ki TraCI flush adımlarında bağlantı kopmasın.
  - SUMO mutlaka `--end 920`, `--time-to-teleport -1`, `--tripinfo-output` + `--tripinfo-output.write-unfinished` ve `--summary-output` bayraklarıyla çalıştırılır.
  - `traci_bridge.py` içinde Kafka consumer simülasyon döngüsünde **non-blocking** `poll(timeout_ms=0)`, Kafka producer ise düşük **`linger_ms=5`** kullanır. (`speed_factor=4.0` nedeniyle adım başı ~250 ms gerçek poll aralığının `e2e_latency_ms` içine girdiği ve toplam ~45–55 sim sn adaptif tepki bütçesi raporda tartışılır.)
- **Seed Ayrımı:** Kalibrasyon `[1, 2]`, final değerlendirme `[101, 102, 103]`.

---

## 4. Kesin Metrik Tanımları ve Sinyal Planı Kuralları

### TraCI Şerit Okuma Tanımları (traffic.raw)

Her simülasyon saniyesinde (1 Hz) `config.yaml`'daki her giriş şeridi (`lane_id`) için 1 mesaj:

- `halting_count` (int): `traci.lane.getLastStepHaltingNumber(lane_id)` (hızı < 0.1 m/s)
- `vehicle_count` (int): `traci.lane.getLastStepVehicleNumber(lane_id)`
- `waiting_time_sum_s` (float): `traci.lane.getWaitingTime(lane_id)` (araç yoksa 0.0)
- `mean_speed_mps` (float | null): `vehicle_count > 0` ise `traci.lane.getLastStepMeanSpeed(lane_id)`, `vehicle_count == 0` ise **null**
- `lane_occupancy_pct` (float): `traci.lane.getLastStepOccupancy(lane_id)` (0.0 – 100.0)

### Spark Pencere Toplama Formülleri (traffic.metrics)

(`run_id`, `junction_id`, `window_duration_s=10` sn `sim_time_ms` penceresi) grubunda (streaming'de `COUNT(DISTINCT)` kullanılmaz):

- `active_plan`: `max_by(active_plan, sim_time_ms)`
- `avg_queue_length`: `SUM(halting_count) / window_duration_s` (kavşak toplam kuyruk ortalaması)
- `main_queue_per_lane`: `COALESCE(AVG(CASE WHEN approach = 'main' THEN halting_count END), 0.0)` (ana yol **şerit başına** ortalama kuyruk)
- `side_queue_per_lane`: `COALESCE(AVG(CASE WHEN approach = 'side' THEN halting_count END), 0.0)` (yan yol **şerit başına** ortalama kuyruk)
- `avg_waiting_time_s`: `COALESCE(SUM(waiting_time_sum_s) / NULLIF(SUM(vehicle_count), 0), 0.0)`
- `avg_speed_mps`: `SUM(CASE WHEN mean_speed_mps IS NOT NULL THEN mean_speed_mps * vehicle_count ELSE 0 END) / NULLIF(SUM(CASE WHEN mean_speed_mps IS NOT NULL THEN vehicle_count ELSE 0 END), 0)` (null olabilir)
- `avg_lane_occupancy_pct`: `AVG(lane_occupancy_pct)`
- `processing_latency_ms`: `processed_wall_ms - source_max_wall_ms` (watermark bekleme süresini içerir; hem fixed hem adaptive modda ölçülür)

### Veri Akışı Sürekliliği Metrikleri (analyze_results.py)

- **Pencere Tamlık Oranı:** Tekilleştirilmiş alınan pencere sayısı / beklenen pencere sayısı (900 sn / 10 sn × 3 kavşak = 270 pencere; `window_end_sim_ms <= 900000`).
- **Maksimum Akış Boşluğu:** Aynı koşu içinde ardışık `processed_wall_ms` değerleri arasındaki en büyük fark (ms).
- **İşleme Hızı:** `spark_system_metrics` (`batch_id >= 1 AND input_rows > 0`) üzerinden ortalama `processed_rows_per_sec` (~36 kayıt/sn beklenir; raporda ölçeklenebilirlik iddiası yerine süreklilik ve gecikme öne çıkarılır).

### Sinyal Planı Rolleri ve Karar Kuralları

- `fixed`: Dengeli sabit zamanlı taban plan.
- `plan_1` (main_priority): Ana arter (main) yeşil süresi artırılmış plan.
- `plan_2` (side_priority): Yan yol (side) yeşil süresi artırılmış tahliye planı.
- **Yoğunluk Seviyeleri** (`config.yaml` → `decision`, isteğe bağlı kavşak bazlı `thresholds_override` desteklenir):
  - `enter_rule: "any"`: Kuyruk, bekleme süresi veya doluluktan **herhangi biri** giriş eşiğini aşarsa seviye yükselir.
  - `exit_rule: "all"`: Üç metriğin **tamamı** çıkış eşiğinin altına inerse seviye düşer (hysteresis).
  - `low`: Normal akış (`fixed`).
  - `medium`: Yalnızca uyarı/izleme bölgesi — **plan değiştirmez**, dashboard'da gösterilir.
  - `high`: Müdahale seviyesi. Ardışık `consecutive_windows_to_escalate` (3) pencere high sürünce ve `min_plan_hold_sim_s` (90 sn) dolunca şerit başına kuyruklar kıyaslanır: `main_queue_per_lane >= side_queue_per_lane` ise `plan_1`, aksi halde `plan_2` seçilir.
  - **plan_1 ↔ plan_2 Doğrudan Geçiş Kuralı:** Aktif bir öncelik planındayken (`plan_1` veya `plan_2`) yoğunluk high kalmaya devam ediyorsa, yalnızca `min_plan_hold_sim_s` dolduğunda **ve** karşı yönün şerit başı kuyruğu hem mevcut yönün `approach_switch_margin` (1.25) katını hem de `approach_switch_min_queue_per_lane` (2.0) tabanını ardışık 3 pencere boyunca aştığında karşı plana geçilebilir.
  - **Geri Dönüş:** `high_exit` altında ardışık `consecutive_windows_to_relax` (3) pencere geçince ve `min_plan_hold_sim_s` dolunca `fixed` plana dönülür.
- **Güvenli Geçiş Doğrulaması:** `setProgram` anındaki sarı ışık/faz ve komşu kavşak offset davranışı Aşama 2'de `sumo-gui` ile gözle doğrulanır; anomali görülürse geçiş çevrim/sarı sınırında uygulanır.

---

## 5. Kafka Topic'leri ve Kesin JSON Şemaları

### traffic.raw (TraCI → Spark)

Her simülasyon saniyesinde her giriş şeridi için 1 mesaj (partition key: `junction_id`).

```json
{
  "run_id": "surge_adaptive_101_20261124153000",
  "scenario": "surge",
  "mode": "adaptive",
  "seed": 101,
  "junction_id": "J1",
  "lane_id": "E1_in_0",
  "approach": "main",
  "active_plan": "fixed",
  "sim_time_ms": 120000,
  "wall_time_ms": 1763980000123,
  "halting_count": 7,
  "vehicle_count": 11,
  "waiting_time_sum_s": 148.5,
  "mean_speed_mps": 3.8,
  "lane_occupancy_pct": 61.2
}
```

### traffic.metrics (Spark → Karar Servisi & ClickHouse junction_metrics)

Her 10 saniyelik simülasyon penceresinde her kavşak için 1 özet kayıt.

```json
{
  "run_id": "surge_adaptive_101_20261124153000",
  "scenario": "surge",
  "mode": "adaptive",
  "seed": 101,
  "junction_id": "J1",
  "active_plan": "fixed",
  "window_start_sim_ms": 110000,
  "window_end_sim_ms": 120000,
  "source_max_wall_ms": 1763980000123,
  "processed_wall_ms": 1763980000480,
  "processing_latency_ms": 357,
  "avg_queue_length": 13.6,
  "main_queue_per_lane": 5.2,
  "side_queue_per_lane": 3.2,
  "avg_waiting_time_s": 26.8,
  "avg_speed_mps": 4.5,
  "avg_lane_occupancy_pct": 59.1,
  "record_count": 30
}
```

### signal.commands (Karar Servisi → TraCI & ClickHouse signal_decisions)

Yalnızca `mode == "adaptive"` iken ve plan değişimi gerektiğinde üretilir (`mode == "fixed"` iken Karar Servisi komut üretmez ve `signal_decisions` tablosuna yazmaz).

```json
{
  "command_id": "cmd_surge_adaptive_101_20261124153000_J1_120000",
  "run_id": "surge_adaptive_101_20261124153000",
  "junction_id": "J1",
  "from_plan": "fixed",
  "target_plan": "plan_1",
  "congestion_level": "high",
  "dominant_approach": "main",
  "reason": "high_for_3_consecutive_windows",
  "sim_time_ms": 120000,
  "source_max_wall_ms": 1763980000123,
  "decided_wall_ms": 1763980000510
}
```

---

## 6. ClickHouse Tablo ve Grafana Beklentisi (infra/clickhouse/init.sql)

`init.sql` tek şema kaynağıdır; `traffic_db` altında 4 MergeTree tablosu tanımlar ve her tabloya Grafana zaman serisi panelleri için `DateTime64(3) MATERIALIZED` sütunu ekler (servisler ayrıca göndermez):

1. **`junction_metrics`**: `traffic.metrics` alanları (`avg_speed_mps` → `Nullable(Float64)`) + `event_time DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(processed_wall_ms)`. (Yazan: Spark)
2. **`signal_decisions`**: `command_id`, `run_id`, `junction_id`, `from_plan`, `target_plan`, `congestion_level`, `dominant_approach`, `reason`, `sim_time_ms`, `decided_wall_ms` + `event_time DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(decided_wall_ms)`. (Yazan: Karar Servisi)
3. **`system_latency`**: `command_id`, `run_id`, `junction_id`, `target_plan`, `sim_time_ms`, `source_max_wall_ms`, `decided_wall_ms`, `applied_wall_ms`, `e2e_latency_ms` (`applied_wall_ms - source_max_wall_ms`) + `event_time DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(applied_wall_ms)`. (Yazan: TraCI)
4. **`spark_system_metrics`**: `run_id`, `batch_id` (`Int64`; -1 = hazır sinyali), `wall_time_ms`, `input_rows`, `processed_rows_per_sec`, `batch_duration_ms`, `is_empty_batch` + `event_time DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(wall_time_ms)`. (Yazan: Spark)

Grafana dashboard'unda varsayılan olarak en güncel `run_id`'yi seçen bir `run_id` değişkeni tanımlanır.

---

## 7. CLI Sözleşmeleri (Deney Otomasyonu)

### Spark (koşu başına başlatılır; `batch_id = -1` kaydı görülmeden SUMO başlamaz)

```bash
docker compose exec -d spark /usr/local/bin/run_spark.sh \
  --config /app/config.yaml \
  --run-id <run_id> \
  --checkpoint-dir /tmp/spark_checkpoints/<run_id>
```

### Headless SUMO / TraCI

```bash
docker compose run --rm sumo python /app/sumo/traci_bridge.py \
  --config /app/config.yaml \
  --scenario <normal|surge|lane_drop> \
  --mode <fixed|adaptive> \
  --seed <int> \
  --run-id <run_id> \
  --output-dir /app/experiments/outputs/<run_id>
```

- `--mode fixed` iken TraCI gelen komutları uygulamaz; Karar Servisi de komut üretmez.
- TraCI yalnızca aktif `run_id` ile eşleşen komutları uygular; `--end 920`, `--time-to-teleport -1`, `--tripinfo-output` (`--tripinfo-output.write-unfinished` ile) ve `--summary-output` kullanır.
- Karar Servisi yeni bir `run_id` gördüğünde önceki koşuya ait ardışık pencere sayaçlarını ve son plan durumunu sıfırlar.

---

## 8. Uygulama Notları (Kesin Kurallar)

1. **Simülasyon Döngü Bitişi:** `traci_bridge.py` döngüsü `traci.simulation.getMinExpectedNumber() > 0` ile değil, `traci.simulation.getTime() < (simulation_duration_s + flush_extra_s)` (920) koşuluyla kurulur. Böylece ağ 900 sn'den önce boşalsa bile tüm pencereler tamamlanır.
2. **900 sn Değerlendirme Ufku Tutarlılığı:** Hem Spark metrikleri (`window_end_sim_ms <= 900000`) hem `tripinfo.xml` analizi aynı 900 sn ufkunu kullanır. `tripinfo.xml` içinde `arrival < 0` veya `arrival > 900` olan araçlar `unfinished_vehicles` olarak sayılır ve tamamlanan araç seyahat süresi ortalamasına dahil edilmez (900–920 sn yalnızca flush bölgesidir).
3. **Spark Hız Ölçümü Filtresi:** `startingOffsets=earliest` nedeniyle `batch_id = 0` önceki koşuların satırlarını tarayarak `numInputRows` değerini şişirebilir. `analyze_results.py`, ortalama `processed_rows_per_sec` hesabında yalnızca `batch_id >= 1 AND input_rows > 0` satırlarını kullanır.
4. **Salınım Ölçümü ve Geçiş Tabanı:**
   - `analyze_results.py`, `signal_decisions` tablosundan koşu başına plan değişim sayısını (`plan_switch_count`) çıkarıp karşılaştırma tablosuna ekler.
   - `plan_1 ↔ plan_2` doğrudan geçişinde karşı yönün şerit başı kuyruğu hem mevcut yönün `approach_switch_margin` (1.25) katını hem de mutlak taban olan `approach_switch_min_queue_per_lane` (2.0) değerini aşmalıdır.
   - Kalibrasyon aşamasında (`[1, 2]` seed'lerinden birinde) hysteresis kapalı tek bir ek kıyas koşusu alınarak sunum ve tartışma bölümünde osilasyon etkisi sayısal olarak gösterilir.
5. **Tekilleştirme ve MATERIALIZED Sütun Doğrulaması:**
   - `foreachBatch` at-least-once çalıştığı için `analyze_results.py`, `junction_metrics` sorgularını (`run_id`, `junction_id`, `window_end_sim_ms`) anahtarına göre tekilleştirir.
   - ClickHouse MATERIALIZED sütunları `SELECT *` çıktısında görünmediğinden, Aşama 1 Smoke Test 3'te `clickhouse-connect` ile gerçek bir satır yazılıp `SELECT event_time` sorgusuyla dolduğu açıkça doğrulanır.
