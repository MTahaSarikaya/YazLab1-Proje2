-- ClickHouse şema tanımı — CONTRACT.md §6'nın tek uygulaması.
--
-- Bu dosya container ilk açılışta /docker-entrypoint-initdb.d içinden
-- otomatik çalışır. Tablo yapısını başka hiçbir yerde tanımlamıyoruz;
-- servisler (Spark, karar servisi, TraCI) buradaki sütunlara yazar.
-- Bir alan eklenecekse önce CONTRACT.md, sonra burası değişir.
--
-- ÖNEMLİ: event_time sütunları MATERIALIZED. Grafana zaman serisi
-- panelleri DateTime tipi istediği için milisaniye damgasından burada
-- türetiliyor; servisler bu sütunu AYRICA GÖNDERMEZ. MATERIALIZED
-- sütunlar "SELECT *" çıktısında görünmez, adıyla sorgulanması gerekir
-- (Aşama 1 kanıt testi 3 tam da bunu doğruluyor).

CREATE DATABASE IF NOT EXISTS traffic_db;

-- ---------------------------------------------------------------------
-- 1. junction_metrics — Spark'ın 10 sn'lik pencere özetleri
--    Yazan: spark/streaming_job.py (traffic.metrics şemasıyla birebir)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS traffic_db.junction_metrics
(
    run_id                  String,
    scenario                String,
    mode                    String,
    seed                    Int32,
    junction_id             String,
    active_plan             String,

    window_start_sim_ms     Int64,
    window_end_sim_ms       Int64,
    source_max_wall_ms      Int64,
    processed_wall_ms       Int64,
    -- Watermark bekleme süresini de içerir; hem fixed hem adaptive modda ölçülür.
    processing_latency_ms   Int64,

    avg_queue_length        Float64,
    main_queue_per_lane     Float64,
    side_queue_per_lane     Float64,
    avg_waiting_time_s      Float64,
    -- Pencerede hiç araç yoksa hız tanımsız kalır, bu yüzden Nullable.
    avg_speed_mps           Nullable(Float64),
    avg_lane_occupancy_pct  Float64,
    record_count            UInt32,

    event_time DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(processed_wall_ms)
)
ENGINE = MergeTree
-- foreachBatch at-least-once çalıştığı için aynı pencere iki kez yazılabilir.
-- Bu anahtar, analyze_results.py'nin tekilleştirmede kullandığı anahtarla aynı.
ORDER BY (run_id, junction_id, window_end_sim_ms);

-- ---------------------------------------------------------------------
-- 2. signal_decisions — plan değişim kararları
--    Yazan: decision_service/main.py (yalnızca mode = adaptive iken)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS traffic_db.signal_decisions
(
    command_id          String,
    run_id              String,
    junction_id         String,
    from_plan           String,
    target_plan         String,
    congestion_level    String,
    dominant_approach   String,
    -- Kararın insan tarafından okunabilir gerekçesi, ör. "high_for_3_consecutive_windows".
    -- Grafana'daki plan değişim zaman çizelgesi bu alanı gösterir.
    reason              String,
    sim_time_ms         Int64,
    decided_wall_ms     Int64,

    event_time DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(decided_wall_ms)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, sim_time_ms);

-- ---------------------------------------------------------------------
-- 3. system_latency — uçtan uca gecikme
--    Yazan: sumo/traci_bridge.py (komutu SUMO'ya uyguladığı an)
--
--    e2e_latency_ms = applied_wall_ms - source_max_wall_ms
--    Yani ölçüm, kararı tetikleyen EN SON ham ölçümden başlayıp planın
--    SUMO'da uygulandığı ana kadar geçen süreyi kapsar: Kafka + Spark
--    pencere/watermark beklemesi + karar + ~250 ms poll aralığı dahil.
--    Raporda gecikmenin hangi iki nokta arasında ölçüldüğü bu yüzden
--    açıkça yazılacak.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS traffic_db.system_latency
(
    command_id          String,
    run_id              String,
    junction_id         String,
    target_plan         String,
    sim_time_ms         Int64,
    source_max_wall_ms  Int64,
    decided_wall_ms     Int64,
    applied_wall_ms     Int64,
    e2e_latency_ms      Int64,

    event_time DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(applied_wall_ms)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, sim_time_ms);

-- ---------------------------------------------------------------------
-- 4. spark_system_metrics — akış sağlığı ve işleme hızı
--    Yazan: spark/streaming_job.py (query.lastProgress izleme döngüsü)
--
--    batch_id = -1 özel anlamlıdır: Spark sorgusu başladı ve Kafka'yı
--    dinlemeye hazır demektir. run_experiments.py bu satırı görmeden
--    SUMO'yu başlatmaz — aksi halde ilk saniyelerin verisi kaybolur.
--    Hız analizlerinde batch_id >= 1 AND input_rows > 0 filtresi uygulanır,
--    çünkü batch 0 earliest offset'ten önceki koşuları da tarar.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS traffic_db.spark_system_metrics
(
    run_id                  String,
    batch_id                Int64,
    wall_time_ms            Int64,
    input_rows              Int64,
    processed_rows_per_sec  Float64,
    batch_duration_ms       Int64,
    is_empty_batch          UInt8,

    event_time DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(wall_time_ms)
)
ENGINE = MergeTree
ORDER BY (run_id, batch_id);
