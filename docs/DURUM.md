# YazLab I — Proje 2 · Durum Notu

**Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi**

Bu dosya projenin o anki durumunu tek yerde toplar: nerede kaldık, en son ne
yapıldı, sırada ne var. Paralel çalışırken ikimizin de aynı resme bakması
için tutulur. Değişiklik yapan günceller ve koduyla aynı commit'te gönderir.

**Son güncelleme:** 20 Aralık 2026

---

## 1. Tek cümleyle durum

**Proje tamamlandı.** 18 final koşusu temiz alındı, analiz üretildi, üç
Mermaid şeması çizildi, rapor IEEE iki sütunlu düzende PDF olarak üretildi
ve temiz makine testi sıfır volume üzerinde tam olarak yapıldı. Adaptif
kontrol yüklü senaryolarda ortalama bekleme süresini `surge`'de **-%24.0**,
`lane_drop`'ta **-%24.1** düşürdü. Geriye yalnızca **teslim** (iki `.txt`
dosyasının yüklenmesi) ve **sunum hazırlığı** kaldı.

## 2. En son ne yapıldı

- Repo oluşturuldu, `git init` yapıldı (dal: `main`).
- GitHub remote'u `origin` olarak tanımlandı, **push edilmedi**.
- Dizin iskeleti kuruldu (aşağıda).
- `README.md` yazıldı: problem tanımı, mimari şeması, teknoloji tablosu,
  senaryo ve metrik listeleri, teslim tarihleri.
- `.gitignore` yazıldı: SUMO çıktıları, OSM dump'ları, container volume'leri,
  `.env`.
- `.env.example` yazıldı: yalnızca 3 adres değişkeni, hiçbir değer yok.
- **27 Kasım:** İş bölümü kesinleşti (aşağıda), klasör adları CONTRACT v2.2
  ile eşitlendi, `.gitignore` / `.env.example` / README yeni yapıya uyarlandı.
- **27 Kasım:** `CONTRACT.md` (v2.2), `config.yaml` (v2.2) ve
  `.gitattributes` repoya eklendi — sözleşme dosyalarının üçü de yerinde.
  YAML doğrulandı (`--end` 920, 3 kavşak, 270 beklenen pencere, 18 koşu,
  tohumlar ayrık, eşik sıralaması tutarlı) ve kontratta geçen 20 sabit
  `config.yaml` ile karşılaştırıldı; uyuşmazlık yok.
- **27 Kasım:** Altyapı dosyaları yazıldı — `docker-compose.yml` (5 servis
  + profilli `sumo`), `infra/clickhouse/init.sql` (4 tablo), Spark / SUMO /
  karar servisi Dockerfile'ları, `infra/spark/run_spark.sh`,
  `spark/spark_skeleton.py` ve Grafana ClickHouse veri kaynağı
  provisioning'i. YAML, Python ve shell sözdizimi doğrulandı;
  `docker compose config` dosyayı geçerli buldu.
- **27 Kasım — kanıt testleri koşuldu, üçü de geçti:**
  1. Kafka yaz-oku: container içinden (`kafka:9092`) ve Windows host'tan
     (`localhost:29092`) ayrı ayrı mesaj yazılıp geri okundu.
  2. SUMO sürümü: yerelde ve container'da `Eclipse SUMO sumo Version 1.20.0`,
     birebir aynı.
  3. `run_spark.sh` → `spark_skeleton.py`: Kafka'dan 30 satır okundu,
     ClickHouse'a yazıldı, `batch_id = -1` hazır sinyali çalıştı,
     MATERIALIZED `event_time` sütunu doldu. Grafana ClickHouse veri
     kaynağı sağlık kontrolü `OK` döndü.
  Test verileri (smoke topic'leri, `run_id = smoke_test` satırları,
  checkpoint) sonrasında temizlendi.
- **4 Aralık — Aşama 2, Taha'nın parçası bitti.** `decision_service/rules.py`
  (saf karar mantığı, G/Ç yok), `test_rules.py` (16 birim testi),
  `main.py` (Kafka + ClickHouse bağlantıları) ve `fake_producer.py`
  (dört senaryoluk sahte pencere üreteci) yazıldı.
  Canlı yığında doğrulandı: `surge` senaryosunda üç kavşak da 110. sn'de
  `plan_1`'e geçti ve 230. sn'de sabit plana döndü; `switch` senaryosunda
  180. sn'de `plan_1 → plan_2` doğrudan geçişi oluştu; `flap` senaryosunda
  gösterge giriş ve çıkış eşiği arasında gidip gelmesine rağmen yalnızca
  iki karar üretildi, salınım olmadı; `normal` senaryosunda hiç karar
  çıkmadı. `--mode fixed` ile aynı yoğunluk basıldığında ne komut ne
  tablo kaydı üretildi. Üretilen komutlar `signal.commands` topic'inde ve
  `signal_decisions` tablosunda, MATERIALIZED `event_time` dolu.
  Test verileri sonrasında temizlendi.

- **9 Aralık — Aşama 3, Taha'nın parçası bitti.** Grafana dashboard'u
  (`infra/grafana/provisioning/dashboards/`) 12 panelle hazır: dört özet
  göstergesi, kavşakların anlık durumu, kuyruk ve bekleme zaman serileri,
  aktif sinyal planı zaman çizelgesi, kontrol değişiklikleri tablosu,
  pencere işleme gecikmesi, uçtan uca gecikme ve işlenen kayıt/sn.
  Dashboard provisioning ile gömülü, içe aktarma gerekmiyor.
  `infra/grafana/seed_demo_data.py` tutarlı bir örnek koşu üretiyor
  (plan değişiklikleri gerçek karar motorundan alınıyor, uydurulmuyor).
  Her panel Grafana sorgu API'sinden tek tek doğrulandı ve dashboard
  tarayıcıda gözle kontrol edildi; 12 panelin hepsi veri çiziyor.

- **16 Aralık — Aşama 1, Mustafa'nın parçası bitti.** Tekirdağ / Çorlu
  **Bülent Ecevit Bulvarı** üzerinde birbirine bağlı 3 ışıklı kavşaklı gerçek
  koridor seçildi ve OpenStreetMap'ten çekilerek `netconvert` ile temiz
  `sumo/network/map.net.xml` ağı üretildi (sıfır uyarı, UTM projeksiyonlu):
  - `J1`: Bülent Ecevit Blv. × Mustafa Kemal 2. Sk. / Atay Cd.
  - `J2`: Bülent Ecevit Blv. × Mustafa Kemal Cd. / Güldalı Sk. (`J1–J2`: ~531 m)
  - `J3`: Bülent Ecevit Blv. × Şinasi Kurşun Cd. (`J2–J3`: ~415 m)
  - Ana arter her yönde 2 şerit (4 `main` giriş şeridi/kavşak), yan yollar her
    yönde 1 şerit (2 `side` giriş şeridi/kavşak) — toplam 20 kenar, 11 düğüm,
    3 trafik ışığı (`J1`, `J2`, `J3`) ve 18 giriş şeridi.
  - Gerçek `tls_id`, `main` ve `side` şerit ID'leri `config.yaml`'a işlendi.
  - Yerel (`.venv`) ve Docker SUMO container sürümlerinin birebir
    `Eclipse SUMO sumo Version 1.20.0` olduğu ve `map.net.xml`'in her iki
    ortamda sıfır uyarıyla yüklendiği doğrulandı. `sumo/network/.gitkeep`
    temizlendi.

- **16 Aralık — Aşama 2, Mustafa'nın parçası bitti.**
  - `sumo/network/tls.add.xml`: `J1`, `J2`, `J3` için ortak 60 sn çevrimli
    (`config.yaml` → `plan_cycles_s` güncellendi) ve koordineli offset'li
    (`J1: 0`, `J2: 36`, `J3: 6`) `fixed` (27/3/27/3), `plan_1` (41/3/13/3) ve
    `plan_2` (15/3/39/3) planları yazıldı (`fixed` varsayılan aktif program
    olması için son sırada).
  - `sumo/scenarios/`: `probability="..."` tabanlı, 720. sn'de üretimi duran
    `normal.rou.xml`, çift dalgalı `surge.rou.xml` (ana yol zirve → yan yol
    zirve), `lane_drop.rou.xml` ve 120–540 sn arası sağ şerit kapatma tanımı
    `lane_drop.add.xml` (`config.yaml` → `scenario_additionals`) yazıldı.
    `sumo/scenarios/.gitkeep` temizlendi.
  - **Ön testler geçti (SUMO 1.20.0):**
    - Seed `101` vs `102` stokastik farklılığı ve aynı seed determinizmi 3/3
      senaryoda doğrulandı (`normal`: 525 vs 572, `surge`: 854 vs 817,
      `lane_drop`: 622 vs 604).
    - Kalibrasyon tohumu `1`'de plan etkisi doğrulandı: `surge`'da bekleme
      `42.75 sn → 25.84 sn` (-%39.6, 0 tamamlanmamış); `lane_drop`'ta bekleme
      `67.94 sn → 41.68 sn` (-%38.7, 47 → 0 tamamlanmamış).
    - `setProgram()` geçiş testinde ham çağrının sarı atlaması (`G → r`)
      yaptığı yakalandı; `safe_set_program()` (mevcut faz indeksi ve sarı
      süresi korunarak geçiş) ile **0 sarı atlama**, **min sarı = 3 sn** ve
      **0 çarpışma** doğrulandı.
  - `sumo/traci_bridge.py` (producer kısmı): `speed_factor=4.0`, `getTime() < 920`,
    `--time-to-teleport -1`, `--tripinfo-output` (`write-unfinished`) ve
    `--summary-output` ile Docker `sumo` container'ında canlı Kafka (`traffic.raw`)
    testi geçti (`CONTRACT.md` §5 şeması, boş şeritte `mean_speed_mps: null`,
    `getLastStepOccupancy() * 100.0` ile `0.0–100.0` yüzde dönüşümü doğrulandı).

- **17 Aralık — Aşama 3, Mustafa'nın parçası bitti (kapalı döngü tamamlandı).**
  - `spark/streaming_job.py`: `apache/spark:3.5.1` (Python 3.8.10 uyumlu) için
    tam analiz akışı yazıldı. `startingOffsets=earliest` ile `traffic.raw`
    okur, `run_id` filtresini `withWatermark`'tan önce uygular, 10 sn
    `sim_time_ms` penceresi + 5 sn watermark + 1 sn trigger ile `CONTRACT.md`
    §4 metriklerini (`COUNT(DISTINCT)` olmadan) hesaplar; `foreachBatch`
    içinde `clickhouse-connect` ile `junction_metrics` tablosuna ve Spark'ın
    yerleşik Kafka sink'iyle `traffic.metrics` topic'ine yazar.
    `writeStream.start()` hemen ardından `batch_id = -1` hazır sinyali yazar,
    `query.lastProgress` döngüsüyle `spark_system_metrics` tablosunu doldurur
    ve tüm kavşaklar 900.000 ms ufkuna ulaşınca temiz kapanır.
  - `sumo/traci_bridge.py`: `--mode adaptive` iken `signal.commands` topic'ini
    simülasyon döngüsünde non-blocking `poll(timeout_ms=0)` ile dinleyip
    yalnızca aktif `run_id` komutlarını `safe_set_program()` ile canlı uygular
    ve uçtan uca gecikmeyi (`applied_wall_ms - source_max_wall_ms`) ClickHouse
    `system_latency` tablosuna yazar. `--mode fixed` iken consumer ve
    ClickHouse istemcisi açılmaz.
  - **Canlı Docker kapalı döngü doğrulaması geçti** (`surge/adaptive`, tohum
    `1`, 240 sn ufuk + 20 sn flush @ 4x hız):
    - `batch_id = -1` hazır sinyali 7.2 sn içinde görüldü.
    - `junction_metrics`: 72/72 (%100) pencere tamlığı, ortalama işleme
      gecikmesi 3207.7 ms, `active_plan` içinde `fixed → plan_1` dönüşü
      doğrulandı.
    - `signal_decisions` & `system_latency`: `J2` için üretilen `plan_1`
      kararı 289 ms sonra TraCI'de canlı uygulandı (`e2e_latency_ms = 3250 ms`).
    - `spark_system_metrics`: hazır sinyali + 60 aktif batch, ortalama
      162.48 kayıt/sn; 4 tablonun da MATERIALIZED `event_time` sütunu dolu.
    - Tüm kavşaklar hedef ufka ulaşınca Spark kendi kendine `rc=0` kapandı.
    - Test verileri, checkpoint ve geçici çıktı sonrasında temizlendi.

- **17 Aralık — Aşama 4 kalibrasyon doğrulaması ve hysteresis kıyası (Mustafa).**
  - `python infra/grafana/seed_demo_data.py --temizle` ile demo verileri ve
    önceki geçici test kayıtları ClickHouse'tan temizlendi.
  - Yalnızca kalibrasyon tohumu `1` ile (final `[101, 102, 103]` tohumlarına
    dokunulmadan) tam 900 sn ufkunda (`--end 920`, `speed_factor=4.0`) 7
    kapalı döngü koşusu alındı; 7/7 koşuda **270/270 (%100)** pencere tamlığı
    ve temiz Spark kapanışı sağlandı:

  | Senaryo (tohum 1) | Mod | Tamamlanan (Bitmeyen) | Ort. Bekleme | Ort. Seyahat | Ort. Kuyruk | Plan Değişimi | Ort. e2e |
  | --- | --- | --- | --- | --- | --- | --- | --- |
  | `normal` | `fixed` | 535 (0) | 16.11 sn | 105.58 sn | 3.12 | 0 | — |
  | `normal` | `adaptive` | 535 (0) | 16.11 sn (%0.0) | 105.58 sn (%0.0) | 3.12 (%0.0) | 0 | — |
  | `surge` | `fixed` | 896 (2) | 42.75 sn | 146.40 sn | 14.14 | 0 | — |
  | `surge` | `adaptive` | 898 (0) | 32.75 sn (-%23.4) | 132.53 sn (-%9.5) | 10.80 (-%23.6) | 17 | 4102 ms |
  | `lane_drop` | `fixed` | 602 (47) | 67.94 sn | 197.86 sn | 16.94 | 0 | — |
  | `lane_drop` | `adaptive` | 644 (5) | 46.86 sn (-%31.0) | 178.76 sn (-%9.7) | 11.13 (-%34.3) | 14 | 3768 ms |
  | `surge` (hysteresis kapalı) | `adaptive` | 894 (4) | 39.02 sn (-%8.7) | 143.86 sn (-%1.7) | 12.94 (-%8.5) | **58** | 4034 ms |

  - **Karar:** Mevcut `config.yaml` eşik ve hysteresis ayarları `normal`'de
    sıfır gereksiz müdahale, `surge` ve `lane_drop`'ta güçlü iyileşme ve
    hysteresis-kapalı kıyasa göre **-%70.7 daha az salınım (58 → 17)**
    sağladığı için değişiklik yapılmadan donduruldu.
  - Geçici kalibrasyon kayıtları ClickHouse'tan temizlendi (4 tablo da 0
    satır, final 18 deney için temiz ortam hazır).
  - Gözlem (`DURUM.md` teknik not #4): 7 ardışık koşuda `startingOffsets=earliest`
    ile `batch_id = 0` süresi ihmal edilebilir düzeyde kaldı; yine de 18
    koşuluk final serisi için `experiments/run_experiments.py` tarafında
    takip edilebilir.

- **18 Aralık — Aşama 4 bağımsız doğrulama ve altyapı düzeltmesi (Taha).**
  - **Düzeltildi — topic yokken Spark çöküyordu.** Spark her koşuda SUMO'dan
    önce başlar; temiz bir makinede `traffic.raw` henüz olmadığı için sorgu
    `UnknownTopicOrPartitionException` ile düşüyor ve koşu çöküyordu. Hata
    iki kez yaşandı ve birebir tekrar edildi. `docker-compose.yml`'ye
    `kafka-init` servisi eklendi: Kafka sağlıklı olunca üç topic'i açıp
    çıkar, Spark ve karar servisi onun başarıyla bitmesini bekler.
    Doğrulama: topic'ler silinip yığın kaldırıldı, hiç producer yokken
    Spark başlatıldı — süreç ayakta kaldı, hata yok, boş topic'te batch 0
    ve 1 işlendi.
  - **Kalibrasyon sonuçları bağımsız olarak tekrar üretildi** (tohum 1,
    920 sn, `speed_factor=4.0`; özet `experiments/outputs/asama4_kalibrasyon_dogrulama.csv`):

  | Koşu | Tamamlanan (Bitmeyen) | Bekleme | Seyahat | Ort. kuyruk | Tamlık |
  | --- | --- | --- | --- | --- | --- |
  | `lane_drop` / `fixed` | 602 (47) | 67.94 sn | 197.86 sn | 16.94 | 270/270 |
  | `surge` / `fixed` | 896 (2) | 42.75 sn | 146.40 sn | 14.14 | 270/270 |
  | `surge` / `adaptive` | 898 (0) | 33.63 sn (−%21.3) | 133.66 sn (−%8.7) | 11.09 | 270/270 |

  - **Sabit zamanlı koşular birebir tekrar üretildi** — tamamlanan araç,
    bekleme ve seyahat süreleri virgülden sonraki ikinci haneye kadar aynı
    çıktı. Beklenen davranış: `fixed` modda kontrol döngüsü devrede
    olmadığı için sonuç yalnızca tohuma bağlı.
  - **Adaptif koşu birebir tekrarlanmıyor, yaklaşık tekrarlanıyor:**
    bekleme −%21.3 (önceki ölçüm −%23.4), plan değişimi 16 (önceki 17).
    Sebebi yapısal: adaptif sonuç komutun SUMO'ya NE ZAMAN ulaştığına
    bağlı, o da Kafka/Spark gecikmesine bağlı ve makineden makineye,
    koşudan koşuya değişiyor. **Bu yüzden tek bir adaptif koşunun sayısı
    kesin değer gibi sunulmamalı;** üç tohumun ortalaması bu yüzden var.
    Raporun tartışma bölümünde açıkça yazılacak.

- **19 Aralık — Aşama 5 otomasyonu (Taha).** `experiments/run_experiments.py`
  ve `experiments/analyze_results.py` yazıldı, `experiments/requirements.txt`
  ile host bağımlılıkları sabitlendi.
  - Otomasyon koşu başına: topic sıfırlama, Spark başlatma ve logunu
    koşunun klasörüne alma, hazır sinyalini bekleme, SUMO, Spark'ın temiz
    kapanışı, sağlık göstergeleri. Geçerli koşular manifest'e yazılıyor.
  - Kısa duman testleriyle doğrulandı: 45/45 pencere, Spark temiz kapanış,
    "tüm koşular temiz" çıktısı. Duman testi gerçek koşunun şeklini
    taklit ediyor (ufkun ötesine flush payı), yoksa son pencere hiç
    kapanmıyor ve test boş yere hata veriyordu.
  - **Düzeltildi — `batch_duration_ms` her satırda 0 kalıyordu.** Süre
    `lastProgress` sözlüğünde `batchDuration` değil `durationMs`
    altındaki `triggerExecution` alanında geliyor. Düzeltme sonrası
    sütun doldu (14260, 8934, 9032 ms).
  - Analiz yazılırken üç hata bulunup giderildi: boş kümede ClickHouse
    `avg()` NaN döndürdüğü için sabit zamanlı koşularda analiz çöküyordu;
    akış boşluğu `lagInFrame` ilk satırda 0 döndürdüğü için epoch damgası
    olarak hesaplanıyordu; tamlık ve throughput koşunun gerçek ufku yerine
    her zaman 900 sn varsayılarak ölçülüyordu (ufuk artık manifest'e
    yazılıyor).

- **19 Aralık — 18 final deney koşusu (Taha).** `[101, 102, 103]`
  tohumlarıyla 3 senaryo × 2 mod × 3 tohum = 18 koşu, 85 dakikada tek
  makinede alındı. **18/18 koşu temiz**: her koşuda pencere tamlığı
  270/270 (%100), üretilen her karar TraCI tarafında uygulandı (düşen
  komut yok), hiçbir koşu `[SUPHELI]` işaretlenmedi. Çıktılar
  `experiments/outputs/run_manifest.json` ve
  `experiments/outputs/analysis/` altında.

  Senaryo ortalamaları (üç tohumun ortalaması, `fixed` → `adaptive`):

  | Metrik | `normal` | `surge` | `lane_drop` |
  | --- | --- | --- | --- |
  | Bekleme süresi | 17.65 → 17.65 sn (%0) | 55.76 → 42.38 sn (**-%24.0**) | 62.44 → 47.40 sn (**-%24.1**) |
  | Kuyruk uzunluğu | 3.47 → 3.47 (%0) | 18.40 → 13.45 (-%26.9) | 17.75 → 12.43 (-%30.0) |
  | Seyahat süresi | 107.5 → 107.5 sn (%0) | 166.2 → 151.5 sn (-%8.9) | 188.3 → 178.2 sn (-%5.3) |
  | Throughput | 2165 → 2165 araç/sa (%0) | 3329 → 3408 (+%2.4) | 2452 → 2720 (+%10.9) |
  | Ortalama hız | 8.74 → 8.74 m/sn (%0) | 6.07 → 6.75 (+%11.4) | 5.29 → 5.95 (+%12.5) |

  - **`normal` senaryosunda hiçbir koşuda karar üretilmedi.** Eşikler hiç
    aşılmadı, adaptif mod temel planla çalıştı ve sonuç sabit plandan
    birebir aynı çıktı. Hata değil, kontrol grubu: sistem yük olmadığında
    müdahale etmiyor. Raporda bu şekilde, "3 senaryonun 3'ünde de iyileşme"
    demeden yazılacak.
  - **En güçlü tek sayı `lane_drop`'ta ufukta kalan araç sayısı:** sabit
    modda 75 / 99 / 95 araç bitiremezken adaptif modda 0 / 38 / 30. Adaptif
    kontrol kuyruğu boşaltmakla kalmıyor, tıkanmayı da büyük ölçüde
    çözüyor.
  - **Üç tohum birbiriyle tutarlı.** Bekleme iyileşmesi `surge`'de tohum
    bazında -%23.1 / -%29.8 / -%20.5, `lane_drop`'ta -%23.0 / -%24.2 /
    -%25.1. 18 Aralık'ta tespit edilen adaptif koşular arası yapısal
    değişkenlik bu aralıkta kaldı; üç tohum ortalaması almak doğru karardı.
  - **Gecikme sağlıklı:** uçtan uca komut gecikmesi ortanca 4032-4393 ms,
    Spark işleme süresi 3871-5578 ms, akış hızı 94-117 kayıt/sn. Önceki
    seride bir koşuda görülen p90 243 sn'lik patlama bu seride hiç
    tekrarlamadı; en kötü p90 10.9 sn (`surge_adaptive_101`).

- **20 Aralık — Rapor ve şemalar (Taha).**
  - `docs/diagrams/` altında üç Mermaid şeması yazıldı: `mimari.md`
    (ayrıntılı dikey görünüm + rapor için sadeleştirilmiş yatay boru hattı),
    `veri-akisi.md` (pencere yaşam döngüsü sıra diyagramı + koşu başlatma
    sırası), `karar-mekanizmasi.md` (seviye durum makinesi + plan geçişleri).
    Kaynaklar metin tabanlı tutuldu; `docs/diagrams/img/` altına PNG ve SVG
    olarak üretildi.
  - **Ölçüldü — gecikmenin dağılımı.** `system_latency` tablosundaki 92 komut
    üzerinden: kaynak okumadan karara 3845 ms, karardan uygulamaya 312 ms,
    uçtan uca 4248 ms (p90 4753, en kötü 6502). Yani gecikmenin **%90.5'i
    analiz tarafında**, yalnızca %7.3'ü kontrol yolunda. 10 sn pencere +
    5 sn watermark yapısal bir alt sınır oluşturuyor; gecikmeyi düşürmek
    isteyen çalışma bunları hedeflemeli, komut iletimini değil.
  - `docs/rapor.md` yazıldı. Proje dokümanı §9'un istediği başlıkların
    tamamı karşılandı: problem tanımı, seçilen gerçek konum, veri/senaryo
    hazırlama, yazılım mimarisi, threshold mantığı, deneysel tasarım,
    sonuçlar, tartışma, ayrıca **kullanılan harita, veri kaynağı ve üçüncü
    taraf kütüphaneler** (§IV-F ve Kaynaklar).
  - README güncellendi: durum bloğu, senaryo tablosundaki `_belirlenecek_`
    yer tutucuları gerçek dosya adlarıyla dolduruldu, sonuç özeti ve şema
    bağlantısı eklendi.
  - **Şema üretiminde iki pürüz giderildi.** Mermaid CDN'i önizleme
    ortamında engellendiği için bundle yerele alındı; `mmdc` ise Chromium
    indirmediğinden sistemdeki Chrome `executablePath` ile gösterildi.
    Ayrıca seviye durum makinesi `direction LR` ile kenarları karıştırdığı,
    sıra diyagramında katılımcı adları tırnaklarıyla birlikte basıldığı
    için ikisi de düzeltilip yeniden üretildi.

- **20 Aralık — Temiz makine testi, tam (Taha).** Proje dokümanı §9 teslim
  edilen çalışmanın başka bir bilgisayarda yeniden çalıştırılabilmesini
  istiyor. İlk denemede klon, `docker-compose.yml` proje adını ve
  `container_name` değerlerini sabitlediği için mevcut konteynerleri
  devralmıştı; ClickHouse de var olan volume'ü kullandığından `init.sql`'in
  sıfırdan şema kurması sınanmamıştı. Test, bu boşluk kapatılarak
  tekrarlandı.
  - **Yöntem:** Asıl yığın `docker compose down` ile **kaldırıldı**
    (volume'ler korundu), depo temiz bir dizine klonlandı ve klon
    `COMPOSE_PROJECT_NAME=temizmakine` ile ayrı bir proje olarak
    çalıştırıldı. Böylece `temizmakine_*` adında **yepyeni volume'ler**
    oluştu ve sabit `container_name` çakışması ortadan kalktı.
  - **İmajlar sıfırdan kuruldu:** `docker compose build --no-cache --pull`
    üç imajı da (sumo, spark, decision_service) hatasız üretti. Katman
    önbelleği kullanılmadı, taban imajlar yeniden çekildi.
  - **Host bağımlılıkları sıfırdan kuruldu:** Yeni bir sanal ortamda
    `pip install -r experiments/requirements.txt` temiz geçti
    (clickhouse-connect 1.13.0, pandas 2.2.3, matplotlib 3.9.2,
    numpy 2.4.6, PyYAML 6.0.4).
  - **Şema sıfırdan kuruldu:** Boş volume üzerinde `init.sql` dört MergeTree
    tablosunu oluşturdu, dördü de boş başladı ve dördünde de
    `event_time DateTime64(3) MATERIALIZED` sütunu yerindeydi. Önceki
    testte sınanamayan kısım buydu.
  - **Kafka:** `kafka-init` üç topic'i (`traffic.raw`, `traffic.metrics`,
    `signal.commands`) oluşturdu.
  - **Grafana:** `grafana-clickhouse-datasource` 4.26.0 kuruldu, veri
    kaynağı provisioning'den `readOnly` olarak geldi, sağlık kontrolü
    "Data source is working" döndü, dashboard 12 paneliyle ve `run_id`
    değişkeniyle içe aktarma gerekmeden yüklendi.
  - **Gerçek kapalı döngü koşusu:** `surge` / `adaptive` / tohum `101`,
    tam uzunlukta. 270/270 pencere (%100), **13 karar üretildi ve 13'ü de
    uygulandı**, uçtan uca gecikme ortanca 3414 ms (p90 4273 ms).
    Döngünün kapandığı veriden doğrulandı: uygulanan planlar sonraki
    pencerelerde `plan_1` 82, `plan_2` 67 kez `active_plan` olarak geri
    göründü.
  - **Analiz hattı:** `analyze_results.py` temiz ortamda çalıştı ve beş
    çıktıyı üretti.
  - **Bulgu — duman testi komut yolunu sınamıyor.** `--quick` modu 150
    saniye sürüyor; 3 ardışık pencere + 90 sn minimum plan tutma şartı bu
    sürede dolmadığı için koşu 45/45 pencereyle temiz bitiyor ama **0 karar**
    üretiyor. Yani duman testi akışı doğruluyor, kontrol yolunu değil. Komut
    yolunu sınamak için tam uzunlukta koşu gerekiyor.
  - **Yan doğrulama:** Aynı yapılandırmada bu koşu 13 karar üretti; final
    serisinde aynı senaryo/tohum 15 üretmişti. Fark, raporun VIII-C
    bölümünde anlatılan yapısal tekrarlanmazlığı bağımsız olarak
    doğruluyor.
  - **Geri alma:** Test yığını `down -v` ile volume'leriyle birlikte
    silindi, asıl yığın geri kaldırıldı ve verinin bozulmadığı doğrulandı:
    4860 pencere / 18 koşu / 92 komut.
  - **Kalan çekince:** Test aynı fiziksel makinede, aynı Docker Desktop ve
    aynı işletim sistemi üzerinde yapıldı. Farklı mimari veya farklı Docker
    sürümü hâlâ sınanmadı; Mustafa'nın makinesinde bir kez çalıştırmak
    yine de iyi olur.

- **20 Aralık — Rapor PDF'i ve teslim paketi (Taha).**
  - **Teslim biçimi netleşti.** Teslim yerine yalnızca iki `.txt` dosyası
    yükleniyor: `grupNo_kaynakkod.txt` (tüm kaynak kodlar) ve `grupNo.txt`
    (GitHub bağlantısı). Rapor bu ikisinden biri değil; proje dokümanı §9
    raporu ayrıca istiyor ve README'yi ayrı bir şart olarak sayıyor.
    Dolayısıyla **rapor depoda duruyor** ve hocaya `grupNo.txt`'deki
    bağlantı üzerinden ulaşıyor. README'nin başına belirgin bir
    yönlendirme konuldu.
  - **`docs/build_rapor.py`:** `rapor.md`'yi IEEE iki sütunlu düzende PDF'e
    çeviriyor. İçeriğin tek kaynağı markdown; PDF her zaman ondan yeniden
    üretilebiliyor, yani metin iki yerde tutulmuyor. Araç zinciri olarak
    pandoc/LibreOffice yoktu; `markdown` paketi + özel CSS + Chrome
    headless `--print-to-pdf` ile çözüldü. Çıktı 8 sayfa.
  - **`docs/build_teslim.py`:** İzlenen metin dosyalarını içindekiler
    listesiyle birlikte tek `.txt`'de topluyor ve bağlantı dosyasını
    yazıyor. 38 dosya, 364 KB, 8274 satır. Üretilen dosyalar `teslim/`
    altına düşüyor ve `.gitignore`'da; depo kendi kaynağını ikinci kez
    barındırmıyor.
  - **Düzeltilen üç dizgi sorunu:** Tablo X'te "(−%24.1)" satır sonunda
    bölünüyordu (nowrap eklendi, kalın yazılmış hücreler dahil); V-D'deki
    kod bloğu iki sütunda okunmaz hâlde sarılıyordu (düz metne çevrildi);
    karşılaştırma grafiği iki sütuna yayıldığı için sayfa sonunda büyük
    boşluk bırakıyordu (tek sütuna alındı, rapor 9 sayfadan 8'e indi).
  - **Grup numarası 7.** Teslim dosyaları üretildi ve içerik doğrulandı:
    40 dosya, 382 KB, 8832 satır; depodaki 13 Python dosyasının tamamı
    içeride, dosya ayracı sayısı içindekiler listesiyle tutuyor.

- **20 Aralık — Başka makinede sıfırdan doğrulama (Mustafa).** Depo,
  eski container ve volume'ler `docker compose down -v` ile tamamen
  temizlendikten sonra ayrı bir geçici dizine GitHub'dan sıfırdan klonlandı
  (`0c8dbd7`) ve ikinci fiziksel makinede (Windows AMD64, Docker Desktop
  29.10.2) baştan sona çalıştırıldı:
  - `docker compose up -d --build` ile 5 servisin tamamı (`kafka`,
    `clickhouse`, `grafana`, `spark`, `decision_service`) ve `kafka-init`
    (`Exited (0)`) tek komutla hatasız ayağa kalktı.
  - ClickHouse boş volume üzerinde `init.sql`'den 4 MergeTree tablosunu ve
    `MATERIALIZED event_time` sütunlarını sıfırdan oluşturdu.
  - `http://localhost:3000` adresinde Grafana 11.2.0, ClickHouse veri
    kaynağı (`Data source is working`, `readOnly`) ve 12 panelli `Adaptif
    Trafik Sinyal Kontrolü` dashboard'u (`run_id` değişkeniyle) içe aktarma
    istemeden hazır geldi.
  - Temiz sanal ortamda `pip install -r experiments/requirements.txt`
    sorunsuz kuruldu; `python experiments/run_experiments.py --scenarios
    surge --modes adaptive --seeds 101` tam koşusu sıfır hatayla geçti:
    hazır sinyali 9 sn, **270/270 (%100.0)** pencere tamlığı, **14/14**
    karar üretilip uygulandı (`fixed`: 130, `plan_1`: 81, `plan_2`: 59
    pencere), işleme gecikmesi ortanca **3533 ms** (p90 **3739 ms**), uçtan
    uca gecikme ortanca **3750 ms** (p90 **4249 ms**, max **4251 ms**).
  - Test sonrası geçici klon ve test volume'leri silindi; asıl repodaki
    18 koşuluk `run_manifest.json` ve analiz çıktıları korundu.

## 3. Proje ne yapacak (özet)

Birbirine bağlı üç sinyalize kavşak SUMO'da simüle edilir. Araç ve kavşak
verisi TraCI ile okunup Kafka'ya akıtılır, Spark Structured Streaming kısa
zaman pencerelerinde gösterge üretir, ayrı bir karar servisi eşik kurallarını
uygulayıp SUMO'daki aktif sinyal planını TraCI ile değiştirir.

```
SUMO (TraCI) → producer → Kafka → Spark Structured Streaming
                                        ├→ ClickHouse → Grafana
                                        └→ karar servisi → SUMO (TraCI)
```

**Makine öğrenmesi ve pekiştirmeli öğrenme yok** — doküman ikisini de
yasaklıyor. Karar mantığı eşik kuralları: kavşak başına düşük/orta/yüksek
yoğunluk seviyeleri, artı plan salınımını engellemek için hysteresis ve
minimum kontrol aralığı.

**Kritik tasarım kuralı:** Spark sadece gösterge üretir, sinyal planına
dokunmaz. Plan değişikliği kararı ve uygulaması ayrı serviste durur. Bu
puanlanan bir gereksinim, tercih meselesi değil.

## 4. Repo ve dosya düzeni

Dal: `main` · Remote: `origin`, GitHub ile senkron.

### 4.1. Şu an var olan dosyalar

Klasör adları 27 Kasım'da CONTRACT v2.2 ile birebir eşleşecek şekilde
düzeltildi.

```
YazLab1-Proje2/
├── CONTRACT.md                arayüz sözleşmesi (v2.2)
├── config.yaml                çalışma zamanı ayarları (v2.2)
├── .gitattributes             *.sh text eol=lf
├── README.md                  proje tanıtımı
├── .gitignore                 OSM dump, koşu çıktıları, volume'ler, .env
├── .env.example               yalnızca 3 adres değişkeni (config.yaml ezmesi)
├── sumo/
│   ├── network/
│   │   ├── map.net.xml        Çorlu Bülent Ecevit Blv. 3 kavşaklı temiz ağ
│   │   └── tls.add.xml        fixed / plan_1 / plan_2 sinyal planları
│   ├── scenarios/
│   │   ├── normal.rou.xml     Normal trafik senaryosu (probability)
│   │   ├── surge.rou.xml      Çift dalgalı ani talep artışı senaryosu
│   │   ├── lane_drop.rou.xml  Şerit daralması trafik talebi
│   │   └── lane_drop.add.xml  120-540 sn sağ şerit kapatma (closingLaneReroute)
│   └── traci_bridge.py        TraCI döngüsü, traffic.raw producer, komut uygulama + system_latency
├── docker-compose.yml         tum yigin (kafka, clickhouse, grafana, spark, karar servisi)
├── spark/
│   ├── spark_skeleton.py      Asama 1 kanit testi iskeleti
│   └── streaming_job.py       10 sn pencere analizi + ClickHouse/Kafka yazimi + hazir sinyali
├── decision_service/
│   ├── rules.py               esik kurallari, hysteresis, plan secimi
│   ├── main.py                Kafka + ClickHouse baglantilari
│   ├── fake_producer.py       sahte pencere ureteci (4 senaryo)
│   └── test_rules.py          16 birim testi
├── infra/
│   ├── clickhouse/init.sql    4 tablo, tek sema kaynagi
│   ├── decision_service/Dockerfile
│   ├── grafana/
│   │   ├── provisioning/datasources/clickhouse.yml
│   │   ├── provisioning/dashboards/dashboards.yml
│   │   ├── provisioning/dashboards/adaptif-trafik.json
│   │   └── seed_demo_data.py  ornek kosu ureteci (gelistirme icin)
│   ├── spark/Dockerfile
│   ├── spark/run_spark.sh     spark-submit sarmalayicisi (LF)
│   └── sumo/Dockerfile
├── experiments/
│   ├── .gitkeep
│   └── outputs/.gitkeep
└── docs/
    ├── DURUM.md               bu dosya
    └── diagrams/.gitkeep
```

Kalan `.gitkeep` dosyaları sadece git'in boş dizini takip etmesi için var;
gerçek dosya eklenince silinir. `sumo/` ve `experiments/` hâlâ boş.

Servisler ve portlar: Kafka `localhost:29092` (container içinden
`kafka:9092`), ClickHouse `localhost:8123`, Grafana `localhost:3000`.
`sumo` servisi `sim` profilinde olduğu için `docker compose up` ile
kalkmaz; koşu başına `docker compose run --rm sumo ...` ile çağrılır.

### 4.2. Hangi dosya nereye yazılacak

Kesin liste `CONTRACT.md` dosyasında. Özet:

| Yol | Sahip | Ne olacak |
| --- | --- | --- |
| `sumo/network/map.net.xml` | Mustafa | netconvert çıktısı, üç kavşaklı ağ ✔ |
| `sumo/network/tls.add.xml` | Mustafa | fixed / plan_1 / plan_2 sinyal planları ✔ |
| `sumo/scenarios/*.rou.xml` | Mustafa | normal, surge, lane_drop (+ `lane_drop.add.xml`) ✔ |
| `sumo/traci_bridge.py` | Mustafa | TraCI döngüsü, Kafka yazma, komut uygulama + gecikme ✔ |
| `spark/streaming_job.py` | Mustafa | pencere tabanlı gösterge hesabı ✔ |
| `config.yaml` kavşak/şerit bölümü | Mustafa | gerçek ID'ler ✔ |
| `docker-compose.yml` | Taha | tüm yığın |
| `infra/clickhouse/init.sql` | Taha | 4 tablo, tek şema kaynağı |
| `infra/spark/run_spark.sh` | Taha | Spark çalıştırma script'i (LF) |
| `spark/spark_skeleton.py` | Taha | 1. aşama kanıt testi iskeleti |
| `decision_service/rules.py` | Taha | eşik kuralları, hysteresis, plan seçimi ✔ |
| `decision_service/main.py` | Taha | Kafka + ClickHouse bağlantıları ✔ |
| `decision_service/fake_producer.py` | Taha | bağımsız test üreteci ✔ |
| `infra/grafana/provisioning/` | Taha | datasource + dashboard JSON ✔ |
| `experiments/run_experiments.py` | Taha | 18 koşu otomasyonu |
| `experiments/analyze_results.py` | Taha | tablolar ve grafikler |
| `docs/` | İkisi | rapor ve mimari çizimleri |

### 4.3. Uyulacak kurallar

- **Parametreler koda gömülmez.** Eşik değerleri, topic adları, pencere
  süreleri, tohumlar — hepsi `config.yaml`'dan okunur. Yeni bir parametre
  eklerken önce oraya eklenir. Servis adresleri (`KAFKA_BOOTSTRAP_SERVERS`,
  `CLICKHOUSE_HOST`, `CLICKHOUSE_PORT`) ortam değişkeniyle ezilebilir;
  adları `.env.example` dosyasında.
- **`.env` asla commit edilmez.** `.gitignore`'da, öyle kalacak.
- **Spark karar vermez.** `spark/` altında sinyal planı değiştiren kod
  olmayacak; o iş `decision_service/` içinde. Bu puanlanan bir gereksinim.
- **SUMO çıktıları commit edilmez** (`tripinfo*.xml`, `summary*.xml` vb.).
  Yeniden üretilebilir ve büyükler; `.gitignore`'da zaten dışlandılar.
- **Kapsam proje dokümanıyla belirlenir.** Doküman ne yazıyorsa o yapılır,
  kapsam başka kaynaklara dayanarak genişletilmez. Kontrol yaklaşımı sabit
  zamanlı ve eşik tabanlı adaptif olmak üzere ikiyle sınırlıdır; makine
  öğrenmesi ve pekiştirmeli öğrenme kullanılmaz.
- **Türkçe:** kod yorumları, commit mesajları, README, rapor.
  **İngilizce:** yalnızca kodun kendisi — değişken/fonksiyon/dosya adları,
  Kafka topic ve JSON alan adları, ClickHouse tablo ve sütun adları
  (bunlar kontratta dondurulmuş, çevrilmez).

## 5. Sırada ne var

1. ~~Aşama 5 — Deney otomasyonu ve analiz (Taha)~~ **tamamlandı
   (19 Aralık).**
2. ~~Aşama 5 — 18 Final Deney Koşusu (Taha)~~ **tamamlandı (19 Aralık).**
3. ~~Aşama 5 — Rapor~~ **tamamlandı (20 Aralık).** `docs/rapor.md`,
   proje dokümanı §9'un istediği tüm başlıkları içerecek biçimde yazıldı.
4. ~~Mimari ve veri akışı şemaları~~ **tamamlandı (20 Aralık).**
   `docs/diagrams/` altında üç Mermaid kaynağı ve `img/` altında
   üretilmiş PNG/SVG'ler.
5. ~~Temiz Makine Testi~~ **tamamlandı (20 Aralık).** Sıfır volume,
   `--no-cache --pull` imaj kurulumu, sıfırdan şema, provisioning ve tam
   uzunlukta kapalı döngü koşusu Taha'nın makinesinde, ardından farklı
   fiziksel makinede de (Mustafa — sıfırdan `git clone` + `docker compose
   up -d --build` + `surge/adaptive/101` tam koşusu, 270/270 pencere, 14/14
   komut) teyit edildi.
6. ~~Raporun IEEE şablonuna dökülmesi~~ **tamamlandı (20 Aralık).**
   `docs/rapor.pdf`, `python docs/build_rapor.py` ile üretiliyor.
7. **Teslim (25 Aralık 17:00): Grup numarası 7.** Dosyalar
   `python docs/build_teslim.py --grup 7` ile üretiliyor; `teslim/`
   altında `7_kaynakkod.txt` (40 dosya, 382 KB) ve `7.txt` (depo
   bağlantısı) oluşuyor. Yalnızca bir kişinin yüklemesi yeterli — kimin
   yükleyeceği Mustafa'yla netleştirilecek, ikisi birden yüklemesin.
8. **Sunum hazırlığı (28 Aralık - 8 Ocak):** Kimin neyi anlatacağı ve demo
   biçimi konuşulacak. Demo için canlı koşu yerine Grafana'yı hazır veriyle
   göstermek daha güvenli; canlı koşu 4 dakika sürüyor.

## 6. Riskler ve açık konular

- ~~**Kapalı döngü gecikmesi — en büyük teknik risk.**~~ **Kapandı
  (19 Aralık).** 18 koşuda uçtan uca komut gecikmesi ortanca 4032-4393 ms
  ölçüldü ve adaptif kontrol yüklü senaryolarda sabit zamanlıdan belirgin
  biçimde iyi çıktı. Gecikme hâlâ saniyeler mertebesinde; raporda
  `speed_factor=4.0` ile çalışıldığı ve gerçek zamanlı bir kavşakta bu
  gecikmenin dört katı etki yapacağı belirtilmeli.
- ~~**Eşik ayarı raporun olup olmayacağını belirliyor.**~~ **Kapandı
  (18-19 Aralık).** Eşikler kalibrasyonla donduruldu ve final seride
  `surge` / `lane_drop`'ta -%24 iyileşme verdi. Kalan dürüstlük notu:
  pencere düzeyinde ölçülen bekleme 6-9 sn ve doluluk %16-22 iken eşikler
  25 sn ve %55; yani üç metrikli eşik kümesi **pratikte yalnızca kuyruk
  uzunluğuyla tetikleniyor.** Raporun tartışma bölümünde yazılacak.
- ~~**Kaynak tüketimi.**~~ **Kapandı (19-20 Aralık).** Spark +
  Kafka + ClickHouse + Grafana + SUMO aynı anda Taha'nın makinesinde 18
  koşuluk seri boyunca (85 dakika kesintisiz) ve ayrıca Mustafa'nın
  makinesinde sıfırdan klonlanan temiz yığında sorunsuz çalıştı. Pencere
  tamlığı her iki makinede de %100 kaldı, yani kaynak sıkışması veri
  kaybına yol açmadı.
- **Puanlama kırılımı dokümanda yok — açık kalıyor.** 1. projede 100 puanın
  sekiz kaleme dağılımı yazılıydı; bu dokümanda yok (20 Aralık'ta PDF
  yeniden okunarak doğrulandı). Artık iş bittiği için zaman bütçesi
  açısından önemi kalmadı; yalnızca sunumda neye ağırlık verileceğini
  bilmediğimiz anlamına geliyor.
- **Doğrulandı — `eclipse-sumo` tek başına yetmiyor.** `pip install
  eclipse-sumo==1.20.0` kurulumundan sonra `sumo --version` 1.20.0 veriyor
  ama `import traci` ve `import sumolib` **ModuleNotFoundError** atıyor.
  `traci_bridge.py` bu ikisini kullanacağı için `traci==1.20.0` ve
  `sumolib==1.20.0` ayrıca kurulmalı; SUMO Dockerfile'ında eklendi, yerel
  kurulumda da gerekiyor. CONTRACT §1'deki bağımlılık listesi bu yönüyle
  eksik.

- **Doğrulandı — `traci.lane.getLastStepOccupancy()` 0–1 oranı döner.**
  SUMO 1.20.0'da bu çağrı yüzde değil `0.0–1.0` kesir döndürüyor; `traci_bridge.py`
  içinde `* 100.0` ile `CONTRACT.md` §4'teki `0.0–100.0` aralığına çevrildi.

- **Doğrulandı — `lane_drop` ve ortak 60 sn çevrim çözüldü.** Teknik madde #1
  (`lane_drop.add.xml` + `config.yaml` → `scenario_additionals`) ve #2 (3 plan
  için ortak 60 sn çevrim + `safe_set_program()`) Aşama 2'de uygulandı.

- ~~**README güncelliğini yitirdi.**~~ **Kapandı (19-20 Aralık).** Durum
  bloğu, senaryo tablosu, sonuç özeti, şema ve rapor bağlantıları ile dizin
  yapısı güncellendi.

### Aşama 5 otomasyonu gereksinimleri — KARŞILANDI (19 Aralık)

Doğrulama sırasında ortaya çıkan beş gereksinim de script'lerde
uygulandı:

1. **Spark çıktısı koşu başına saklanmalı.** `docker compose exec -d`
   çıktıyı yutuyor; bu yüzden ilk iki başarısız koşunun sebebi ancak log
   dosyaya yönlendirilince görülebildi. Her koşunun Spark çıktısı
   `experiments/outputs/<run_id>/spark.log` içine yazılacak.
2. **Kafka topic'leri koşu başına sıfırlanacak** (madde 4'ün gereği).
3. **Deney çıktıları saklanacak ve özetleri commit'lenecek.** Kalibrasyon
   sayıları bir kez silindiği için doğrulanamaz hale gelmişti; final
   serinin `tripinfo.xml`, `summary.xml`, `run_manifest.json` ve analiz
   tabloları yerinde kalacak.
4. **Üretilen karar ile uygulanan komut ayrı sayılacak.** Simülasyonun son
   saniyelerinde üretilen bir karar TraCI'ye yetişemeyebiliyor; ölçüldü,
   bir koşuda 7 karardan 6'sı uygulandı. `plan_switch_count` yalnızca
   `signal_decisions`'tan sayılırsa gerçekte uygulanandan fazla raporlar.
5. **İşleme gecikmesi koşu başına kontrol edilecek.** Üç doğrulama
   koşusunun ikisinde ortanca işleme gecikmesi 3.7–5.1 sn iken
   `surge`/`fixed` koşusunda ortanca 18.3 sn, p90 243 sn'ye çıktı. Sabit
   modda bu sonucu etkilemiyor (kontrol döngüsü devrede değil) ama aynı
   gecikme bir adaptif koşuda yaşansa kararlar dakikalarca geç ulaşır ve o
   koşu çöpe gider. Her koşunun gecikme dağılımı kaydedilecek ve eşiği
   aşan koşu işaretlenip tekrarlanacak.

### Rapora girecek gözlemler

- **Eşiklerin ikisi pratikte tetiklenmiyor.** Pencere düzeyinde ölçülen
  bekleme 6–9 sn ve doluluk %16–22 iken eşikler 25 sn ve %55. `enter_rule`
  `any` olmasına rağmen kararı fiilen yalnızca kuyruk uzunluğu veriyor.
  Hata değil ama "üç göstergeye bakıyoruz" demek yanıltıcı olur; tartışma
  bölümünde dürüstçe yazılacak.
- **Adaptif koşular birebir tekrarlanamaz.** Sabit zamanlı koşular tohuma
  bağlı olduğu için birebir aynı çıkıyor; adaptif koşular komutun varış
  zamanına bağlı olduğu için koşudan koşuya küçük farklar gösteriyor
  (bekleme −%21.3 ile −%23.4 arasında). Üç tohum ortalaması bu yüzden
  gerekli.
- ~~**`spark_system_metrics.batch_duration_ms` her satırda 0.**~~
  **Kapandı (19 Aralık).** Süre `lastProgress` sözlüğünde `batchDuration`
  değil, `durationMs` altındaki `triggerExecution` alanında geliyormuş.
  Düzeltme sonrası sütun doldu.

## 7. İş ayrımı

Ekip **2 kişi**: Muhammed Taha Sarıkaya (241307012) ve Mustafa Altay
(241307117).

### Kesinleşen dağılım (27 Kasım 2026)

**Mustafa — simülasyon, veri köprüsü ve Spark analizi**

| Parça | Dosya |
| --- | --- |
| Koridor seçimi, OSM → netconvert → netedit temizliği | `sumo/network/` |
| Gerçek kavşak / main-side şerit / çevrim bilgilerinin girilmesi | `config.yaml` |
| Sinyal planları (fixed, plan_1, plan_2) | `sumo/network/tls.add.xml` |
| 3 senaryo (normal, surge, lane_drop) | `sumo/scenarios/` |
| TraCI köprüsü: ham veri üretimi, komut dinleme, gecikme kaydı | `sumo/traci_bridge.py` |
| Spark Structured Streaming işi | `spark/streaming_job.py` |

**Taha — altyapı, veritabanı, karar servisi, dashboard ve deneyler**

| Parça | Dosya |
| --- | --- |
| Tek komutla kalkan altyapı (Kafka, Spark, ClickHouse, Grafana, SUMO, karar servisi) | `docker-compose.yml`, `infra/` |
| Spark çalıştırma script'i ve boş iskelet | `infra/spark/run_spark.sh`, `spark/spark_skeleton.py` |
| ClickHouse şeması (4 tablo, tek şema kaynağı) | `infra/clickhouse/init.sql` |
| Karar servisi: seviye sınıflandırma, hysteresis, plan seçimi | `decision_service/` |
| Bağımsız test üreteci | `decision_service/fake_producer.py` |
| Grafana dashboard (provisioning ile gömülü) | `infra/grafana/provisioning/` |
| 18 koşunun otomasyonu | `experiments/run_experiments.py` |
| Sonuç analizi, karşılaştırma tabloları ve grafikler | `experiments/analyze_results.py` |

**Rapor:** herkes kendi bölümünü yazar, sonunda birlikte tek dilden geçirilir.

### Aşamalar

| Aşama | Mustafa | Taha |
| --- | --- | --- |
| 1 — Altyapı ve harita | Yerel SUMO 1.20.0 ile OSM temizliği, kavşak/şerit ID'lerinin `config.yaml`'a girilmesi | `docker-compose.yml`, `init.sql`, Dockerfile'lar, `run_spark.sh`, `spark_skeleton.py` |
| 2 — Karar motoru ve senaryolar | `tls.add.xml`, 3 senaryo, plan ön testi, `setProgram` geçiş kontrolü, `traci_bridge.py` producer kısmı | `decision_service/main.py`, `fake_producer.py` |
| 3 — Grafana ve Spark | `streaming_job.py`, `traci_bridge.py` komut dinleme + gecikme kaydı | Grafana dashboard |
| 4 — Entegrasyon ve kalibrasyon | Ortak: kapalı döngü, yalnız [1, 2] kalibrasyon tohumlarıyla eşik ayarı | Ortak |
| 5 — Deneyler, analiz, rapor | SUMO/Spark pürüzleri, kendi rapor bölümleri | 18 koşu, analiz, tablolar ve grafikler |

**1. aşama kanıt testleri** (ikisi birlikte doğrular):

1. Kafka'ya hem host'tan (`localhost:29092`) hem container içinden
   (`kafka:9092`) yaz-oku.
2. `eclipse-sumo==1.20.0` sürümünün yerelde ve container'da eşit olması.
3. `spark_skeleton.py`'nin Kafka'dan okuyup ClickHouse'a en az bir satır
   yazması, `SELECT event_time` ile MATERIALIZED sütunun dolu görünmesi ve
   Grafana veri kaynağının yeşil olması.

### Sözleşme dosyaları

Arayüz kaymasını önlemek için üç dosya repoda durur ve tek doğruluk kaynağı
sayılır:

- `CONTRACT.md` (v2.2) — servisler arası arayüzler, sabit imaj/paket
  sürümleri, kesin metrik formülleri, Kafka JSON şemaları, CLI sözleşmeleri.
- `config.yaml` (v2.2) — çalışma zamanı ayarları, eşikler, tohumlar.
- `.gitattributes` — `*.sh text eol=lf` (Windows'tan imaja kopyalanan
  script'in CRLF yüzünden çalışmaması klasik tuzak).

Bir alan adı veya formül değişecekse önce bu dosyalarda değişir, sonra kodda.

**Yapıldı (27 Kasım):** İskeletteki klasör adları kontratla eşitlendi —
`decision-service/` → `decision_service/`, `sumo/routes/` →
`sumo/scenarios/`, `results/` → `experiments/outputs/`, `producer/`
kaldırıldı (artık `sumo/traci_bridge.py`), `infra/spark/` ve
`infra/grafana/provisioning/` eklendi. `.gitignore`, `.env.example` ve
README de yeni yapıya göre güncellendi. **Kontrat esas alınır.**

### Zamanı gelince ele alınacak teknik maddeler

Kontrat v2.2'de henüz karşılığı olmayan beş nokta. Şimdi durduruyor değil,
ilgili aşamada hatırlanacak:

1. **`lane_drop` senaryosu yalnız `.rou.xml` ile yapılamaz.** Şerit kapasite
   kaybı talep değil ağ değişikliği; additional dosyasında `allow="none"` ya
   da TraCI ile kapatma gerekiyor. `config.yaml`'daki senaryo tanımına ayrı
   bir additional dosya alanı eklenmeli. (Aşama 2)
2. **Plan başına farklı çevrim süresi (`fixed` 60, `plan_1/2` 75) offset'leri
   bozabilir.** Bağlantılı üç kavşakta çevrimi sabit tutup yalnızca yeşil
   dağılımını değiştirmek daha güvenli; `setProgram` geçiş kontrolünü de
   basitleştirir. (Aşama 2)
3. **KAPANDI — `avg_queue_length` formülü olduğu gibi bırakıldı.** Formül
   pencere başına tam 10 örnek varsayıyor ve örnek kaybına kırılgan; ancak
   üç doğrulama koşusunda da pencere tamlığı %100 çıktı, yani kayıp
   yaşanmıyor. Formülü şimdi değiştirmek dondurulmuş eşikleri ve alınmış
   kalibrasyonu geçersiz kılardı. Karar: değiştirilmiyor, gerekçesi burada
   kayıtlı. (Özgün not: SUM(halting_count) / 10 örnek kaybına kırılgan.)
   Pencere eksik dolarsa kuyruk olduğundan küçük görünür ve eşik tam
   tetiklemesi gereken anda tetiklenmez. `AVG(halting_count) × şerit_sayısı`
   daha dayanıklı. (Aşama 3)
4. **KAPANDI — `earliest` kalıyor, topic koşu başına sıfırlanacak.**
   Ölçüldü: topic'te 113.400 eski kayıt varken batch 0 bunları 6031
   kayıt/sn ile taradı, yaklaşık 19 saniye. `latest`'e geçmek maliyeti
   sıfırlardı ama veri kaybı riski getirir — Spark'ın tüketici konumu ilk
   batch'te belirlenir, oysa hazır sinyali `start()` hemen sonrasında
   yazılıyor; arada SUMO veri basmaya başlarsa o pencereler kalıcı olarak
   kaybolur. `earliest` veri kaybedemez. Maliyet, `run_experiments.py`
   koşu başına topic'i silip yeniden oluşturarak sıfırlanacak.
   (Özgün not: her koşu önceki
   tüm koşuların mesajlarını tarıyor. `batch_id = -1` handshake'i zaten
   yazıldığı için `latest` güvenli hale geliyor; alternatif olarak kısa
   retention veya koşu başına ayrı topic. (Aşama 5 öncesi)
5. **KAPANDI — demo verisi silindi (18 Aralık).** Dört tablo da sıfır
   satır; 18 final koşusu için ortam temiz.
   (Özgün not: demo verisi ClickHouse'ta duruyor.) `seed_demo_data.py` ile üretilen
   `demo_` önekli iki koşu dashboard'u doğrulamak için bırakıldı. Koşu
   bazlı tutulduğu için gerçek sonuçlara karışmıyor ve `analyze_results.py`
   zaten yalnızca `run_manifest.json`'daki koşuları işliyor. Yine de
   **4. aşama commit'iyle birlikte silinecek**: 18 gerçek koşu alınmadan
   önce koşu seçicisi temiz olmalı ve rapora yanlışlıkla demo verisinden
   alınmış bir grafik girmemeli.
   Komut: `python infra/grafana/seed_demo_data.py --temizle` (Aşama 4)
6. **KAPANDI — kilitlenme yok, ölçüldü.** `lane_drop` / `fixed` koşusunda
   ağın boşalması izlendi: tepe 233 araç, talep 720'de kesildikten sonra
   yolda kalan araç 207 → 145 → 47 diye düzenli azaldı ve 919. saniyede
   duran araç sayısı sıfıra indi. Ağ tıkanmıyor, boşalıyor; 47 bitmeyen
   araç kilitlenmeden değil, 900 sn ufkunda hâlâ yolda olmaktan
   kaynaklanıyor. `sumo-gui` ile gözle bakmak yerine sayıyla kapatıldı.
   (Özgün not: `--time-to-teleport -1` kilitlenme riski.) Işınlanma kapalıyken ağ tam
   tıkanırsa bir daha açılmaz ve o koşu çöpe gider. Kalibrasyonda en yoğun
   senaryo bir kez `sumo-gui` ile gözle izlenmeli. (Aşama 4)
