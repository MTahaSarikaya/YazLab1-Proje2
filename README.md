# YazLab I — Proje 2: Gerçek Zamanlı Adaptif Trafik Sinyal Kontrol Sistemi

SUMO, Kafka ve Spark Structured Streaming ile gerçek zamanlı veri akışı üzerinden
çalışan eşik tabanlı adaptif trafik sinyal kontrol sistemi.

> **Durum:** Sistem uçtan uca kapalı döngüde çalışıyor ve 18 koşuluk final
> deney serisi tamamlandı. Adaptif kontrol, ani talep artışında ortalama
> bekleme süresini %24.0, şerit kapasitesi kaybında %24.1 azalttı. Sonuç
> tabloları ve grafikleri `experiments/outputs/analysis/` altında. Kurulum
> temiz bir ortamda sıfırdan doğrulandı.

## 📄 Proje Raporu

Final raporu iki biçimde hazırdır:

- **[docs/rapor.pdf](docs/rapor.pdf)** — IEEE iki sütunlu düzende, okunmaya
  hazır sürüm
- **[docs/rapor.md](docs/rapor.md)** — içeriğin kaynağı; PDF bundan üretilir
  (`python docs/build_rapor.py`)

Rapor; problem tanımı, seçilen gerçek konum, senaryo hazırlama, yazılım
mimarisi, eşik mantığı, deneysel tasarım, bulgular ve tartışma bölümlerini
içerir. Şemalar [docs/diagrams/](docs/diagrams/) altındadır.

---

Kocaeli Üniversitesi, Teknoloji Fakültesi, Bilişim Sistemleri Mühendisliği
Yazılım Geliştirme Laboratuvarı I — 2026/27 Güz, 2. Proje

## Ekip

| Ad Soyad | Öğrenci No | Sorumluluk |
| --- | --- | --- |
| Muhammed Taha Sarıkaya | 241307012 | Altyapı, veritabanı, karar servisi, dashboard, deneyler |
| Mustafa Altay | 241307117 | SUMO ağı ve senaryolar, TraCI köprüsü, Spark akış analizi |

## Problem

Sabit zamanlı sinyal planları, trafik talebindeki kısa süreli ve bölgesel
değişimlere uyum sağlayamaz. Bu projede birbirine bağlı üç sinyalize kavşaktan
üretilen akış verisi yakın gerçek zamanlı olarak analiz edilir; kavşak
yoğunluğu tanımlı eşikleri aştığında önceden hazırlanmış sinyal planlarından
uygun olanı otomatik devreye alınır.

Makine öğrenmesi veya pekiştirmeli öğrenme **kullanılmaz**. Karar mekanizması
ölçülebilir trafik göstergeleri üzerinde çalışan eşik kurallarıdır.

## Mimari

```
SUMO (TraCI)  ──►  Python producer  ──►  Kafka  ──►  Spark Structured Streaming
                                                              │
                                                              ├──►  ClickHouse  ──►  Grafana
                                                              │
                                                              ▼
                                                       Karar servisi
                                                              │
                                                              ▼
                                            SUMO sinyal planı değişikliği (TraCI)
```

Ayrıntılı mimari, veri akışı ve karar mekanizması şemaları
[`docs/diagrams/`](docs/diagrams/) altındadır (Mermaid kaynağı + üretilmiş
PNG/SVG).

Tasarım kuralı: **analiz ve kontrol katmanları ayrıdır.** Spark yalnızca
gösterge üretir, sinyal planını değiştirmez. Plan değişikliği kararını ve
uygulamasını ayrı bir karar servisi yapar.

## Teknoloji yığını

| Araç | Kullanım amacı |
| --- | --- |
| SUMO | Mikroskobik trafik simülasyonu |
| OpenStreetMap | Gerçek yol geometrisi |
| Python + TraCI | Veri okuma ve sinyal kontrolü |
| Apache Kafka | Gerçek zamanlı veri akışı |
| Spark Structured Streaming | Pencere tabanlı akış analizi |
| ClickHouse | Analitik / zaman serisi saklama |
| Grafana | Gerçek zamanlı dashboard |
| Docker Compose | Servis orkestrasyonu |

## Dizin yapısı

```
CONTRACT.md           Servisler arası arayüz sözleşmesi (tek doğruluk kaynağı)
config.yaml           Çalışma zamanı ayarları, eşikler, tohumlar
docker-compose.yml    Tüm yığını ayağa kaldıran tanım
sumo/
  network/            .net.xml ve tls.add.xml (sinyal planları)
  scenarios/          Senaryo bazlı .rou.xml dosyaları
  traci_bridge.py     TraCI ile veri üretimi ve sinyal planı uygulama
spark/
  streaming_job.py    Pencere tabanlı gösterge hesabı
decision_service/     Eşik kuralları, hysteresis, plan seçimi
infra/
  clickhouse/         init.sql — tablo şemaları
  grafana/            Dashboard provisioning
  spark/              Spark çalıştırma script'i
experiments/
  run_experiments.py  18 koşuyu otomatik çalıştırır
  analyze_results.py  Sonuç tabloları ve grafikler
  outputs/            Koşu çıktıları ve run_manifest.json
docs/
  rapor.md            Final raporunun içerik kaynağı
  rapor.pdf           IEEE düzeninde üretilmiş rapor
  build_rapor.py      rapor.md -> IEEE iki sütunlu PDF
  build_teslim.py     Teslim için iki .txt dosyasını üretir
  DURUM.md            Projenin güncel durumu ve karar notları
  diagrams/           Mermaid kaynakları ve üretilmiş görseller
```

Dosya adları ve servisler arası arayüzler `CONTRACT.md` dosyasında
dondurulmuştur. Bir alan adı veya formül değişecekse önce orada değişir.

## Senaryolar

Üç senaryo aynı ağ üzerinde hem sabit zamanlı hem adaptif kontrol ile
çalıştırılır. Karşılaştırmanın adil olması için rota dosyaları, simülasyon
süresi ve başlangıç koşulları iki yaklaşımda aynı tutulur.

| # | Senaryo | Dosya | Açıklama |
| --- | --- | --- | --- |
| 1 | Normal trafik | `normal.rou.xml` | Referans talep seviyesi |
| 2 | Ani talep artışı | `surge.rou.xml` | Çift dalgalı: önce ana yolda, sonra yan yolda zirve |
| 3 | Kapasite kaybı | `lane_drop.rou.xml` + `lane_drop.add.xml` | 120.–540. sn arası sağ şerit kapalı |

Her senaryo üç farklı rastgele tohumla (`101`, `102`, `103`) çalıştırılır,
sonuçlar ortalama üzerinden raporlanır. Kalibrasyonda kullanılan tohumlar
(`1`, `2`) değerlendirme tohumlarından ayrıktır.

## Değerlendirme metrikleri

- **Trafik:** bekleme süresi, kuyruk uzunluğu, seyahat süresi, throughput,
  ortalama hız, duruş sayısı
- **Sistem:** uçtan uca gecikme (SUMO → karar uygulaması), işlenen kayıt/saniye,
  veri akışının sürekliliği
- **Karşılaştırma:** sabit zamanlı ve adaptif kontrol arasındaki yüzde değişim

## Sonuçlar

18 koşu (3 senaryo × 2 mod × 3 tohum), üç tohumun ortalaması:

| Metrik | `normal` | `surge` | `lane_drop` |
| --- | --- | --- | --- |
| Bekleme süresi | %0 | **−%24.0** | **−%24.1** |
| Kuyruk uzunluğu | %0 | −%26.9 | −%30.0 |
| Seyahat süresi | %0 | −%8.9 | −%5.3 |
| Throughput | %0 | +%2.4 | +%10.9 |
| Ortalama hız | %0 | +%11.4 | +%12.5 |

`normal` senaryoda hiçbir eşik aşılmadığı için karar üretilmemiş, adaptif
sonuç sabit planla birebir aynı çıkmıştır — sistem yük olmadığında müdahale
etmez. Ayrıntılar ve tartışma için [`docs/rapor.md`](docs/rapor.md).

Uçtan uca komut gecikmesi: ortanca 4248 ms (p90 4753 ms). Bu sürenin
%90.5'i analiz penceresinden, %7.3'ü komut iletimi ve uygulanmasından gelir.

## Çalıştırma

Tüm yığın tek komutla kalkar:

```bash
docker compose up -d --build
```

Ayağa kalkan servisler: Kafka (`localhost:29092`), ClickHouse
(`localhost:8123`), Grafana (`localhost:3000`), Spark ve karar servisi.
ClickHouse şeması ilk açılışta `infra/clickhouse/init.sql` dosyasından
kurulur, Grafana veri kaynağı provisioning ile hazır gelir.

SUMO servisi `sim` profilinde olduğu için `up` ile başlamaz; koşu başına
çağrılır:

```bash
docker compose run --rm sumo python /app/sumo/traci_bridge.py --help
```

Yapılandırma parametreleri koda gömülmez; `config.yaml` dosyasından okunur.
Servislerin adresleri yerel çalıştırma için ortam değişkenleriyle ezilebilir
— adları `.env.example` dosyasında.

### Karar servisini tek başına denemek

Karar servisi, SUMO ve Spark çalıştırmadan da tek başına denenebilir.
Üreteç `traffic.metrics` topic'ine `CONTRACT.md` §5 şemasında mesaj basar;
eşik kurallarını istenen deseni vererek sınamak simülasyon kurmaktan çok
daha hızlı:

```bash
python decision_service/fake_producer.py --scenario surge --junctions J1,J2,J3
```

Senaryolar: `normal` (hiç plan değişikliği beklenmez), `surge` (yükselme ve
geri dönüş), `switch` (ana yoldan yan yola doğrudan geçiş), `flap` (eşik
etrafında salınım — hysteresis sayesinde plan değişmemeli). `--mode fixed`
ile sabit zamanlı koşu taklit edilir; o modda komut üretilmemelidir.

Kararlar `docker compose logs -f decision_service` çıktısında ve
`traffic_db.signal_decisions` tablosunda görünür.

### Tek bir kapalı döngü koşusu

Her koşuda Spark önce başlar ve hazır sinyalini (`batch_id = -1`) yazar;
SUMO ancak o sinyal görüldükten sonra başlatılır, yoksa simülasyonun ilk
saniyeleri Spark dinlemeye başlamadan akar ve o pencereler kaybolur.

```bash
docker compose exec -d spark /usr/local/bin/run_spark.sh \
  --config /app/config.yaml --run-id <run_id> \
  --checkpoint-dir /tmp/spark_checkpoints/<run_id>
```

```bash
docker compose run --rm sumo python /app/sumo/traci_bridge.py \
  --config /app/config.yaml --scenario surge --mode adaptive \
  --seed 1 --run-id <run_id> --output-dir /app/experiments/outputs/<run_id>
```

`--mode fixed` sabit zamanlı karşılaştırma tabanını koşar; o modda karar
servisi komut üretmez ve TraCI komut dinlemez. Koşu bitince `tripinfo.xml`
ve `summary.xml` çıktı klasörüne, göstergeler ise ClickHouse'a yazılır.

### Deney serisi

Host tarafındaki bağımlılıklar bir kez kurulur:

```bash
python -m pip install -r experiments/requirements.txt
```

18 final koşusu (3 senaryo × 2 mod × 3 tohum) tek komutla alınır. Script
koşu başına Kafka topic'lerini sıfırlar, Spark'ı başlatıp hazır sinyalini
bekler, SUMO'yu koşturur, Spark'ın temiz kapanmasını bekler ve koşunun
sağlık göstergelerini kaydeder:

```bash
python experiments/run_experiments.py
```

Otomasyonu tam seriyi başlatmadan sınamak için kısa koşular:

```bash
python experiments/run_experiments.py --quick --scenarios surge --seeds 101
```

Geçerli koşular `experiments/outputs/run_manifest.json` dosyasına yazılır.
Analiz yalnızca o listedeki koşuları işler; elle alınmış deneme koşuları
sonuçlara karışmaz:

```bash
python experiments/analyze_results.py
```

Çıktılar `experiments/outputs/analysis/` altına düşer: koşu bazında ve
senaryo bazında CSV tabloları, sabit-adaptif karşılaştırma tablosu, yüzde
değişim grafiği ve kuyruk zaman serisi.

### Dashboard

Grafana `http://localhost:3000` adresinde açılır; dashboard provisioning ile
gömülü geldiği için içe aktarma gerekmez. Üstteki **Koşu** seçicisi
varsayılan olarak en güncel `run_id` değerini seçer.

Paneller: kavşakların anlık durumu, kuyruk uzunluğu ve ortalama bekleme
süresi zaman serileri, aktif sinyal planının zaman çizelgesi, kontrol
değişiklikleri tablosu, pencere işleme gecikmesi, uçtan uca gecikme ve
işlenen kayıt/saniye.

SUMO ağı ve Spark işi hazır olmadan panelleri denemek için tutarlı bir
örnek koşu üretilebilir. Üretilen plan değişiklikleri uydurma değildir;
göstergeler gerçek karar motoruna verilip kararlar ondan alınır:

```bash
python infra/grafana/seed_demo_data.py
```

Üretilen koşular `demo_` ile başlar ve tek komutla silinir:

```bash
python infra/grafana/seed_demo_data.py --temizle
```

### Testler

Karar kurallarının birim testleri SUMO, Kafka ve ClickHouse olmadan çalışır:

```bash
python -m unittest decision_service.test_rules -v
```

## Teslim tarihleri

- Grup oluşturma son tarih: 13 Kasım 2026, 23.59
- Proje son teslim: 25 Aralık 2026, 17.00
- Sunumlar: 28 Aralık 2026 – 8 Ocak 2027
