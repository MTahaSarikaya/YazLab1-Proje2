# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi: Eşik Tabanlı Bir Prototip ve Sabit Zamanlı Kontrol ile Karşılaştırması

**Muhammed Taha Sarıkaya** — Bilişim Sistemleri Mühendisliği, Teknoloji Fakültesi, Kocaeli Üniversitesi, Kocaeli, Türkiye — 241307012@kocaeli.edu.tr · Öğrenci No: 241307012

**Mustafa Altay** — Bilişim Sistemleri Mühendisliği, Teknoloji Fakültesi, Kocaeli Üniversitesi, Kocaeli, Türkiye — Öğrenci No: 241307117

Kod deposu: https://github.com/MTahaSarikaya/YazLab1-Proje2

---

**Özet**—Bu çalışmada, gerçek bir kentsel koridordaki üç bağlantılı sinyalize
kavşağın trafik durumunu gerçek zamanlı veri akışı üzerinden izleyen ve sinyal
planlarını eşik tabanlı biçimde uyarlayan bir prototip sistem geliştirilmiştir.
Simülasyon ortamı olarak SUMO, veri akışı için Apache Kafka, pencere tabanlı
analiz için Spark Structured Streaming, zaman serisi saklama için ClickHouse ve
görselleştirme için Grafana kullanılmış; tüm servisler Docker Compose ile tek
komutla ayağa kalkacak biçimde paketlenmiştir. Makine öğrenmesi veya
pekiştirmeli öğrenme kullanılmamış; karar mekanizması kuyruk uzunluğu, ortalama
bekleme süresi ve şerit doluluğu üzerinde çalışan, hysteresis'li ve minimum plan
tutma süresine sahip eşik kurallarından oluşmaktadır. Üç senaryo (normal trafik,
ani talep artışı, şerit kapasitesi kaybı), iki kontrol yaklaşımı (sabit zamanlı
ve adaptif) ve üç rastgele tohum ile toplam 18 koşu alınmıştır. Adaptif kontrol,
yüklü senaryolarda ortalama bekleme süresini ani talep artışında %24.0, şerit
kapasitesi kaybında %24.1 azaltmış; şerit kaybı senaryosunda değerlendirme
ufkunu tamamlayamayan araç sayısı 75/99/95'ten 0/38/30'a inmiştir. Normal
trafik senaryosunda hiçbir eşik aşılmadığı için karar üretilmemiş ve adaptif
kontrol sabit zamanlı kontrolle birebir aynı sonucu vermiştir; bu koşular
sistemin yük olmadığında müdahale etmediğini gösteren bir kontrol grubu olarak
değerlendirilmiştir. Uçtan uca gecikmenin ortancası 4248 ms ölçülmüş ve bu
sürenin %90.5'inin analiz katmanından, yalnızca %7.3'ünün komut iletimi ve
uygulanmasından kaynaklandığı belirlenmiştir.

**Anahtar Kelimeler**—adaptif trafik sinyal kontrolü, akış işleme, eşik tabanlı
karar, hysteresis, SUMO, Apache Kafka, Spark Structured Streaming

---

## I. GİRİŞ

Sabit zamanlı sinyal planları, önceden belirlenmiş yeşil süreleriyle çalışır ve
trafik talebindeki kısa süreli veya bölgesel değişimlere uyum sağlayamaz. Gün
içindeki ortalama talebe göre ayarlanmış bir plan, ani bir talep artışı ya da
bir şeridin kapanması durumunda kuyruk büyümesini hızlandırabilir; buna karşılık
talep düştüğünde boş bir kola gereğinden fazla yeşil süre ayırarak kapasiteyi
israf eder.

Bu projede ele alınan problem, birbirine bağlı kavşaklardan üretilen akış
verisinin yakın gerçek zamanlı olarak analiz edilmesi ve yoğunluk belirli
eşikleri aştığında önceden tanımlı sinyal planlarından uygun olanın otomatik
biçimde devreye alınmasıdır. Amaç, makine öğrenmesi veya pekiştirmeli öğrenme
kullanmadan, ölçülebilir trafik göstergelerine dayalı bir eşik kontrol
mekanizması geliştirmek ve bu mekanizmanın sabit zamanlı kontrol ile
karşılaştırıldığında trafik performansına ve sistem gecikmesine etkisini
deneysel olarak değerlendirmektir [1].

Çalışmanın ikinci bir hedefi, tek bir teknolojinin değil, birden fazla büyük
veri bileşeninin birlikte çalıştığı yeniden üretilebilir bir altyapı kurmaktır.
Veri üretimi (SUMO/TraCI), taşınması (Kafka), işlenmesi (Spark Structured
Streaming), saklanması (ClickHouse), görselleştirilmesi (Grafana) ve karar
üretimine dönüştürülüp simülasyona geri beslenmesi tek bir Docker Compose
tanımı altında toplanmıştır.

Raporun II. bölümünde seçilen gerçek konum ve ağın hazırlanması, III. bölümde
senaryoların ve sinyal planlarının hazırlanması, IV. bölümde yazılım mimarisi
ve kullanılan üçüncü taraf bileşenler, V. bölümde eşik mantığı, VI. bölümde
deneysel tasarım, VII. bölümde bulgular, VIII. bölümde tartışma ve sınırlamalar,
IX. bölümde sonuç yer almaktadır.

## II. SEÇİLEN KONUM VE AĞ HAZIRLAMA

### A. Koridor Seçimi

Simülasyon ağı, Tekirdağ ilinin Çorlu ilçesindeki **Bülent Ecevit Bulvarı**
üzerinde yer alan, birbirine bağlı üç ışıklı kavşaktan oluşan gerçek bir
koridordan üretilmiştir. Koridorun seçilmesinde kavşakların birbirini trafik
akışı açısından etkileyecek kadar yakın olması belirleyici olmuştur; kavşaklar
arası mesafeler Tablo I'de verilmiştir.

**TABLO I.** SEÇİLEN KORİDORDAKİ KAVŞAKLAR

| Kavşak | Konum | Bir önceki kavşağa uzaklık |
| --- | --- | --- |
| `J1` | Bülent Ecevit Blv. × Mustafa Kemal 2. Sk. / Atay Cd. | — |
| `J2` | Bülent Ecevit Blv. × Mustafa Kemal Cd. / Güldalı Sk. | ~531 m |
| `J3` | Bülent Ecevit Blv. × Şinasi Kurşun Cd. | ~415 m |

### B. OpenStreetMap'ten SUMO Ağına Dönüşüm

Yol geometrisi ve kavşak bağlantıları OpenStreetMap'ten [2] alınmış ve SUMO'nun
`netconvert` aracıyla [3] SUMO ağ biçimine dönüştürülmüştür. Dönüşüm sonucunda
elde edilen ağ UTM projeksiyonludur ve `netconvert` çıktısında sıfır uyarı
bulunmaktadır. Ağın özeti şöyledir:

- 20 kenar, 11 düğüm, 3 trafik ışığı (`J1`, `J2`, `J3`), 18 giriş şeridi.
- Ana arter her yönde 2 şerit; bu, kavşak başına 4 `main` giriş şeridi demektir.
- Yan yollar her yönde 1 şerit; kavşak başına 2 `side` giriş şeridi.

Gerçek kavşak kimlikleri (`tls_id`) ile `main` ve `side` şerit kimlikleri
`config.yaml` dosyasına işlenmiştir; sistemin hiçbir yerinde şerit kimliği koda
gömülü değildir. Ağ dosyasının hem yerel kurulumda hem de SUMO konteynerinde
aynı SUMO sürümüyle (1.20.0) sıfır uyarıyla yüklendiği doğrulanmıştır.

Gerçek trafik sayım verisi kullanılmamıştır; ders dokümanının izin verdiği
biçimde [1] trafik talebi kontrollü ve tekrarlanabilir olacak şekilde sentetik
olarak üretilmiştir (bkz. III-A).

## III. SENARYOLARIN VE SİNYAL PLANLARININ HAZIRLANMASI

### A. Trafik Talebinin Üretilmesi

Talep, SUMO rota dosyalarında `probability` tabanlı akışlarla tanımlanmıştır.
Üç senaryonun tamamında talep üretimi 720. saniyede durur; simülasyon ise 920.
saniyeye kadar sürer. Bu fark bilinçlidir: değerlendirme ufku 900 saniyedir ve
son 180 saniye, talep kesildikten sonra ağdaki araçların boşalmasına ayrılmıştır.
Son 20 saniye ise akış penceresinin kapanabilmesi için bırakılan boşaltma
payıdır.

**TABLO II.** SENARYOLAR

| Senaryo | Kurgu |
| --- | --- |
| `normal` | Referans talep seviyesi; koridor boyunca dengeli akış |
| `surge` | Çift dalgalı ani talep artışı: önce ana yolda zirve, ardından yan yolda zirve |
| `lane_drop` | Kapasite kaybı: 120.–540. saniyeler arasında sağ şeridin kapatılması |

`surge` senaryosunun çift dalgalı kurgulanması, karar mekanizmasının yalnızca
"yoğunluk var mı" sorusunu değil, "hangi kolda" sorusunu da yanıtlamak zorunda
kalması içindir. Tek yönlü bir zirve, `plan_1` ile `plan_2` arasındaki doğrudan
geçiş kuralını hiç sınamazdı.

`lane_drop` senaryosundaki şerit kapatma, ayrı bir SUMO ek dosyasıyla
(`lane_drop.add.xml`) tanımlanmış ve `config.yaml` üzerinden senaryoya
bağlanmıştır.

### B. Sinyal Planları

Her kavşak için üç sinyal planı tanımlanmıştır. Üçünün de çevrim süresi
60 saniyedir; farklılaşan şey yeşil sürelerin kollar arasındaki dağılımıdır.
Çevrim süresinin sabit tutulması, plan değişiminde komşu kavşakların
koordinasyonunun bozulmamasını sağlar.

**TABLO III.** SİNYAL PLANLARI (ANA YOL YEŞİL / SARI / YAN YOL YEŞİL / SARI)

| Plan | Rol | Faz süreleri (sn) |
| --- | --- | --- |
| `fixed` | Dengeli sabit zamanlı taban plan | 27 / 3 / 27 / 3 |
| `plan_1` | Ana artere öncelik | 41 / 3 / 13 / 3 |
| `plan_2` | Yan yola öncelik (tahliye) | 15 / 3 / 39 / 3 |

Kavşaklar arası koordinasyon için offset değerleri `J1: 0`, `J2: 36`, `J3: 6`
saniye olarak ayarlanmıştır. `fixed` planı, SUMO'nun varsayılan aktif programı
olması için ek dosyada son sırada tanımlanmıştır.

### C. Güvenli Plan Geçişi

Plan değişikliği TraCI'nin `setProgram` çağrısıyla uygulanır. Ham çağrının
kullanıldığı ilk denemelerde, geçişin sarı fazı atlayarak doğrudan yeşilden
kırmızıya (`G → r`) geçtiği gözlenmiştir. Bu, gerçek bir kavşakta kabul
edilemez bir davranıştır. Sorun, mevcut faz indeksini ve sarı süresini koruyarak
geçiş yapan bir sarmalayıcı fonksiyonla (`safe_set_program()`) giderilmiştir.
Düzeltme sonrası yapılan doğrulamada **0 sarı atlama**, **minimum 3 saniye sarı
süresi** ve **0 çarpışma** ölçülmüştür.

## IV. YAZILIM MİMARİSİ

### A. Genel Yapı

Sistem servis tabanlı olarak tasarlanmıştır. Şekil 1 bileşenleri ve aralarındaki
veri yollarını göstermektedir.

![Sistem mimarisi](diagrams/img/mimari-genis.png)

**Şekil 1.** Sistem mimarisi: veri yolu ve kapalı döngü. Ayrıntılı, konteyner
sınırlarını da gösteren görünüm için bkz. `docs/diagrams/mimari.md`.

Tasarımın merkezindeki kural, ders dokümanının da açıkça istediği gibi [1],
**analiz ve kontrol katmanlarının ayrı tutulmasıdır.** Spark yalnızca gösterge
üretir; sinyal planına dokunmaz. Plan değişikliği kararını ayrı bir karar
servisi verir, uygulamayı ise TraCI köprüsü yapar. Bu ayrım sayesinde karar
kuralları, Kafka ve SUMO çalıştırılmadan tek başına test edilebilmektedir.

**TABLO IV.** BİLEŞEN SORUMLULUKLARI

| Bileşen | Sorumluluğu | Sorumlu olmadığı |
| --- | --- | --- |
| `traci_bridge.py` | Şerit verisi okumak, komutları uygulamak | Karar vermek |
| `streaming_job.py` | Pencere göstergelerini hesaplamak | Plan değiştirmek |
| `rules.py` | Eşik ve hysteresis mantığı | Kafka/ClickHouse/TraCI bilmek |
| `main.py` | Kuralları akışa bağlamak | Eşik değeri barındırmak |

### B. Kapalı Döngü ve Veri Akışı

Veri yolu bir çevrim oluşturur: SUMO → TraCI köprüsü → `traffic.raw` → Spark →
`traffic.metrics` → karar servisi → `signal.commands` → TraCI köprüsü → SUMO.
Döngünün gerçekten kapandığı veriden doğrulanabilmektedir: uygulanan bir plan,
sonraki pencerelerin `junction_metrics` kayıtlarında `active_plan` alanı olarak
geri görünür.

![Veri akışı ve zamanlama](diagrams/img/veri-akisi-sira.png)

**Şekil 2.** Komut üreten bir pencerenin yaşam döngüsü ve ölçülen gecikmeler.

Pencere göstergeleri 10 saniyelik simülasyon zamanı pencerelerinde, 5 saniyelik
watermark gecikmesiyle ve 1 saniyelik tetikleme aralığıyla hesaplanır.
Hesaplanan göstergeler şunlardır: kavşak toplam kuyruk ortalaması, ana yol ve
yan yol için şerit başına kuyruk, ortalama bekleme süresi, araç sayısıyla
ağırlıklandırılmış ortalama hız ve ortalama şerit doluluğu.

Kavşak düzeyindeki toplama formülleri tek bir sözleşme dosyasında
(`CONTRACT.md`) dondurulmuştur; bir alan adı veya formül değişecekse önce orada
değişir. Bu, iki kişinin paralel çalıştığı bir projede servisler arası
uyumsuzluğu önlemek için alınmış bir karardır.

### C. Koşu İzolasyonu ve Başlatma Sırası

Her koşunun kendi `run_id` değeri vardır ve tüm tablolar bu alana göre
filtrelenir. Koşu başlatma sırası, pencere kaybını önleyecek biçimde
kurgulanmıştır:

1. Üç Kafka topic'i silinip yeniden oluşturulur.
2. Spark başlatılır.
3. Spark, Kafka'yı dinlemeye hazır olduğunda `spark_system_metrics` tablosuna
   `batch_id = -1` kaydını yazar.
4. Bu kayıt görülmeden SUMO başlatılmaz.

Dördüncü adım olmadan simülasyonun ilk saniyeleri Spark dinlemeye başlamadan
akar ve o pencereler kalıcı olarak kaybolur. Topic sıfırlama ise koşular arası
veri sızmasını engeller; Spark `startingOffsets = earliest` ile okuduğu için
önceki koşunun kayıtları aksi halde yeni koşunun ilk toplu işine karışır.

### D. Veri Modeli

ClickHouse üzerinde `traffic_db` veritabanında dört MergeTree tablosu
bulunmaktadır. Her tabloya, Grafana zaman serisi panellerinin doğrudan
kullanabilmesi için `DateTime64(3)` tipinde `MATERIALIZED` bir `event_time`
sütunu eklenmiştir; servisler bu sütunu ayrıca göndermez.

**TABLO V.** CLICKHOUSE TABLOLARI

| Tablo | İçerik | Yazan |
| --- | --- | --- |
| `junction_metrics` | Pencere göstergeleri | Spark |
| `signal_decisions` | Üretilen plan değişikliği kararları | Karar servisi |
| `system_latency` | Komut başına uçtan uca gecikme | TraCI köprüsü |
| `spark_system_metrics` | Akış sağlığı ve işleme hızı | Spark |

### E. Dashboard

Grafana dashboard'u provisioning ile gömülü gelir; içe aktarma gerektirmez.
Üstteki koşu seçicisi varsayılan olarak en güncel `run_id` değerini seçer.
Dashboard 12 panelden oluşur ve ders dokümanının istediği [1] dört unsuru
karşılar: üç kavşağın anlık durumu, seçili sinyal planı, kuyruk/bekleme
göstergeleri ve kontrol değişikliklerinin zaman çizelgesi. Ayrıca pencere
işleme gecikmesi, uçtan uca gecikme ve işlenen kayıt/saniye panelleri
bulunmaktadır.

Aktif sinyal planının zaman çizelgesi, SQL tarafında pivot yerine Grafana'nın
`partitionByValues` dönüşümüyle üretilmiştir; böylece kavşak adları değiştiğinde
panel bozulmaz.

### F. Kullanılan Üçüncü Taraf Bileşenler

Tüm imaj ve paket sürümleri sabitlenmiştir; hiçbir bağımlılık `latest` etiketiyle
kullanılmamıştır.

**TABLO VI.** ÜÇÜNCÜ TARAF BİLEŞENLER VE SÜRÜMLERİ

| Bileşen | Sürüm | Kullanım amacı |
| --- | --- | --- |
| Eclipse SUMO [3] | 1.20.0 | Mikroskobik trafik simülasyonu |
| OpenStreetMap [2] | — | Gerçek yol geometrisi |
| TraCI / `sumolib` [4] | 1.20.0 | Simülasyon okuma ve sinyal kontrolü |
| Apache Kafka [5] | 3.7.1 (KRaft) | Gerçek zamanlı veri akışı |
| Apache Spark [6] | 3.5.1 | Pencere tabanlı akış analizi |
| ClickHouse [7] | 24.8 | Analitik / zaman serisi saklama |
| Grafana [8] | 11.2.0 | Gerçek zamanlı dashboard |
| `grafana-clickhouse-datasource` | — | Grafana veri kaynağı eklentisi |
| `clickhouse-connect` [7] | 0.8.18 / 1.13.0 | ClickHouse HTTP istemcisi |
| `kafka-python-ng` | — | Python Kafka istemcisi |
| Docker Compose [9] | — | Servis orkestrasyonu |
| Python | 3.11 (Spark imajında 3.8.10) | Servislerin uygulama dili |

İki ayrı `clickhouse-connect` sürümünün bulunmasının nedeni ölçülmüş bir
uyumsuzluktur: resmi Spark imajının Python sürümü 3.8.10'dur ve bu sürümde
`clickhouse-connect` 0.9 ve üzeri `TypeError: 'type' object is not subscriptable`
hatası vermektedir. Spark konteynerinde 0.8.18, Python 3.11 tabanlı diğer
servislerde 1.13.0 sürümü sabitlenmiştir.

Benzer biçimde, `pip install eclipse-sumo==1.20.0` kurulumunun tek başına
yetmediği ölçülmüştür: `sumo --version` çalışmakta, ancak `import traci` ve
`import sumolib` `ModuleNotFoundError` vermektedir. Bu nedenle `traci` ve
`sumolib` paketleri SUMO konteynerine ayrıca kurulmaktadır. SUMO ikilisi
`python:3.11-slim` imajında X11 kütüphanelerini de gerektirdiğinden ilgili
sistem paketleri imaja eklenmiştir.

## V. EŞİK MANTIĞI

### A. Yoğunluk Seviyeleri

Her kavşağa, üç göstergeye bakılarak bir yoğunluk seviyesi atanır: `low`,
`medium`, `high`. Eşiklerin uygulandığı göstergeler kuyruk uzunluğu, ortalama
bekleme süresi ve ortalama şerit doluluğudur.

**TABLO VII.** EŞİK DEĞERLERİ

| Bant | Kuyruk (araç) | Bekleme (sn) | Doluluk (%) |
| --- | --- | --- | --- |
| `high_enter` | 12.0 | 25.0 | 55.0 |
| `high_exit` | 8.0 | 15.0 | 40.0 |
| `medium_enter` | 6.0 | 12.0 | 30.0 |
| `medium_exit` | 3.0 | 6.0 | 18.0 |

### B. Hysteresis

Seviye geçişleri iki ayrı bakımdan asimetriktir:

1. **Kural asimetrisi:** Yükselmek için üç göstergeden *herhangi biri* giriş
   eşiğini aşmalıdır (`enter_rule: any`); düşmek için üçünün *tamamı* çıkış
   eşiğinin altına inmelidir (`exit_rule: all`). Tek bir göstergenin patlaması
   müdahaleyi hak eder — kuyruk normal görünürken bekleme süresinin tavan
   yapması da bir tıkanmadır. Buna karşılık biri hâlâ kötüyken seviyeyi
   indirmek erken olur.
2. **Değer asimetrisi:** Giriş ve çıkış eşikleri farklı değerlerdedir.
   `high` seviyesine girmek için kuyruğun 12'ye ulaşması, çıkmak için 8'in
   altına inmesi gerekir.

![Yoğunluk seviyeleri durum makinesi](diagrams/img/karar-seviye.png)

**Şekil 3.** Yoğunluk seviyelerinin durum makinesi. Giriş ve çıkış eşiklerinin
farklı olması hysteresis'i oluşturur.

`medium` seviyesi bilinçli olarak hiçbir şey yapmaz; yalnızca bir izleme/uyarı
bölgesidir ve dashboard'da görünür. Plan değiştirmez.

### C. Plan Geçiş Kuralları

Seviye tek başına plan değiştirmez. Her geçiş iki ek şarta bağlıdır:

- **Ardışık pencere şartı:** `high` seviyesinin 3 ardışık pencere sürmesi
  gerekir. Anlık bir sıçrama plan değiştirmeye yetmez.
- **Minimum plan tutma süresi:** Her değişiklikten sonra 90 simülasyon saniyesi
  (yaklaşık 1–2 sinyal çevrimi) kilit vardır. Sinyal planını saniyede bir
  değiştirmek trafiği düzeltmez, bozar.

Geri dönüş de en az yükselme kadar ciddiye alınır: `fixed` plana dönmek için de
3 ardışık pencere ve tutma süresi şartı aranır. Aksi halde trafik bir an
rahatlayınca plan geri döner, hemen ardından tekrar yükselir ve salınım başlar.

![Plan geçişleri durum makinesi](diagrams/img/karar-plan.png)

**Şekil 4.** Plan geçişleri durum makinesi. Her geçiş ardışık pencere ve
minimum plan tutma süresi şartlarına bağlıdır.

### D. Hangi Kola Öncelik Verilir

Yoğunluk `high` olduğunda hangi planın devreye gireceği, **şerit başına** kuyruk
karşılaştırmasıyla belirlenir: `main_queue_per_lane` değeri
`side_queue_per_lane` değerine eşit veya ondan büyükse `plan_1`, aksi halde
`plan_2` seçilir.

Toplam kuyruk kullanılsaydı, dört şeritli ana yol tek şeritli yan yola karşı her
zaman haksız biçimde öne çıkardı.

### E. plan_1 ↔ plan_2 Doğrudan Geçişi

Bir öncelik planı aktifken yoğunluk sürüyorsa, yanlış kola öncelik verilmiş
olabilir. Karşı kola geçmek için iki sayısal şart birden aranır: karşı kolun
şerit başı kuyruğu, mevcut kolunkinin **1.25 katını** ve ayrıca **2.0 araç/şerit**
tabanını aşmalıdır. İkinci şart olmasaydı, mevcut kolda 0.4 araç varken karşıda
0.6 araç olması 1.25 katı sağlar ve plan boş yere değişirdi; oran küçük sayılarda
yanıltıcıdır.

### F. Hysteresis'in Ölçülen Etkisi

Kalibrasyon aşamasında, hysteresis açık ve kapalı iki yapılandırma aynı koşu
koşullarında karşılaştırılmıştır.

**TABLO VIII.** HYSTERESIS'İN SALINIMA ETKİSİ

| Yapılandırma | Plan değişimi sayısı |
| --- | --- |
| Hysteresis kapalı (tek eşik) | 58 |
| Hysteresis açık (giriş/çıkış ayrı) | 17 |

Salınımda **%70.7 azalma** ölçülmüştür. Tek eşikli kurulumda plan, göstergeler
sınırın etrafında gezinirken sürekli gidip gelmektedir.

### G. Kuralların Birim Testleri

Karar motoru (`rules.py`) bilinçli olarak hiçbir giriş/çıkış işlemi içermez;
Kafka'dan, ClickHouse'tan ve TraCI'den habersizdir. Bu sayede kurallar simülasyon
kurmadan test edilebilmektedir. 16 birim testi yazılmıştır ve bunlar SUMO, Kafka
veya ClickHouse olmadan çalışır.

Testlerin gerçekten bir şey ölçtüğünü doğrulamak için mutasyon testi
uygulanmıştır: her kural tek tek bozulmuş ve ilgili testin kırmızıya döndüğü
görülmüştür. Bu denemede bir testin zayıf olduğu ortaya çıkmıştır — "`medium`
seviyesi plan değiştirmez" testi, kural bozulduğunda yine de geçiyordu. Test,
yüksek ve orta yoğunluklu pencereleri dönüşümlü verecek biçimde yeniden
yazılmıştır. Beş temel kuralın tamamı artık bozulduğunda kanıtlanabilir biçimde
başarısız olmaktadır.

## VI. DENEYSEL TASARIM

### A. Koşu Kümesi

Deneyler, aynı yol ağı ve aynı trafik talebi altında iki kontrol yaklaşımıyla
yürütülmüştür: sabit zamanlı kontrol ve önerilen eşik tabanlı adaptif kontrol.

- **Senaryolar:** `normal`, `surge`, `lane_drop` (3)
- **Modlar:** `fixed`, `adaptive` (2)
- **Tohumlar:** 101, 102, 103 (3)
- **Toplam:** 18 koşu

Kalibrasyonda kullanılan tohumlar (1 ve 2) ile değerlendirmede kullanılan
tohumlar bilinçli olarak ayrıktır. Eşikler yalnızca kalibrasyon tohumlarıyla
ayarlanmış, ardından dondurulmuş ve final serisinde hiç değiştirilmemiştir.
Böylece değerlendirme, eşiklerin ayarlandığı veriden bağımsız koşular üzerinde
yapılmıştır.

### B. Karşılaştırmanın Adil Olması

Ders dokümanının istediği biçimde [1], iki yaklaşımda rota dosyaları, simülasyon
süresi ve başlangıç koşulları aynı tutulmuştur. `fixed` modda karar servisi komut
üretmez ve TraCI köprüsü komut dinlemez; aradaki tek fark budur. Aynı tohumla
çalıştırılan iki `fixed` koşunun birebir aynı sonucu verdiği ayrıca
doğrulanmıştır (bkz. VIII-C).

### C. Otomasyon

18 koşu elle değil, tek komutla çalışan bir otomasyon script'iyle alınmıştır.
Script koşu başına şunları yapar: Kafka topic'lerini sıfırlar, Spark'ı başlatıp
hazır sinyalini bekler, SUMO'yu koşturur, Spark'ın temiz kapanmasını bekler ve
koşunun sağlık göstergelerini kaydeder. Geçerli koşular bir manifest dosyasına
yazılır; analiz yalnızca manifest'teki koşuları işler, böylece elle alınmış
deneme koşuları sonuçlara karışmaz.

Script, uçtan uca gecikmenin p90 değeri 30 saniyeyi aşan koşuları şüpheli olarak
işaretler. Final serisinde hiçbir koşu işaretlenmemiştir.

### D. Ölçülen Metrikler

**TABLO IX.** ÖLÇÜLEN METRİKLER

| Boyut | Metrikler |
| --- | --- |
| Trafik | Bekleme süresi, kuyruk uzunluğu, seyahat süresi, throughput, ortalama hız, duruş sayısı |
| Sistem | Uçtan uca gecikme, işlenen kayıt/saniye, veri akışının sürekliliği |
| Karşılaştırma | Sabit zamanlı ve adaptif kontrol arasındaki yüzde değişim |

Veri akışının sürekliliği iki göstergeyle izlenmiştir: **pencere tamlık oranı**
(alınan pencere sayısı / beklenen 270 pencere) ve **maksimum akış boşluğu** (aynı
koşu içinde ardışık işleme damgaları arasındaki en büyük fark).

## VII. BULGULAR

### A. Koşuların Sağlığı

18 koşunun tamamı temiz tamamlanmıştır. Toplam koşu süresi 85 dakikadır.

- **Pencere tamlığı:** 18 koşunun tamamında 270/270 (%100).
- **Komut kaybı:** Üretilen 92 kararın 92'si uygulanmıştır; düşen komut yoktur.
- **Şüpheli koşu:** Yoktur.
- **İşleme hızı:** 94.1 – 116.5 kayıt/saniye.
- **Maksimum akış boşluğu:** 3728 – 13548 ms.

### B. Trafik Metrikleri

Tablo X, üç tohumun ortalaması üzerinden sabit zamanlı ve adaptif kontrolü
karşılaştırmaktadır.

**TABLO X.** SENARYO BAZINDA KARŞILAŞTIRMA (ÜÇ TOHUMUN ORTALAMASI)

| Metrik | `normal` fixed → adaptive | `surge` fixed → adaptive | `lane_drop` fixed → adaptive |
| --- | --- | --- | --- |
| Bekleme süresi (sn) | 17.65 → 17.65 (%0) | 55.76 → 42.38 (**−%24.0**) | 62.44 → 47.40 (**−%24.1**) |
| Kuyruk uzunluğu (araç) | 3.47 → 3.47 (%0) | 18.40 → 13.45 (−%26.9) | 17.75 → 12.43 (−%30.0) |
| Seyahat süresi (sn) | 107.48 → 107.48 (%0) | 166.20 → 151.46 (−%8.9) | 188.26 → 178.21 (−%5.3) |
| Throughput (araç/sa) | 2165 → 2165 (%0) | 3329 → 3408 (+%2.4) | 2452 → 2720 (+%10.9) |
| Ortalama hız (m/sn) | 8.74 → 8.74 (%0) | 6.07 → 6.75 (+%11.4) | 5.29 → 5.95 (+%12.5) |
| Duruş sayısı (adet/araç) | 1.06 → 1.06 (%0) | 3.07 → 2.83 (−%8.0) | 3.58 → 3.75 (+%4.8) |

![Yüzde değişim](../experiments/outputs/analysis/karsilastirma.png)

**Şekil 5.** Sabit zamanlı ve adaptif kontrol arasındaki yüzde değişim.

![Kuyruk zaman serisi](../experiments/outputs/analysis/kuyruk_zaman_serisi.png)

**Şekil 6.** Kuyruk uzunluğunun zaman içindeki seyri, senaryo ve mod bazında.

### C. Tohumlar Arası Tutarlılık

İyileşmenin tek bir tohuma özgü olmadığını göstermek için bekleme süresindeki
değişim tohum bazında da verilmiştir.

**TABLO XI.** BEKLEME SÜRESİNDEKİ DEĞİŞİMİN TOHUM BAZINDA DAĞILIMI

| Senaryo | Tohum 101 | Tohum 102 | Tohum 103 |
| --- | --- | --- | --- |
| `surge` | −%23.1 | −%29.8 | −%20.5 |
| `lane_drop` | −%23.0 | −%24.2 | −%25.1 |

`lane_drop` senaryosunda üç tohumun üçü de dar bir bantta (−%23.0 … −%25.1)
kalmıştır. `surge` senaryosunda yayılım daha geniştir (−%20.5 … −%29.8); bunun
nedeni VIII-C'de tartışılmaktadır.

### D. Tamamlanamayan Araçlar

En belirgin fark, değerlendirme ufkunu tamamlayamayan araç sayısındadır.

**TABLO XII.** UFKU TAMAMLAYAMAYAN ARAÇ SAYISI

| Senaryo | Mod | Tohum 101 | Tohum 102 | Tohum 103 |
| --- | --- | --- | --- | --- |
| `normal` | fixed / adaptive | 0 / 0 | 0 / 0 | 0 / 0 |
| `surge` | fixed / adaptive | 32 / 15 | 9 / 0 | 39 / 6 |
| `lane_drop` | fixed / adaptive | 75 / 0 | 99 / 38 | 95 / 30 |

`lane_drop` senaryosunda sabit zamanlı kontrol her üç tohumda da 75–99 aracı
ufkun sonunda ağda bırakmıştır. Adaptif kontrol bu sayıyı bir tohumda sıfıra,
diğer ikisinde 30 ve 38'e indirmiştir. Bu, adaptif kontrolün yalnızca kuyruğu
kısaltmakla kalmayıp tıkanmayı önemli ölçüde çözdüğünü göstermektedir.

### E. Plan Değişikliği Sayıları

**TABLO XIII.** ÜRETİLEN VE UYGULANAN KOMUT SAYILARI (ADAPTIVE MOD)

| Senaryo | Tohum 101 | Tohum 102 | Tohum 103 | Toplam |
| --- | --- | --- | --- | --- |
| `normal` | 0 | 0 | 0 | 0 |
| `surge` | 15 | 12 | 15 | 42 |
| `lane_drop` | 14 | 19 | 17 | 50 |

900 saniyelik bir koşuda kavşak başına ortalama 4–6 plan değişikliği
düşmektedir. Minimum plan tutma süresi 90 saniye olduğundan, üç kavşak için
teorik üst sınır koşu başına 30 değişikliktir; ölçülen değerler bu sınırın
yarısının altındadır.

### F. Sistem Gecikmesi

Uçtan uca gecikme, bir komutun uygulandığı an ile o komutu doğuran pencerenin
en geç kaynak okuması arasındaki farktır. 92 komut üzerinden ölçülen değerler:

**TABLO XIV.** GECİKME BÜTÇESİ (92 KOMUTUN ORTANCASI)

| Aşama | Ortanca | Payı |
| --- | --- | --- |
| Kaynak okuma → karar | 3845 ms | %90.5 |
| Karar → uygulama | 312 ms | %7.3 |
| **Uçtan uca** | **4248 ms** | %100 |

Dağılım: p90 4753 ms, en kötü 6502 ms.

Bu dağılımın en önemli sonucu, gecikmenin neredeyse tamamının analiz tarafından
gelmesidir. Kararın Kafka üzerinden TraCI'ye ulaşıp uygulanması yalnızca 312 ms
sürmektedir. Bu beklenen bir sonuçtur: 10 saniyelik bir pencere ancak kapandıktan
ve 5 saniyelik watermark dolduktan sonra işlenebilir; yani yapısal bir alt sınır
vardır. Gecikmeyi düşürmeyi hedefleyen bir çalışma pencere süresini ve
watermark'ı ele almalıdır — komut iletim yolunu hızlandırmanın kazancı sınırlıdır.

Spark tarafındaki pencere işleme süresi koşu bazında 3871 – 5578 ms bandında
kalmıştır.

## VIII. TARTIŞMA VE SINIRLAMALAR

### A. Normal Senaryoda Hiç Müdahale Olmaması

`normal` senaryosunun hiçbir koşusunda eşik aşılmamış, dolayısıyla hiç karar
üretilmemiştir. Adaptif mod temel planla çalışmış ve sonuç sabit zamanlı
kontrolle **birebir aynı** çıkmıştır (Tablo X'de tüm satırlar %0).

Bu bir başarısızlık değildir; aksine istenen davranıştır. Sistem, yük olmadığında
müdahale etmemektedir. Bu koşular bir kontrol grubu işlevi görmektedir: adaptif
kontrolün yüklü senaryolardaki kazancının, kontrol mekanizmasının kendisinden
kaynaklanan bir yan etki değil, gerçekten yoğunluğa verilen bir yanıt olduğunu
göstermektedir.

Yine de bu sonuç dürüstçe raporlanmalıdır: çalışma "üç senaryonun üçünde de
iyileşme sağlandı" iddiasında bulunamaz. İyileşme iki yüklü senaryoda
ölçülmüştür.

### B. Eşiklerin Pratikte Tek Metrikle Tetiklenmesi

Eşik kümesi üç göstergeye dayanmaktadır, ancak ölçümler pratikte yalnızca
birinin belirleyici olduğunu göstermiştir. Pencere düzeyinde ölçülen ortalama
bekleme süresi 6–9 saniye, ortalama şerit doluluğu %16–22 bandında kalmıştır;
buna karşılık `high_enter` eşikleri 25 saniye ve %55'tir. Yani bu iki gösterge
hiçbir zaman eşiği aşmamış, seviye yükselmeleri **tamamen kuyruk uzunluğu**
tarafından tetiklenmiştir.

Bunun iki okuması vardır. Birincisi, `enter_rule: any` kuralı sayesinde sistem
yanlış davranmamıştır — kuyruk uzunluğu bu ağda tıkanmanın geçerli bir
göstergesidir. İkincisi, üç metrikli tasarımın bu ağ ve bu talep seviyeleri için
fazladan karmaşıklık taşıdığıdır. Bekleme ve doluluk eşikleri ya daha düşük
seçilmeli ya da bu koşullar için tek metrikli bir kural yeterli sayılmalıdır.
Mevcut çalışmada eşikler kalibrasyon sonrası donduruldu ve final serisinde
değiştirilmedi; bu gözlem sonradan yapılmış olduğu için eşikler yeniden
ayarlanmamıştır.

Ayrıca kavşak toplam kuyruk ortalaması `SUM(halting_count) / 10` biçiminde
hesaplanmaktadır. Pencere tamlığı %100 olduğu için bu formül doğru
çalışmaktadır; ancak formülün pencere içindeki örnek sayısına değil sabit bir
bölene dayanması, eksik pencerelerin olduğu bir ortamda yanıltıcı olurdu.

### C. Adaptif Koşuların Birebir Tekrarlanmaması

Sabit zamanlı koşular birebir tekrar üretilebilmektedir: aynı tohumla
çalıştırılan iki `fixed` koşuda tamamlanan araç sayısı, bekleme ve seyahat
süreleri virgülden sonraki ikinci haneye kadar aynı çıkmıştır. Bu beklenen
davranıştır, çünkü `fixed` modda kontrol döngüsü devrede değildir ve sonuç
yalnızca tohuma bağlıdır.

Adaptif koşular ise **birebir değil, yaklaşık** tekrarlanmaktadır. Bağımsız bir
doğrulama koşusunda aynı yapılandırmayla bekleme süresindeki iyileşme −%21.3
ölçülmüş, önceki ölçümde −%23.4 bulunmuştu; plan değişimi sayısı 16'ya karşı
17'ydi.

Bunun nedeni yapısaldır, bir hata değildir: adaptif sonuç, komutun SUMO'ya **ne
zaman** ulaştığına bağlıdır; bu da Kafka ve Spark gecikmesine, o da makinenin o
anki yüküne bağlıdır. Dolayısıyla tek bir adaptif koşunun sayısı kesin bir değer
gibi sunulamaz. Üç tohumun ortalaması tam olarak bu nedenle alınmıştır ve
Tablo XI'de tohum bazında dağılım ayrıca verilmiştir. `surge` senaryosundaki
daha geniş yayılım (−%20.5 … −%29.8) da bu mekanizmayla açıklanmaktadır.

### D. Simülasyon Hızının Gecikme Üzerindeki Etkisi

Koşular `speed_factor = 4.0` ile alınmıştır; 1 gerçek saniye 4 simülasyon
saniyesine karşılık gelir. 4248 ms'lik gerçek gecikme, simülasyon saatinde
yaklaşık 17 saniyeye denk düşmektedir. Yani adaptif kontrol, bu deneylerde
gerçek zamanlı bir kavşakta olacağından dört kat daha "geç" davranmıştır ve buna
rağmen sabit zamanlı kontrolden belirgin biçimde iyi sonuç vermiştir.

Gerçek zamanlı çalışan bir kurulumda aynı altyapı yine 4248 ms civarında bir
gecikmeyle davranacak, ancak bu süre simülasyon saatinin dörtte birine denk
geleceği için etkisi azalacaktır. Bu, sonuçların gerçek bir dağıtımda daha iyi
olabileceğini düşündürmektedir; ancak bu iddia ölçülmemiştir ve doğrulanması
ayrı bir çalışma gerektirir.

### E. Diğer Sınırlamalar

- **Gerçek sayım verisi kullanılmamıştır.** Talep sentetiktir; mutlak değerler
  gerçek koridorun trafiğini temsil etmez. Karşılaştırma göreli olduğu için bu
  sonuçların geçerliliğini etkilemez, ancak mutlak sayılar bu çekinceyle
  okunmalıdır.
- **Tek bir koridor ve tek bir talep profili denenmiştir.** Eşiklerin başka bir
  ağa taşındığında yeniden kalibrasyon gerektireceği beklenmelidir.
- **Üç plan sabittir.** Sistem mevcut planlar arasından seçim yapar; yeni bir
  plan üretmez veya yeşil sürelerini sürekli olarak ayarlamaz.
- **Duruş sayısı `lane_drop` senaryosunda artmıştır** (3.58 → 3.75, +%4.8).
  Adaptif kontrol daha fazla aracı ağdan geçirdiği için araç başına duruş
  sayısının artması makuldür; yine de bu, iyileşmenin her metrikte geçerli
  olmadığını gösteren bir bulgudur.

## IX. SONUÇ

Bu çalışmada, gerçek bir kentsel koridorda üç bağlantılı sinyalize kavşağın
trafiğini gerçek zamanlı veri akışı üzerinden izleyen ve sinyal planlarını eşik
tabanlı olarak uyarlayan bir prototip geliştirilmiştir. Sistem servis tabanlı
olarak kurulmuş, analiz ve kontrol katmanları ayrı tutulmuş ve tüm bileşenler tek
bir Docker Compose komutuyla ayağa kalkacak biçimde paketlenmiştir.

18 koşuluk deney serisinde adaptif kontrol, ani talep artışı senaryosunda
ortalama bekleme süresini %24.0, şerit kapasitesi kaybı senaryosunda %24.1
azaltmıştır. Şerit kaybı senaryosunda ufku tamamlayamayan araç sayısı
75/99/95'ten 0/38/30'a inmiştir. Normal trafik senaryosunda hiçbir eşik
aşılmamış ve sistem müdahale etmemiştir. Uçtan uca gecikmenin ortancası 4248 ms
ölçülmüş; bu sürenin %90.5'inin analiz penceresinden, yalnızca %7.3'ünün komut
iletimi ve uygulanmasından kaynaklandığı belirlenmiştir. Hysteresis'in plan
salınımını %70.7 azalttığı ayrıca ölçülmüştür.

Çalışmanın en belirgin açık noktası, üç metrikli eşik kümesinin pratikte yalnızca
kuyruk uzunluğuyla tetiklenmesidir. Gelecek bir çalışmada bekleme süresi ve
doluluk eşikleri bu ağın ölçülen değer aralıklarına göre yeniden ayarlanabilir;
pencere süresi ve watermark küçültülerek gecikmenin yapısal alt sınırı
düşürülebilir; ve sistem farklı bir koridorda denenerek eşiklerin taşınabilirliği
sınanabilir.

## KAYNAKLAR

[1] Kocaeli Üniversitesi Teknoloji Fakültesi Bilişim Sistemleri Mühendisliği
Bölümü, "Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol
Sistemi," Yazılım Geliştirme Laboratuvarı I dersi 2. proje dosyası, 2026.

[2] OpenStreetMap contributors, "OpenStreetMap." [Çevrimiçi]. Erişim adresi:
https://www.openstreetmap.org

[3] Eclipse Foundation, "Eclipse SUMO — Simulation of Urban MObility,"
sürüm 1.20.0. [Çevrimiçi]. Erişim adresi: https://sumo.dlr.de/docs/

[4] Eclipse Foundation, "TraCI — Traffic Control Interface." [Çevrimiçi].
Erişim adresi: https://sumo.dlr.de/docs/TraCI.html

[5] Apache Software Foundation, "Apache Kafka," sürüm 3.7.1. [Çevrimiçi].
Erişim adresi: https://kafka.apache.org/documentation/

[6] Apache Software Foundation, "Structured Streaming Programming Guide,"
Apache Spark 3.5.1. [Çevrimiçi]. Erişim adresi:
https://spark.apache.org/docs/3.5.1/structured-streaming-programming-guide.html

[7] ClickHouse Inc., "ClickHouse Documentation," sürüm 24.8. [Çevrimiçi].
Erişim adresi: https://clickhouse.com/docs

[8] Grafana Labs, "Grafana Documentation," sürüm 11.2.0. [Çevrimiçi].
Erişim adresi: https://grafana.com/docs/grafana/latest/

[9] Docker Inc., "Docker Compose." [Çevrimiçi]. Erişim adresi:
https://docs.docker.com/compose/
