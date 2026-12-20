# Veri Akışı ve Zamanlama

Bir pencerenin yaşam döngüsü: şerit okumasından sinyal planının
değişmesine kadar. Sayılar 19 Aralık 2026 tarihli 18 koşuluk final
serisinden, 92 uygulanan komutun medyan değerleridir.

## Komut üreten bir pencerenin akışı

```mermaid
sequenceDiagram
    autonumber
    participant S as SUMO
    participant B as traci_bridge.py
    participant R as Kafka · traffic.raw
    participant K as Spark
    participant M as Kafka · traffic.metrics
    participant D as Karar servisi
    participant C as Kafka · signal.commands

    loop Her simülasyon saniyesi — 1 Hz
        S->>B: getLastStepHaltingNumber<br/>getWaitingTime<br/>getLastStepOccupancy
        B->>R: şerit başına 1 JSON kayıt
    end

    Note over R,K: 10 sn'lik pencere kapanır<br/>+ 5 sn watermark beklenir

    R->>K: pencere kayıtları
    K->>K: kavşak bazında toplama<br/>kuyruk · bekleme · doluluk · hız
    K->>M: junction_metrics kaydı

    M->>D: pencere göstergeleri
    D->>D: seviye hesabı — hysteresis'li<br/>ardışık pencere sayacı<br/>minimum plan tutma kontrolü

    Note over D: Ortanca 3845 ms<br/>kaynak okumadan karara

    D->>C: plan komutu
    C->>B: komut
    B->>S: setProgram

    Note over D,S: Ortanca 312 ms<br/>karardan uygulamaya

    Note over S,C: Uçtan uca ortanca 4248 ms<br/>p90 4753 ms · en kötü 6502 ms
```

## Gecikme bütçesi

`system_latency` tablosundaki 92 komut üzerinden:

| Aşama | Ortanca | Payı |
| --- | --- | --- |
| Kaynak okuma → karar (`decided_wall_ms - source_max_wall_ms`) | 3845 ms | %90.5 |
| Karar → uygulama (`applied_wall_ms - decided_wall_ms`) | 312 ms | %7.3 |
| **Uçtan uca** (`e2e_latency_ms`) | **4248 ms** | %100 |

Dağılım: p90 4753 ms, en kötü 6502 ms.

**Okuma:** Gecikmenin neredeyse tamamı analiz tarafında. Kontrol yolu —
kararın Kafka üzerinden TraCI'ye ulaşıp `setProgram` ile uygulanması — yalnızca
312 ms. Bu beklenen bir sonuçtur: 10 saniyelik pencere ancak kapandıktan ve
5 saniyelik watermark dolduktan sonra işlenebilir, yani yapısal bir alt sınır
vardır. Gecikmeyi düşürmek isteyen bir çalışma pencere süresini ve watermark'ı
hedeflemelidir; komut iletim yolunu hızlandırmanın kazancı sınırlıdır.

**Simülasyon hızı uyarısı:** Koşular `speed_factor = 4.0` ile alınmıştır, yani
1 gerçek saniye 4 simülasyon saniyesine karşılık gelir. 4248 ms'lik gerçek
gecikme, simülasyon saatinde yaklaşık 17 saniyeye denk düşer. Gerçek zamanlı
çalışan bir kavşakta aynı altyapı 4248 ms'lik bir gecikmeyle davranır ve
simülasyon saati cinsinden etkisi dörtte birine iner.

## Zamanlama parametreleri

| Parametre | Değer | Kaynak |
| --- | --- | --- |
| Pencere süresi | 10 sn (simülasyon) | `spark.window_duration_s` |
| Watermark gecikmesi | 5 sn | `spark.watermark_delay_s` |
| Tetikleme aralığı | 1 gerçek sn | `spark.trigger_interval_s` |
| Simülasyon hız çarpanı | 4.0 | `project.speed_factor` |
| Okuma frekansı | 1 Hz (simülasyon) | CONTRACT §4 |
| Değerlendirme ufku | 900 sn | `project.simulation_duration_s` |
| Talep bitişi | 720 sn | `project.demand_end_s` |
| Boşaltma payı | 20 sn | `project.flush_extra_s` |

Beklenen pencere sayısı: 900 sn ÷ 10 sn × 3 kavşak = **270**. Final serisinin
18 koşusunun tamamında 270/270 pencere alınmıştır.

## Koşu başlatma sırası

Pencerelerin kaybolmaması başlatma sırasına bağlıdır:

```mermaid
flowchart TD
    A["Kafka topic'leri sıfırlanır<br/>traffic.raw · traffic.metrics · signal.commands"]
    B["Spark başlatılır"]
    C{"spark_system_metrics'e<br/>batch_id = -1 yazıldı mı?"}
    D["SUMO başlatılır"]
    E["Koşu: 920 sn simülasyon<br/>değerlendirme ufku 900 sn"]
    F["SUMO biter"]
    G["Spark'ın temiz kapanması beklenir"]
    H["Koşu manifest'e yazılır"]

    A --> B --> C
    C -- hayır --> C
    C -- evet --> D --> E --> F --> G --> H
```

`batch_id = -1` kaydı Spark'ın Kafka'yı dinlemeye hazır olduğunu bildirir.
Bu bekleme olmadan simülasyonun ilk saniyeleri Spark dinlemeye başlamadan
akar ve o pencereler kalıcı olarak kaybolur. Topic sıfırlama ise koşular
arası veri sızmasını engeller; `startingOffsets = earliest` kullanıldığı için
önceki koşunun kayıtları aksi halde yeni koşunun ilk batch'ine karışırdı.
