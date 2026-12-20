# Sistem Mimarisi

Servis tabanlı mimarinin bileşenleri ve aralarındaki veri yolları. Kesikli
kutular Docker Compose servis sınırlarını gösterir; her kutu ayrı bir
konteynerdir.

Tasarımın merkezindeki kural: **analiz ve kontrol katmanları ayrıdır.** Spark
yalnızca gösterge üretir, sinyal planına dokunmaz. Plan değişikliği kararını
ayrı bir karar servisi verir ve uygulamayı TraCI köprüsü yapar.

```mermaid
flowchart TB
    OSM["OpenStreetMap<br/>Çorlu — Bülent Ecevit Bulvarı"]

    subgraph SIM["SUMO konteyneri — compose profili: sim"]
        SUMO["SUMO 1.20.0<br/>mikroskobik simülasyon<br/>J1 · J2 · J3"]
        BRIDGE["traci_bridge.py<br/>TraCI döngüsü"]
    end

    subgraph KAFKA["Kafka 3.7.1 — KRaft, Zookeeper yok"]
        T1[["traffic.raw"]]
        T2[["traffic.metrics"]]
        T3[["signal.commands"]]
    end

    subgraph SPARKC["Spark konteyneri"]
        SPARK["streaming_job.py<br/>Structured Streaming<br/>10 sn pencere · 5 sn watermark"]
    end

    subgraph DEC["Karar servisi konteyneri"]
        MAIN["main.py<br/>Kafka tüketici ve üretici"]
        RULES["rules.py<br/>eşik · hysteresis · plan seçimi<br/>saf mantık, G/Ç yok"]
    end

    subgraph STORE["Saklama ve görselleştirme"]
        CH[("ClickHouse 24.8<br/>traffic_db<br/>4 MergeTree tablosu")]
        GRAF["Grafana 11.2.0<br/>12 panel"]
    end

    OSM -. "netconvert<br/>bir kez, kurulumda" .-> SUMO

    SUMO -->|"şerit okuma<br/>her simülasyon saniyesi"| BRIDGE
    BRIDGE -->|"JSON kayıt"| T1
    T1 --> SPARK
    SPARK -->|"pencere göstergeleri"| T2
    SPARK -->|"junction_metrics<br/>spark_system_metrics"| CH
    T2 --> MAIN
    MAIN <--> RULES
    MAIN -->|"plan komutu"| T3
    MAIN -->|"signal_decisions"| CH
    T3 --> BRIDGE
    BRIDGE -->|"setProgram<br/>TraCI geri besleme"| SUMO
    BRIDGE -->|"system_latency"| CH
    CH --> GRAF

    classDef kaynak fill:#e8f0fe,stroke:#4285f4,color:#111
    classDef simulasyon fill:#e6f4ea,stroke:#34a853,color:#111
    classDef akis fill:#fef7e0,stroke:#fbbc04,color:#111
    classDef karar fill:#fce8e6,stroke:#ea4335,color:#111
    classDef depo fill:#f3e8fd,stroke:#a142f4,color:#111

    class OSM kaynak
    class SUMO,BRIDGE simulasyon
    class T1,T2,T3,SPARK akis
    class MAIN,RULES karar
    class CH,GRAF depo
```

## Kapalı döngü

Şemadaki ok zinciri bir çevrim oluşturur:

```
SUMO → traci_bridge → traffic.raw → Spark → traffic.metrics
     → karar servisi → signal.commands → traci_bridge → SUMO
```

Döngünün gerçekten kapandığının kanıtı veride görülebilir: uygulanan bir plan,
sonraki pencerelerin `junction_metrics` kayıtlarında `active_plan` alanı olarak
geri döner.

## Bileşen sorumlulukları

| Bileşen | Sorumluluk | Sorumlu olmadığı şey |
| --- | --- | --- |
| `traci_bridge.py` | Şerit verisi okumak, komutları SUMO'ya uygulamak | Karar vermek |
| `streaming_job.py` | Pencere göstergelerini hesaplamak | Plan değiştirmek |
| `rules.py` | Eşik ve hysteresis mantığı | Kafka, ClickHouse, TraCI bilmek |
| `main.py` | Kuralları akışa bağlamak, kararı yayımlamak | Eşik değeri barındırmak |

Eşik değerlerinin hiçbiri koda gömülü değildir; tamamı `config.yaml`
dosyasından okunur. Servisler arası alan adları ve formüller `CONTRACT.md`
dosyasında dondurulmuştur.

## Servis adresleri

| Servis | Konteyner içi | Host üzerinden |
| --- | --- | --- |
| Kafka | `kafka:9092` | `localhost:29092` |
| ClickHouse | `clickhouse:8123` | `localhost:8123` |
| Grafana | — | `localhost:3000` |

Çift dinleyici yapılandırması, aynı Kafka kümesine hem konteynerlerden hem de
host üzerindeki deney script'inden erişilebilmesi için gereklidir.

## Rapor için sadeleştirilmiş görünüm

Yukarıdaki şema konteyner sınırlarını ve tablo adlarını da taşıdığı için
dikey olarak uzundur. Raporun iki sütunlu düzenine sığması gereken yerlerde
aşağıdaki yatay boru hattı görünümü kullanılır. İkisi aynı sistemi anlatır;
fark yalnızca ayrıntı düzeyindedir.

```mermaid
flowchart LR
    subgraph SIM["SUMO konteyneri"]
        direction TB
        SUMO["SUMO 1.20.0<br/>J1 · J2 · J3"]
        BRIDGE["traci_bridge.py"]
        SUMO -- "şerit okuma<br/>1 Hz" --> BRIDGE
        BRIDGE -- "setProgram" --> SUMO
    end

    T1[["traffic.raw"]]
    SPARK["streaming_job.py<br/>10 sn pencere<br/>5 sn watermark"]
    T2[["traffic.metrics"]]
    DEC["rules.py + main.py<br/>eşik · hysteresis"]
    T3[["signal.commands"]]
    CH[("ClickHouse<br/>4 tablo")]
    GRAF["Grafana<br/>12 panel"]

    BRIDGE --> T1 --> SPARK --> T2 --> DEC --> T3
    T3 -- "plan komutu" --> BRIDGE
    SPARK --> CH
    DEC --> CH
    BRIDGE --> CH
    CH --> GRAF

    classDef s fill:#e6f4ea,stroke:#34a853,color:#111
    classDef k fill:#fef7e0,stroke:#fbbc04,color:#111
    classDef d fill:#fce8e6,stroke:#ea4335,color:#111
    classDef p fill:#f3e8fd,stroke:#a142f4,color:#111
    class SUMO,BRIDGE s
    class T1,T2,T3,SPARK k
    class DEC d
    class CH,GRAF p
```
