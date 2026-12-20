# Karar Mekanizması

Eşik mantığının durum makinesi. Kurallar `CONTRACT.md` §4'te, sayılar
`config.yaml` içinde tanımlıdır; `decision_service/rules.py` bu şemanın
birebir uygulamasıdır.

## Yoğunluk seviyeleri ve hysteresis

Seviye geçişleri asimetriktir. **Yükselmek için üç göstergeden biri yeter
(`enter_rule: any`), düşmek için üçünün birden rahatlaması gerekir
(`exit_rule: all`).** Giriş ve çıkış eşikleri ayrıca farklı değerlerdedir.
Bu iki asimetri birlikte hysteresis'i oluşturur ve göstergeler sınırın
etrafında gezinirken seviyenin sürekli gidip gelmesini engeller.

```mermaid
stateDiagram-v2
    [*] --> low

    low --> high: herhangi bir gösterge<br/>high_enter üstünde
    low --> medium: herhangi bir gösterge<br/>medium_enter üstünde

    medium --> high: herhangi bir gösterge<br/>high_enter üstünde
    medium --> low: üç gösterge de<br/>medium_exit altında

    high --> medium: üç gösterge de high_exit altında<br/>ama medium_exit altında değil
    high --> low: üç gösterge de<br/>medium_exit altında

    note right of medium
        İzleme bölgesi.
        Plan DEĞİŞTİRMEZ,
        yalnızca dashboard'da görünür.
    end note
```

### Eşik değerleri

| Bant | Kuyruk (araç) | Bekleme (sn) | Doluluk (%) |
| --- | --- | --- | --- |
| `high_enter` | 12.0 | 25.0 | 55.0 |
| `high_exit` | 8.0 | 15.0 | 40.0 |
| `medium_enter` | 6.0 | 12.0 | 30.0 |
| `medium_exit` | 3.0 | 6.0 | 18.0 |

Giriş ve çıkış eşikleri arasındaki boşluk hysteresis bandıdır: `high`'a
girmek için kuyruğun 12'ye ulaşması, çıkmak için 8'in altına inmesi gerekir.

## Plan geçişleri

Seviye tek başına plan değiştirmez. Her geçiş iki ek şarta bağlıdır:
**ardışık pencere sayısı** (3) ve **minimum plan tutma süresi** (90 simülasyon
saniyesi, yaklaşık 1-2 sinyal çevrimi).

```mermaid
stateDiagram-v2
    [*] --> fixed

    fixed --> plan_1: high 3 ardışık pencere<br/>VE tutma süresi doldu<br/>VE ana yol kuyruğu baskın
    fixed --> plan_2: high 3 ardışık pencere<br/>VE tutma süresi doldu<br/>VE yan yol kuyruğu baskın

    plan_1 --> plan_2: karşı kol 3 ardışık pencere<br/>1.25 kat VE 2.0 taban üstünde<br/>VE tutma süresi doldu
    plan_2 --> plan_1: karşı kol 3 ardışık pencere<br/>1.25 kat VE 2.0 taban üstünde<br/>VE tutma süresi doldu

    plan_1 --> fixed: high değil 3 ardışık pencere<br/>VE tutma süresi doldu
    plan_2 --> fixed: high değil 3 ardışık pencere<br/>VE tutma süresi doldu
```

### Planların rolleri

| Plan | Rol |
| --- | --- |
| `fixed` | Dengeli sabit zamanlı taban plan |
| `plan_1` | Ana arter yeşil süresi artırılmış plan |
| `plan_2` | Yan yol yeşil süresi artırılmış tahliye planı |

Üç planın da çevrim süresi 60 saniyedir; farklılaşan şey yeşil sürelerin
kollar arasındaki dağılımıdır. Çevrim süresinin sabit tutulması, komşu
kavşakların koordinasyonunun plan değişiminde bozulmamasını sağlar.

### Hangi kola öncelik verilir

Karar **şerit başına** kuyruk karşılaştırmasıyla verilir, toplam kuyrukla
değil:

```
main_queue_per_lane >= side_queue_per_lane  →  plan_1
aksi halde                                  →  plan_2
```

Toplam kuyruk kullanılsaydı dört şeritli ana yol, tek şeritli yan yola karşı
her zaman haksız biçimde öne çıkardı.

### plan_1 ↔ plan_2 doğrudan geçişi

Bir öncelik planı aktifken yoğunluk sürüyorsa, yanlış kola öncelik verilmiş
olabilir. Karşı kola geçmek için iki sayısal şart birden aranır:

1. Karşı kolun şerit başı kuyruğu, mevcut kolunkinin **1.25 katını** aşmalı
   (`approach_switch_margin`).
2. Karşı kolun kuyruğu **2.0 araç/şerit** tabanını da aşmalı
   (`approach_switch_min_queue_per_lane`).

İkinci şart olmasaydı, mevcut kolda 0.4 araç varken karşıda 0.6 araç olması
1.25 katı sağlar ve plan boş yere değişirdi. Oran küçük sayılarda yanıltıcıdır;
taban bunu engeller.

## Hysteresis'in ölçülen etkisi

Aşama 4 kalibrasyonunda hysteresis açık ve kapalı iki koşu karşılaştırılmıştır:

| Yapılandırma | Plan değişimi sayısı |
| --- | --- |
| Hysteresis kapalı (tek eşik) | 58 |
| Hysteresis açık (giriş/çıkış ayrı) | 17 |

Salınımda **%70.7 azalma**. Tek eşikli kurulumda plan, göstergeler sınırın
etrafında gezinirken sürekli gidip geliyordu; bu trafiği düzeltmez, bozar.
