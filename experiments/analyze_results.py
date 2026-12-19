"""Final deney sonuçlarını tablo ve grafiklere çeviren analiz (CONTRACT.md §4, §8).

Yalnızca `run_manifest.json` içindeki koşular işlenir; elle alınmış deneme
koşuları, kalibrasyon koşuları veya demo verisi sonuçlara karışmaz.

Kaynaklar ve neden ayrı ayrı kullanıldıkları:
  * `tripinfo.xml` — araç başına sonuç (bekleme, seyahat, duruş sayısı,
    tamamlanan araç). Trafik performansının asıl ölçüsü burada.
  * `junction_metrics` — kavşak başına pencere göstergeleri (kuyruk,
    ortalama hız). Akış içindeki davranışı gösterir.
  * `signal_decisions` ve `system_latency` — üretilen ve UYGULANAN plan
    değişikliği. İkisi farklı olabilir: simülasyonun son saniyelerinde
    üretilen bir karar TraCI'ye yetişemez, bu yüzden ayrı sayılırlar.
  * `spark_system_metrics` — akış sağlığı.

Çıktılar `experiments/outputs/analysis/` klasörüne yazılır.

Kullanım:
    python experiments/analyze_results.py
"""

import argparse
import json
import xml.etree.ElementTree as ET
from pathlib import Path

import clickhouse_connect
import matplotlib
import pandas as pd
import yaml

matplotlib.use("Agg")  # başsız ortamda çalışsın
import matplotlib.pyplot as plt  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = PROJECT_ROOT / "experiments" / "outputs" / "analysis"

# Metrik adı -> (sütun, birim, iyileşme yönü). Yön, yüzde değişimin
# "iyi" mi "kötü" mü olduğunu belirlemek için: throughput ve hız artınca
# iyi, diğerleri azalınca iyi.
METRICS = [
    ("Ortalama bekleme süresi", "bekleme_s", "sn", "dusuk"),
    ("Ortalama kuyruk uzunluğu", "kuyruk", "araç", "dusuk"),
    ("Ortalama seyahat süresi", "seyahat_s", "sn", "dusuk"),
    ("Throughput", "throughput_arac_sa", "araç/sa", "yuksek"),
    ("Ortalama hız", "hiz_mps", "m/sn", "yuksek"),
    ("Duruş sayısı", "durus_sayisi", "adet/araç", "dusuk"),
]


def sayi(deger, varsayilan=0.0) -> float:
    """ClickHouse boş kümede avg() için NaN döndürür, None değil.

    Komut üretilmeyen sabit zamanlı koşularda system_latency boş kalıyor
    ve avg() oradan NaN geliyor; doğrudan round() edilirse ValueError atar.
    """
    if deger is None:
        return varsayilan
    try:
        f = float(deger)
    except (TypeError, ValueError):
        return varsayilan
    return varsayilan if f != f else f  # NaN kendine esit degildir


def load_config(path: Path) -> dict:
    with path.open(encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def clickhouse(config: dict):
    import os
    ch = config["clickhouse"]
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
        port=int(os.environ.get("CLICKHOUSE_PORT", ch["port"])),
        database=ch["database"])


def tripinfo_metrics(path: Path, horizon_s: float) -> dict:
    """tripinfo.xml'i 900 sn ufkuna göre özetler (CONTRACT §8.2).

    arrival < 0 (hiç varmamış) veya arrival > ufuk olan araçlar
    `bitmeyen` sayılır ve tamamlanan araç ortalamalarına DAHİL EDİLMEZ;
    yoksa yarım kalmış yolculuklar ortalamayı yapay olarak iyileştirir.
    """
    bekleme = seyahat = durus = 0.0
    tamam = 0
    bitmeyen = 0
    for _, el in ET.iterparse(str(path), events=("end",)):
        if el.tag != "tripinfo":
            continue
        arrival = float(el.get("arrival", "-1"))
        if arrival < 0 or arrival > horizon_s:
            bitmeyen += 1
        else:
            tamam += 1
            bekleme += float(el.get("waitingTime", "0"))
            seyahat += float(el.get("duration", "0"))
            durus += float(el.get("waitingCount", "0"))
        el.clear()

    if tamam == 0:
        return {"tamamlanan": 0, "bitmeyen": bitmeyen, "bekleme_s": 0.0,
                "seyahat_s": 0.0, "durus_sayisi": 0.0,
                "throughput_arac_sa": 0.0}
    return {
        "tamamlanan": tamam,
        "bitmeyen": bitmeyen,
        "bekleme_s": bekleme / tamam,
        "seyahat_s": seyahat / tamam,
        "durus_sayisi": durus / tamam,
        "throughput_arac_sa": tamam * 3600.0 / horizon_s,
    }


def clickhouse_metrics(client, run_id: str, horizon_ms: int,
                       junction_count: int, window_ms: int) -> dict:
    """Kavşak göstergeleri, plan değişimi ve akış sağlığı.

    junction_metrics tekilleştirilerek okunur: foreachBatch at-least-once
    çalışır, aynı pencere iki kez yazılmış olabilir ve tekilleştirmeden
    alınan ortalama o pencereyi iki kez sayar.
    """
    pencere = client.query(
        "SELECT avg(kuyruk), avg(hiz), count(), avg(gecikme) FROM ("
        "  SELECT junction_id, window_end_sim_ms,"
        "         any(avg_queue_length) AS kuyruk,"
        "         any(avg_speed_mps) AS hiz,"
        "         any(processing_latency_ms) AS gecikme"
        "  FROM junction_metrics"
        "  WHERE run_id = %(run_id)s AND window_end_sim_ms <= %(horizon)s"
        "  GROUP BY junction_id, window_end_sim_ms)",
        parameters={"run_id": run_id, "horizon": horizon_ms},
    ).result_rows[0]

    uretilen = client.query(
        "SELECT count() FROM signal_decisions WHERE run_id = %(r)s",
        parameters={"r": run_id}).result_rows[0][0]
    uygulanan = client.query(
        "SELECT count() FROM system_latency WHERE run_id = %(r)s",
        parameters={"r": run_id}).result_rows[0][0]
    e2e = client.query(
        "SELECT avg(e2e_latency_ms) FROM system_latency WHERE run_id = %(r)s",
        parameters={"r": run_id}).result_rows[0][0]

    # Hız analizinde batch 0 dışlanır: earliest offset'ten okunduğu için
    # ilk batch önceki koşuların satırlarını da tarar ve hızı şişirir.
    hiz = client.query(
        "SELECT avg(processed_rows_per_sec) FROM spark_system_metrics "
        "WHERE run_id = %(r)s AND batch_id >= 1 AND input_rows > 0",
        parameters={"r": run_id}).result_rows[0][0]

    # Akış sürekliliği: ardışık işleme anları arasındaki en büyük boşluk.
    # lagInFrame ilk satırda 0 döndürdüğü için fark epoch damgasının
    # kendisi çıkıyordu; arrayDifference ilk elemanı 0 verir ve bu sorun
    # oluşmaz.
    bosluk = client.query(
        "SELECT arrayMax(arrayDifference(arraySort(groupArray(t)))) FROM ("
        "  SELECT DISTINCT processed_wall_ms AS t FROM junction_metrics"
        "  WHERE run_id = %(r)s)",
        parameters={"r": run_id}).result_rows[0][0]

    beklenen = junction_count * (horizon_ms // window_ms)
    alinan = int(pencere[2] or 0)
    # Sabit zamanlı koşularda hiç komut üretilmediği için e2e tanımsız;
    # 0 yazmak "gecikme sıfırmış" gibi okunur, bu yüzden boş bırakılıyor.
    e2e_ms = round(sayi(e2e)) if sayi(e2e, -1.0) >= 0 and uygulanan else None

    return {
        "kuyruk": sayi(pencere[0]),
        "hiz_mps": sayi(pencere[1]),
        "pencere": alinan,
        "tamlik_pct": round(100.0 * alinan / beklenen, 1) if beklenen else 0.0,
        "ort_isleme_ms": round(sayi(pencere[3])),
        "uretilen_karar": uretilen,
        "uygulanan_komut": uygulanan,
        "ort_e2e_ms": e2e_ms,
        "islenen_kayit_sn": round(sayi(hiz), 1),
        "maks_akis_boslugu_ms": int(sayi(bosluk)),
    }


def yuzde_degisim(fixed: float, adaptive: float) -> float:
    if not fixed:
        return 0.0
    return (adaptive - fixed) / fixed * 100.0


def karsilastirma_grafigi(ozet: pd.DataFrame, path: Path) -> None:
    """Senaryo başına metrik bazlı yüzde değişim grafiği."""
    senaryolar = list(ozet.index.get_level_values(0).unique())
    etiketler = [m[0] for m in METRICS]
    x = range(len(etiketler))
    genislik = 0.8 / max(len(senaryolar), 1)

    fig, ax = plt.subplots(figsize=(11, 5.5))
    for i, senaryo in enumerate(senaryolar):
        degerler = []
        for _, kolon, _, yon in METRICS:
            f = ozet.loc[(senaryo, "fixed"), kolon]
            a = ozet.loc[(senaryo, "adaptive"), kolon]
            degerler.append(yuzde_degisim(f, a))
        konum = [xi + i * genislik for xi in x]
        ax.bar(konum, degerler, genislik, label=senaryo)

    ax.axhline(0, color="black", linewidth=0.8)
    ax.set_xticks([xi + genislik * (len(senaryolar) - 1) / 2 for xi in x])
    ax.set_xticklabels(etiketler, rotation=20, ha="right")
    ax.set_ylabel("Sabit zamanlıya göre değişim (%)")
    ax.set_title("Adaptif kontrolün sabit zamanlı kontrole göre etkisi\n"
                 "(3 tohum ortalaması)")
    ax.legend(title="Senaryo")
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def kuyruk_grafigi(client, kosular: list, horizon_ms: int, path: Path) -> None:
    """Senaryo başına kuyruk uzunluğunun simülasyon zamanına göre seyri."""
    senaryolar = sorted({k["scenario"] for k in kosular})
    fig, axes = plt.subplots(len(senaryolar), 1, figsize=(10, 3.2 * len(senaryolar)),
                             sharex=True, squeeze=False)

    for ax, senaryo in zip(axes[:, 0], senaryolar):
        for mod, renk in (("fixed", "tab:gray"), ("adaptive", "tab:blue")):
            ids = [k["run_id"] for k in kosular
                   if k["scenario"] == senaryo and k["mode"] == mod]
            if not ids:
                continue
            # Tohumlar arasi ortalama: ayni pencere icin uc kosunun ortalamasi.
            rows = client.query(
                "SELECT window_end_sim_ms, avg(kuyruk) FROM ("
                "  SELECT run_id, junction_id, window_end_sim_ms,"
                "         any(avg_queue_length) AS kuyruk"
                "  FROM junction_metrics"
                "  WHERE run_id IN %(ids)s AND window_end_sim_ms <= %(h)s"
                "  GROUP BY run_id, junction_id, window_end_sim_ms)"
                " GROUP BY window_end_sim_ms ORDER BY window_end_sim_ms",
                parameters={"ids": ids, "h": horizon_ms}).result_rows
            if rows:
                ax.plot([r[0] / 1000.0 for r in rows], [r[1] for r in rows],
                        label=mod, color=renk, linewidth=1.6)
        ax.set_title(senaryo)
        ax.set_ylabel("Ort. kuyruk (araç)")
        ax.grid(alpha=0.3)
        ax.legend()

    axes[-1, 0].set_xlabel("Simülasyon zamanı (sn)")
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description="Final deney analizi")
    parser.add_argument("--config", default=str(PROJECT_ROOT / "config.yaml"))
    args = parser.parse_args()

    config = load_config(Path(args.config))
    manifest_path = PROJECT_ROOT / config["experiments"]["manifest_path"]
    if not manifest_path.exists():
        raise SystemExit(f"Manifest bulunamadi: {manifest_path}\n"
                         f"Once run_experiments.py calistirilmali.")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    kosular = manifest["kosular"]
    if manifest.get("duman_testi"):
        print("UYARI: manifest bir DUMAN TESTINE ait; sonuclar rapora girmez.\n")

    varsayilan_horizon_s = float(config["project"]["simulation_duration_s"])
    window_ms = int(config["spark"]["window_duration_s"]) * 1000
    junction_count = len(config["network"]["junctions"])

    client = clickhouse(config)
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    satirlar = []
    for kosu in kosular:
        run_id = kosu["run_id"]
        trip_path = (PROJECT_ROOT / "experiments" / "outputs" / run_id
                     / "tripinfo.xml")
        if not trip_path.exists():
            print(f"  ATLANDI (tripinfo yok): {run_id}")
            continue
        # Ufuk koşunun kendisinden gelir; manifest eski biçimdeyse
        # config'teki değere düşülür.
        horizon_s = float(kosu.get("horizon_s", varsayilan_horizon_s))
        horizon_ms = int(horizon_s * 1000)
        satir = {"run_id": run_id, "scenario": kosu["scenario"],
                 "mode": kosu["mode"], "seed": kosu["seed"]}
        satir.update(tripinfo_metrics(trip_path, horizon_s))
        satir.update(clickhouse_metrics(client, run_id, horizon_ms,
                                        junction_count, window_ms))
        satirlar.append(satir)
        print(f"  islendi: {run_id}")

    if not satirlar:
        raise SystemExit("Islenecek kosu bulunamadi.")

    detay = pd.DataFrame(satirlar)
    detay.to_csv(OUT_DIR / "kosu_bazinda.csv", index=False,
                 encoding="utf-8-sig", float_format="%.3f")

    sayisal = [c for c in detay.columns
               if c not in ("run_id", "scenario", "mode", "seed")]
    ozet = detay.groupby(["scenario", "mode"])[sayisal].mean()
    ozet.to_csv(OUT_DIR / "senaryo_ozeti.csv", encoding="utf-8-sig",
                float_format="%.3f")

    # Karsilastirma tablosu
    kayitlar = []
    for senaryo in ozet.index.get_level_values(0).unique():
        if ("fixed" not in ozet.loc[senaryo].index
                or "adaptive" not in ozet.loc[senaryo].index):
            continue
        for ad, kolon, birim, yon in METRICS:
            f = ozet.loc[(senaryo, "fixed"), kolon]
            a = ozet.loc[(senaryo, "adaptive"), kolon]
            d = yuzde_degisim(f, a)
            kayitlar.append({
                "senaryo": senaryo, "metrik": ad, "birim": birim,
                "sabit": round(f, 2), "adaptif": round(a, 2),
                "degisim_pct": round(d, 1),
                "iyilesme": (d > 0) if yon == "yuksek" else (d < 0),
            })
    karsilastirma = pd.DataFrame(kayitlar)
    karsilastirma.to_csv(OUT_DIR / "karsilastirma.csv", index=False,
                         encoding="utf-8-sig")

    if not karsilastirma.empty:
        karsilastirma_grafigi(ozet, OUT_DIR / "karsilastirma.png")
    grafik_horizon_ms = int(max(
        float(k.get("horizon_s", varsayilan_horizon_s)) for k in kosular) * 1000)
    kuyruk_grafigi(client, kosular, grafik_horizon_ms,
                   OUT_DIR / "kuyruk_zaman_serisi.png")

    print(f"\n{'='*66}")
    print(f"{len(satirlar)} kosu islendi. Cikti: {OUT_DIR}")
    print()
    if not karsilastirma.empty:
        for senaryo in karsilastirma["senaryo"].unique():
            print(f"--- {senaryo} ---")
            alt = karsilastirma[karsilastirma["senaryo"] == senaryo]
            for _, r in alt.iterrows():
                isaret = "+" if r["degisim_pct"] > 0 else ""
                durum = "iyilesme" if r["iyilesme"] else ""
                print(f"  {r['metrik']:<26} {r['sabit']:>9.2f} -> "
                      f"{r['adaptif']:>9.2f} {r['birim']:<10} "
                      f"{isaret}{r['degisim_pct']:.1f}%  {durum}")
            print()

    # Akis sagligi, raporun "sistem" boyutu icin
    print("--- akış sağlığı ---")
    for _, r in detay.iterrows():
        uyari = ""
        if r["tamlik_pct"] < 100.0:
            uyari += " [pencere eksik]"
        if r["uretilen_karar"] != r["uygulanan_komut"]:
            uyari += (f" [karar {r['uretilen_karar']} != "
                      f"uygulanan {r['uygulanan_komut']}]")
        print(f"  {r['run_id']:<44} tamlik %{r['tamlik_pct']:<6} "
              f"kayit/sn {r['islenen_kayit_sn']:<7} "
              f"boşluk {r['maks_akis_boslugu_ms']} ms{uyari}")


if __name__ == "__main__":
    main()
