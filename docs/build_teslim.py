"""Teslim için yüklenecek iki `.txt` dosyasını üretir.

Teslim kuralı yalnızca iki dosya kabul ediyor:
    <grupNo>_kaynakkod.txt   — projenin tüm kaynak kodları
    <grupNo>.txt             — GitHub proje bağlantısı

Kullanım:
    python docs/build_teslim.py --grup 14

Kaynak kod dosyası, depoda izlenen (git ls-files) tüm metin dosyalarını
içerir; görseller ve üretilmiş ikili dosyalar dışarıda bırakılır. Dosya
başına bir ayraç ve yol bilgisi yazılır, başa da içindekiler listesi
konur.
"""

from __future__ import annotations

import argparse
import io
import subprocess
import sys
from pathlib import Path

KOK = Path(__file__).resolve().parent.parent

# Metin olmayan veya üretilmiş olduğu için kaynak koda dahil edilmeyen
# uzantılar. Görseller rapora ve depoya ait; kaynak kod dosyasında yerleri yok.
HARIC_UZANTILAR = {".png", ".svg", ".jpg", ".jpeg", ".pdf", ".ico", ".gitkeep"}

# Kaynak kod dosyasının dışında tutulan yollar: rapor çıktıları ve
# deney sonuçları kaynak kod değildir.
HARIC_YOLLAR = (
    "docs/rapor.html",
    "docs/rapor.pdf",
    "experiments/outputs/",
)

# Okunabilirlik için mantıksal sıra: önce sözleşme ve yapılandırma,
# sonra servisler, en sonda yardımcı dosyalar.
SIRA = [
    "CONTRACT.md",
    "config.yaml",
    "docker-compose.yml",
    "sumo/",
    "spark/",
    "decision_service/",
    "infra/",
    "experiments/",
    "docs/",
    "README.md",
]


def izlenen_dosyalar() -> list[str]:
    cikti = subprocess.run(["git", "ls-files"], cwd=str(KOK),
                           capture_output=True, text=True, check=True)
    return [s for s in cikti.stdout.splitlines() if s.strip()]


def dahil_mi(yol: str) -> bool:
    if any(yol.startswith(h) for h in HARIC_YOLLAR):
        return False
    son = Path(yol).suffix.lower()
    if son in HARIC_UZANTILAR:
        return False
    if Path(yol).name == ".gitkeep":
        return False
    return True


def sira_anahtari(yol: str) -> tuple:
    for i, onek in enumerate(SIRA):
        if yol == onek or yol.startswith(onek):
            return (i, yol)
    return (len(SIRA), yol)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--grup", required=True,
                    help="Grup numarası, örn. 14")
    ap.add_argument("--repo",
                    default="https://github.com/MTahaSarikaya/YazLab1-Proje2",
                    help="GitHub proje bağlantısı")
    ap.add_argument("--cikti-dizini", default=str(KOK / "teslim"),
                    help="Üretilen dosyaların yazılacağı dizin")
    args = ap.parse_args()

    cikti_dizini = Path(args.cikti_dizini)
    cikti_dizini.mkdir(parents=True, exist_ok=True)

    dosyalar = sorted((y for y in izlenen_dosyalar() if dahil_mi(y)),
                      key=sira_anahtari)
    if not dosyalar:
        sys.exit("Hiç dosya seçilmedi; filtreleri kontrol edin.")

    parcalar = []
    parcalar.append("=" * 78)
    parcalar.append("YazLab I - Proje 2")
    parcalar.append("Gercek Zamanli Buyuk Veri Tabanli Adaptif Trafik Sinyal Kontrol Sistemi")
    parcalar.append("")
    parcalar.append("Muhammed Taha Sarikaya  - 241307012")
    parcalar.append("Mustafa Altay           - 241307117")
    parcalar.append("")
    parcalar.append("Depo: %s" % args.repo)
    parcalar.append("Bu dosya %d kaynak dosyasini icerir." % len(dosyalar))
    parcalar.append("=" * 78)
    parcalar.append("")
    parcalar.append("ICINDEKILER")
    parcalar.append("")
    for i, yol in enumerate(dosyalar, 1):
        parcalar.append("%3d. %s" % (i, yol))
    parcalar.append("")

    for i, yol in enumerate(dosyalar, 1):
        tam = KOK / yol
        try:
            icerik = io.open(tam, encoding="utf-8").read()
        except UnicodeDecodeError:
            print("  atlandi (metin degil): %s" % yol)
            continue
        parcalar.append("")
        parcalar.append("=" * 78)
        parcalar.append("DOSYA %d/%d: %s" % (i, len(dosyalar), yol))
        parcalar.append("=" * 78)
        parcalar.append(icerik.rstrip("\n"))

    kaynak_metni = "\n".join(parcalar) + "\n"
    kaynak_yolu = cikti_dizini / ("%s_kaynakkod.txt" % args.grup)
    io.open(kaynak_yolu, "w", encoding="utf-8", newline="\n").write(kaynak_metni)

    link_yolu = cikti_dizini / ("%s.txt" % args.grup)
    io.open(link_yolu, "w", encoding="utf-8", newline="\n").write(args.repo + "\n")

    print("%s  (%d dosya, %.0f KB, %d satir)"
          % (kaynak_yolu, len(dosyalar), kaynak_yolu.stat().st_size / 1024,
             kaynak_metni.count("\n")))
    print("%s  (%s)" % (link_yolu, args.repo))


if __name__ == "__main__":
    main()
