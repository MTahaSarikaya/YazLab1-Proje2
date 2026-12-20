"""docs/rapor.md dosyasını IEEE iki sütunlu düzende PDF'e dönüştürür.

İçeriğin tek kaynağı `rapor.md`'dir; bu script yalnızca biçim verir. Böylece
rapor metni tek yerde durur ve PDF her zaman ondan yeniden üretilebilir.

Kullanım:
    python docs/build_rapor.py

Gereksinimler:
    pip install markdown
    Google Chrome (PDF basımı için headless modda çağrılır)
"""

from __future__ import annotations

import argparse
import io
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

try:
    import markdown
except ImportError:  # pragma: no cover
    sys.exit("markdown paketi gerekli: pip install markdown")

DOCS = Path(__file__).resolve().parent
KAYNAK = DOCS / "rapor.md"
HTML_CIKTI = DOCS / "rapor.html"
PDF_CIKTI = DOCS / "rapor.pdf"

# Sayfanın iki sütununa birden yayılacak görseller. Geri kalanı tek sütuna
# sığar. Karar, görselin en-boy oranına göre elle verilmiştir: çok geniş veya
# çok fazla metin taşıyan şemalar tek sütunda okunmuyor.
GENIS_GORSELLER = {
    "mimari-genis.png",
    "veri-akisi-sira.png",
    "karar-plan.png",
}

CHROME_ADAYLARI = [
    r"C:/Program Files/Google/Chrome/Application/chrome.exe",
    r"C:/Program Files (x86)/Google/Chrome/Application/chrome.exe",
    os.path.expanduser(r"~/AppData/Local/Google/Chrome/Application/chrome.exe"),
    "google-chrome",
    "chromium",
]

CSS = """
@page {
  size: A4;
  margin: 19mm 16mm 20mm 16mm;
}

html { -webkit-print-color-adjust: exact; print-color-adjust: exact; }

body {
  font-family: "Times New Roman", Times, serif;
  font-size: 9.5pt;
  line-height: 1.17;
  color: #000;
  margin: 0;
  text-align: justify;
  hyphens: auto;
}

/* --- başlık bloğu: iki sütunun üstünde, tam genişlik --- */
.baslik { text-align: center; margin-bottom: 10pt; }
.baslik h1 {
  font-size: 20pt;
  font-weight: normal;
  line-height: 1.12;
  margin: 0 0 12pt 0;
  text-align: center;
  hyphens: none;
}
.yazarlar {
  display: flex;
  justify-content: center;
  gap: 34pt;
  flex-wrap: wrap;
  margin-bottom: 8pt;
}
.yazar { text-align: center; font-size: 9.5pt; line-height: 1.25; }
.yazar .ad { font-size: 11pt; }
.yazar .bolum { font-style: italic; }
.depo { font-size: 9pt; text-align: center; margin-bottom: 4pt; }

/* --- iki sütunlu gövde --- */
.govde {
  column-count: 2;
  column-gap: 7mm;
  column-fill: auto;
}

p { margin: 0 0 4pt 0; text-indent: 10pt; }
p.ilk, .ozet p, p.devamsiz { text-indent: 0; }

/* --- özet --- */
.ozet { font-weight: bold; font-size: 9pt; margin-bottom: 7pt; }
.ozet .etiket { font-style: italic; }
.anahtar { font-weight: bold; font-style: italic; font-size: 9pt; margin-bottom: 9pt; }

/* --- bölüm başlıkları --- */
h2 {
  font-size: 10pt;
  font-weight: normal;
  font-variant: small-caps;
  text-align: center;
  margin: 11pt 0 5pt 0;
  break-after: avoid;
  hyphens: none;
}
h3 {
  font-size: 10pt;
  font-weight: normal;
  font-style: italic;
  text-align: left;
  margin: 8pt 0 3pt 0;
  break-after: avoid;
  hyphens: none;
}

/* --- tablolar --- */
.tablo-basligi {
  font-size: 8pt;
  font-variant: small-caps;
  text-align: center;
  margin: 8pt 0 3pt 0;
  text-indent: 0;
  break-after: avoid;
}
table {
  border-collapse: collapse;
  width: 100%;
  font-size: 7.6pt;
  margin: 0 0 8pt 0;
  break-inside: avoid;
}
th, td {
  border: 0.5pt solid #000;
  padding: 1.6pt 3pt;
  text-align: left;
  vertical-align: top;
  hyphens: none;
}
th { font-weight: bold; background: #f0f0f0; }

/* --- şekiller --- */
figure { margin: 7pt 0; break-inside: avoid; text-align: center; }
figure img { max-width: 100%; height: auto; }
figcaption {
  font-size: 8pt;
  text-align: left;
  margin-top: 3pt;
  text-indent: 0;
  hyphens: none;
}
figure.genis {
  column-span: all;
  margin: 9pt 0 10pt 0;
}

.bitisik { white-space: nowrap; }

/* --- listeler --- */
ul, ol { margin: 0 0 5pt 0; padding-left: 13pt; }
li { margin-bottom: 1.5pt; }

/* --- kod --- */
code { font-family: "Consolas", "Courier New", monospace; font-size: 8.4pt; }
pre {
  font-family: "Consolas", "Courier New", monospace;
  font-size: 8pt;
  background: #f5f5f5;
  border: 0.5pt solid #ccc;
  padding: 3pt 4pt;
  margin: 0 0 6pt 0;
  white-space: pre-wrap;
  break-inside: avoid;
}

/* --- kaynakça --- */
.kaynaklar p {
  font-size: 8pt;
  text-indent: -10pt;
  padding-left: 10pt;
  margin-bottom: 2.5pt;
}
"""


def bolumle(metin: str):
    """rapor.md'yi başlık / yazar / özet / gövde parçalarına ayırır."""
    satirlar = metin.split("\n")
    baslik = satirlar[0].lstrip("# ").strip()

    # İlk iki `---` ayıracı: arası özet bloğu, sonrası gövde.
    ayiraclar = [i for i, s in enumerate(satirlar) if s.strip() == "---"]
    if len(ayiraclar) < 2:
        sys.exit("rapor.md'de beklenen iki '---' ayıracı bulunamadı.")

    yazar_blogu = "\n".join(satirlar[1:ayiraclar[0]]).strip()
    ozet_blogu = "\n".join(satirlar[ayiraclar[0] + 1:ayiraclar[1]]).strip()
    govde = "\n".join(satirlar[ayiraclar[1] + 1:]).strip()
    return baslik, yazar_blogu, ozet_blogu, govde


def yazarlari_coz(blok: str) -> str:
    """'**Ad** — bölüm — eposta' satırlarını IEEE yazar kutularına çevirir."""
    kutular = []
    depo = ""
    for satir in blok.split("\n"):
        satir = satir.strip()
        if not satir:
            continue
        if satir.lower().startswith("kod deposu"):
            url = satir.split(":", 1)[1].strip()
            depo = '<div class="depo">Kod deposu: %s</div>' % url
            continue
        parcalar = [p.strip() for p in satir.split("—")]
        ad = parcalar[0].strip("* ")
        geri_kalan = parcalar[1:]
        satirlar_html = ['<div class="ad">%s</div>' % ad]
        for i, p in enumerate(geri_kalan):
            sinif = "bolum" if i == 0 else ""
            satirlar_html.append('<div class="%s">%s</div>' % (sinif, p))
        kutular.append('<div class="yazar">%s</div>' % "".join(satirlar_html))
    return '<div class="yazarlar">%s</div>%s' % ("".join(kutular), depo)


def ozeti_coz(blok: str) -> str:
    html = []
    for parca in blok.split("\n\n"):
        parca = parca.strip().replace("\n", " ")
        if parca.startswith("**Özet**"):
            govde = parca[len("**Özet**"):].lstrip("—").strip()
            html.append('<div class="ozet"><span class="etiket">Özet</span>—%s</div>' % govde)
        elif parca.startswith("**Anahtar Kelimeler**"):
            govde = parca[len("**Anahtar Kelimeler**"):].lstrip("—").strip()
            html.append('<div class="anahtar">Anahtar Kelimeler—%s</div>' % govde)
    return "".join(html)


def govdeyi_duzelt(html: str) -> str:
    """Tablo/şekil başlıklarını ve görselleri IEEE biçimine taşır."""
    # Tablo başlığı: <p><strong>TABLO X.</strong> METIN</p>
    html = re.sub(
        r'<p><strong>(TABLO [IVXL]+\.)</strong>\s*(.*?)</p>',
        r'<p class="tablo-basligi">\1 \2</p>',
        html, flags=re.S)

    # Şekil: görsel + hemen ardından gelen "**Şekil N.** ..." paragrafı
    def sekil(eslesme):
        src = eslesme.group("src")
        alt = eslesme.group("alt")
        aciklama = eslesme.group("aciklama").strip()
        dosya = src.split("/")[-1]
        sinif = " genis" if dosya in GENIS_GORSELLER else ""
        return ('<figure class="sekil%s"><img src="%s" alt="%s">'
                '<figcaption>%s</figcaption></figure>'
                % (sinif, src, alt, aciklama))

    html = re.sub(
        r'<p><img alt="(?P<alt>[^"]*)" src="(?P<src>[^"]+)"\s*/?></p>\s*'
        r'<p><strong>(?P<etiket>Şekil \d+\.)</strong>\s*(?P<aciklama>.*?)</p>',
        lambda m: sekil(m).replace("<figcaption>",
                                   "<figcaption><strong>%s</strong> " % m.group("etiket")),
        html, flags=re.S)

    # "(−%24.0)" gibi parantezler satır sonunda bölünmesin
    html = re.sub(r'\((<strong>)?([−+-]?)%([\d.]+)(</strong>)?\)',
                  lambda m: '<span class="bitisik">(%s%s%%%s%s)</span>' % (
                      m.group(1) or "", m.group(2), m.group(3), m.group(4) or ""),
                  html)

    # Kaynakça bölümünü işaretle
    html = re.sub(r'(<h2>KAYNAKLAR</h2>)', r'\1<div class="kaynaklar">', html)
    if '<div class="kaynaklar">' in html:
        html += "</div>"

    # Bölüm başlığından hemen sonraki paragrafta girinti olmasın
    html = re.sub(r'(</h2>|</h3>)\s*<p>', r'\1<p class="ilk">', html)
    return html


def chrome_bul() -> str:
    for aday in CHROME_ADAYLARI:
        if os.path.sep in aday or "/" in aday:
            if Path(aday).exists():
                return aday
        else:
            yol = shutil.which(aday)
            if yol:
                return yol
    sys.exit("Chrome bulunamadı; PDF basımı için gerekli.")


def main() -> None:
    ayrıştırıcı = argparse.ArgumentParser()
    ayrıştırıcı.add_argument("--sadece-html", action="store_true",
                            help="PDF basma, yalnızca HTML üret.")
    secenekler = ayrıştırıcı.parse_args()

    metin = io.open(KAYNAK, encoding="utf-8").read()
    baslik, yazar_blogu, ozet_blogu, govde_md = bolumle(metin)

    govde_html = markdown.markdown(
        govde_md, extensions=["tables", "fenced_code", "sane_lists"])
    govde_html = govdeyi_duzelt(govde_html)

    belge = """<!DOCTYPE html>
<html lang="tr"><head><meta charset="utf-8"><title>%s</title>
<style>%s</style></head>
<body>
<div class="baslik"><h1>%s</h1>%s</div>
<div class="govde">%s%s</div>
</body></html>""" % (baslik, CSS, baslik, yazarlari_coz(yazar_blogu),
                     ozeti_coz(ozet_blogu), govde_html)

    io.open(HTML_CIKTI, "w", encoding="utf-8", newline="\n").write(belge)
    print("HTML yazıldı: %s" % HTML_CIKTI)

    if secenekler.sadece_html:
        return

    chrome = chrome_bul()
    with tempfile.TemporaryDirectory() as profil:
        komut = [
            chrome, "--headless", "--disable-gpu", "--no-sandbox",
            "--user-data-dir=%s" % profil,
            "--no-pdf-header-footer",
            "--print-to-pdf=%s" % PDF_CIKTI,
            HTML_CIKTI.as_uri(),
        ]
        sonuc = subprocess.run(komut, capture_output=True, text=True)
    if not PDF_CIKTI.exists():
        print(sonuc.stderr[-2000:])
        sys.exit("PDF üretilemedi.")
    print("PDF yazıldı: %s (%.0f KB)" % (PDF_CIKTI, PDF_CIKTI.stat().st_size / 1024))


if __name__ == "__main__":
    main()
