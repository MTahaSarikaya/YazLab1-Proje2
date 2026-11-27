# Headless SUMO + TraCI köprüsü imajı — CONTRACT.md §1
#
# Container içinde yalnızca headless "sumo" çalışır. sumo-gui sadece yerel
# geliştirme içindir (plan geçişlerini gözle doğrularken Mustafa kendi
# makinesinde kullanacak).

FROM python:3.11-slim

# SUMO sürümü yerelde ve container'da BİREBİR aynı olmalı — Aşama 1'in
# 2. kanıt testi tam olarak bunu doğruluyor. Sürüm farkı, ağ dosyasının
# farklı yorumlanmasına ve iki makinede farklı sonuç çıkmasına yol açar.
ARG SUMO_VERSION=1.20.0

# eclipse-sumo tekerleğindeki "sumo" ikilisi headless olmasına rağmen X11
# ve OpenGL paylaşımlı kütüphanelerine bağlı. python:3.11-slim bunları
# içermediği için "sumo --version" bile
# "libX11.so.6: cannot open shared object file" ile düşüyor.
# Aşağıdakiler ikilinin açılabilmesi için gereken en küçük küme; X sunucusu
# kurmuyoruz, yalnızca kütüphaneler.
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
      libx11-6 libxext6 libxrender1 libxcursor1 libxrandr2 \
      libxinerama1 libxi6 libxft2 libsm6 libice6 \
      libgl1 libglu1-mesa libfontconfig1 libfreetype6; \
    rm -rf /var/lib/apt/lists/*

# Sürümler sabit: başka bir bilgisayarda aynı imajın üretilebilmesi için.
RUN pip install --no-cache-dir \
      "eclipse-sumo==${SUMO_VERSION}" \
      "traci==${SUMO_VERSION}" \
      "sumolib==${SUMO_VERSION}" \
      "kafka-python-ng==2.2.3" \
      "clickhouse-connect==1.13.0" \
      "PyYAML==6.0.4"

# NOT: CONTRACT §1 bağımlılık listesinde traci ve sumolib ayrıca yazılı
# değil ama ZORUNLULAR. Temiz bir ortamda ölçüldü: yalnız eclipse-sumo
# kurulduğunda "sumo --version" çalışıyor, fakat "import traci" ve
# "import sumolib" ModuleNotFoundError veriyor. traci_bridge.py ikisini de
# kullanacağı için sürüme sabitlenmiş halde eklendi. Yerel kurulumda da
# aynısı gerekiyor.

WORKDIR /app

# Varsayılan komut yok: bu servis "docker compose up" ile sürekli ayakta
# durmaz, koşu başına "docker compose run --rm sumo ..." ile çağrılır.
CMD ["python", "-c", "import traci, sumolib; print('SUMO imaji hazir')"]
