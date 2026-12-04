# Karar servisi imajı — CONTRACT.md §1
#
# Spark'tan tamamen ayrı bir süreç. Bu ayrım bilinçli ve puanlanan bir
# gereksinim: analiz katmanı (Spark) gösterge üretir, kontrol katmanı
# (bu servis) karar verir. Spark içinde plan değiştiren kod bulunmayacak.

FROM python:3.11-slim

# Sürümler sabit: teslim şartı sistemin başka bir bilgisayarda yeniden
# çalıştırılabilmesi. Sabitlenmezse aylar sonra derlenen imaj farklı
# paketlerle gelir ve "bizde çalışıyordu" durumuna düşeriz.
# Buradaki sürümler bu makinede derlenip çalıştığı doğrulanmış olanlar.
RUN pip install --no-cache-dir \
      "kafka-python-ng==2.2.3" \
      "clickhouse-connect==1.13.0" \
      "PyYAML==6.0.4"

WORKDIR /app

# main.py "from decision_service.rules import ..." yazıyor; script olarak
# çalıştırıldığında sys.path dosyanın kendi klasörüyle başladığı için
# /app'i de yola ekliyoruz. Böylece hem container'da hem testlerde tek bir
# import biçimi geçerli oluyor.
ENV PYTHONPATH=/app

# -u: çıktı tamponlanmasın, "docker compose logs" anlık görünsün.
CMD ["python", "-u", "/app/decision_service/main.py"]
