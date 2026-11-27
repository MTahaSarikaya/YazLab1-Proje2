#!/usr/bin/env bash
# Spark işini başlatan tek giriş noktası — CONTRACT.md §7
#
# Kullanım (koşu başına bir kez, run_experiments.py tarafından çağrılır):
#   docker compose exec -d spark /usr/local/bin/run_spark.sh \
#     --config /app/config.yaml \
#     --run-id <run_id> \
#     --checkpoint-dir /tmp/spark_checkpoints/<run_id>
#
# Argümanlar olduğu gibi Python işine aktarılır; bu script sadece
# spark-submit çağrısını ve JAR/bellek ayarlarını tek yerde tutar.
#
# DİKKAT: Bu dosya LF satır sonuyla saklanmalı (repo kökündeki
# .gitattributes bunu zorluyor). CRLF ile imaja kopyalanırsa Linux
# shebang satırını bozuk okur ve "exec format error" verir.

set -euo pipefail

# Varsayılan Spark işi Mustafa'nın streaming_job.py dosyası.
# Aşama 1 kanıt testinde aynı script'i SPARK_APP ile iskelete yöneltiyoruz,
# böylece run_spark.sh'in kendisi de gerçek işten önce doğrulanmış oluyor.
SPARK_APP="${SPARK_APP:-/opt/spark-app/streaming_job.py}"

# Tek makinede çalışıyoruz; ayrı worker container'ı yok.
SPARK_MASTER="${SPARK_MASTER_URL:-local[*]}"

if [[ ! -f "${SPARK_APP}" ]]; then
  echo "HATA: Spark isi bulunamadi: ${SPARK_APP}" >&2
  exit 1
fi

echo "Spark isi baslatiliyor: ${SPARK_APP} (master=${SPARK_MASTER})"

exec /opt/spark/bin/spark-submit \
  --master "${SPARK_MASTER}" \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.ui.showConsoleProgress=false \
  "${SPARK_APP}" "$@"
