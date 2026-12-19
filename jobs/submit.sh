#!/usr/bin/env bash
# Lance un job PySpark sur le cluster standalone avec les connecteurs Kafka, Delta et S3A.
# À exécuter dans le conteneur Jupyter :
#   docker compose exec jupyter bash /home/jovyan/jobs/submit.sh /home/jovyan/jobs/partie5_streaming.py
set -euo pipefail

PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4"

exec /usr/local/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages "$PACKAGES" \
  --conf spark.jars.ivy=/opt/fastfood-data/.ivy2 \
  --conf spark.driver.host=jupyter \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.memory=1g \
  --conf spark.executor.memory=900m \
  --py-files /home/jovyan/jobs/common.py \
  "$@"
