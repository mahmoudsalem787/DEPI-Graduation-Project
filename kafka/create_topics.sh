#!/usr/bin/env bash
# بديل يدوي لـ kafka-init لو احتجت تعيد إنشاء الـ Topics.
for t in netflow fw_logs silver_events alerts dlq; do
  docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:19092 \
    --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1
done
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --list
