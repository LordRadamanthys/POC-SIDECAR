#!/bin/sh
echo '{"use_api_a": false}' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic parameters
echo "→ published use_api_a=false"
