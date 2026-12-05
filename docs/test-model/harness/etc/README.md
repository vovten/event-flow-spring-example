# /tmp fixtures used by the harness

The harness run_*.py scripts and app launches reference these files at /tmp.
Recreate before a rerun:

    cp etc/evf-*.yaml /tmp/
    cp etc/evf_pub /tmp/evf_pub
    cp etc/evf_topic /tmp/evf_topic
    cp etc/evf_rerun2_topic /tmp/evf_rerun2_topic
    cp etc/evf_rerun2_ts /tmp/evf_rerun2_ts

Contents:
- evf-local-only.yaml     dispatcher consumes local-queue only (no Kafka in-transport)
- evf-dispatcher-off.yaml dispatcher disabled + capacity-1 queue (queue-full mode)
- evf-backpressure.yaml  BP-01/03/04/05/06/07/08: local-queue only, shared capacity 64
- evf-backpressure-full.yaml  BP-02: local-queue only, shared capacity 4 (queue-full)
- evf-kafka-backpressure.yaml  BP-KAF-*: isolated topic/group + per-partition in-flight/buffer limits
- evf-badkafka.yaml       publisher channels -> dead Kafka port (localhost:9999)
- evf-isolated.yaml       isolated Kafka topic/group via ${EVF_TOPIC}/${EVF_GROUP} env
- evf-cfg06/07/08/10.yaml list-element overrides for CFG-06/07/08/10 (Spring Boot limitation)
- evf_pub                 "<topic> <group> <ts>" for PUB/ENV/KEY scripts (table event_store_pub_<ts>)
- evf_topic / evf_rerun2_topic  isolated Kafka topics (3 partitions each)
- evf_rerun2_ts           table suffix ts for run_ser_sto_2.py

Also create the two Kafka topics before a rerun (kcat cannot create topics):

    docker run --rm --network host apache/kafka:latest /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server localhost:9092 --create --topic evf-run-20261129 --partitions 3 --replication-factor 1
    # same for evf-run2-20261129
