"""Ensure a Kafka topic exists with the exact partition count.

The broker here runs the Kafka binary distribution without `bin/` tooling, so
`kafka-topics.sh` cannot create topics; auto-creation on first produce gives only
1 partition, while KAF-05 requires 3 ("3 records, 1 processing, 2 duplicates").
Topic metadata is therefore set over the AdminClient from kafka-clients.

Usage:  java -cp <kafka-clients.jar>:<slf4j-api.jar>:<this dir> MakeTopic.java <topic> [partitions]
or via harness: python3 -c "…"?  -> simplest: `java MakeTopic.java <topic>` (single-file source).
"""
import os
import subprocess
import glob
import sys

M2 = os.path.expanduser("~/.m2/repository")


def _jar(pattern):
    hits = sorted(glob.glob(os.path.join(M2, pattern)))
    return hits[-1] if hits else None


def classpath():
    parts = [_jar("org/apache/kafka/kafka-clients/*/kafka-clients-*.jar"),
             _jar("org/slf4j/slf4j-api/*/slf4j-api-*.jar")]
    cp = [p for p in parts if p]
    if not cp:
        raise RuntimeError("kafka-clients not found in ~/.m2")
    return os.pathsep.join(cp)


JAVA_SRC = r'''
import org.apache.kafka.clients.admin.*;
import java.util.*;

public class MakeTopic {
    public static void main(String[] a) throws Exception {
        String topic = a[0];
        int parts = a.length > 1 ? Integer.parseInt(a[1]) : 3;
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        try (Admin admin = Admin.create(p)) {
            boolean exists = admin.listTopics().names().get().contains(topic);
            if (!exists) {
                admin.createTopics(List.of(
                    new NewTopic(topic, parts, (short) 1))).all().get();
                System.out.println("created " + topic + " with " + parts + " partitions");
            } else {
                System.out.println("exists " + topic);
            }
        }
    }
}
'''


def ensure_topic(topic, partitions=3):
    """Create `topic` with `partitions` partitions if missing. Idempotent."""
    path = "/tmp/MakeTopic.java"
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(JAVA_SRC)
    cp = classpath()
    r = subprocess.run(["java", "-cp", cp, path, topic, str(partitions)],
                       capture_output=True, text=True, timeout=120)
    if r.returncode != 0:
        raise RuntimeError(f"MakeTopic failed: {r.stderr[-400:]}")
    return r.stdout.strip()


if __name__ == "__main__":
    print(ensure_topic(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 3))
