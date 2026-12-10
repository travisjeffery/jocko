"""Supplemental test: Kafka 4.0.2 has a delete-records CLI but no kafkatest for it."""
import json

# These dependencies are installed in the pinned Ducktape image, not on the host.
from ducktape.mark.resource import cluster  # type: ignore[import-not-found]
from ducktape.tests.test import Test  # type: ignore[import-not-found]
from kafkatest.services.kafka import KafkaService  # type: ignore[import-not-found]


class DeleteRecordsTest(Test):
    @cluster(num_nodes=3)
    def test_low_watermark(self):
        topic = "delete-records"
        kafka = KafkaService(self.test_context, num_nodes=3, zk=None,
                             topics={topic: {"partitions": 1, "replication-factor": 3}})
        kafka.start()
        node = kafka.nodes[0]
        server = kafka.bootstrap_servers()

        def run(tool, args):
            cmd = f"{kafka.path.script(tool, node)} --bootstrap-server {server} {args}"
            return "".join(node.account.ssh_capture(cmd))

        events = run("kafka-verifiable-producer.sh", f"--topic {topic} --max-messages 20 --acks -1")
        acks = [json.loads(line) for line in events.splitlines() if line.startswith("{")]
        assert sorted(e["offset"] for e in acks if e["name"] == "producer_send_success") == list(range(20))
        plan = "/mnt/jocko/delete-records.json"
        node.account.create_file(plan, json.dumps({"version": 1, "partitions": [
            {"topic": topic, "partition": 0, "offset": 10}]}))
        assert "low_watermark: 10" in run("kafka-delete-records.sh", f"--offset-json-file {plan}")
        assert run("kafka-get-offsets.sh", f"--topic {topic} --time earliest").strip() == f"{topic}:0:10"
        assert run("kafka-get-offsets.sh", f"--topic {topic} --time latest").strip() == f"{topic}:0:20"
