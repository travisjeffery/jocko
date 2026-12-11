# Connecting Standard Kafka Clients to Jocko

Start a local Jocko broker first:

```bash
cargo run --release -p jocko -- broker --id 1 --data-dir /tmp/jocko --bootstrap
```

## `kcat` (`kafkacat`)

```bash
# Inspect broker metadata
kcat -b 127.0.0.1:9092 -L

# Produce messages
printf "hello\nworld\n" | kcat -b 127.0.0.1:9092 -t demo -P

# Consume from beginning
kcat -b 127.0.0.1:9092 -t demo -C -o beginning -e
```

## Rust (`rdkafka` / `rskafka`)

Complete runnable examples covering:
- `rskafka` producing and fetching across `none`, `gzip`, `snappy`, `lz4`, and `zstd`
- `rdkafka` (`librdkafka`) AdminClient, idempotent Zstd producer, consumer groups, offset persistence across broker restarts
- `rdkafka` exactly-once transactions (`commit` and `abort` with `isolation.level=read_committed`)
- `rdkafka` `SASL_PLAINTEXT` (`PLAIN`) and `SASL_SSL` (`SCRAM-SHA-256` with TLS verification)

are executed directly in CI via [`crates/jocko-broker/tests/kafka_clients_compat.rs`](../../crates/jocko-broker/tests/kafka_clients_compat.rs):

```bash
cargo test -p jocko-broker --test kafka_clients_compat
```

## Apache Kafka CLI Tools

```bash
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic demo --partitions 3 --replication-factor 1
kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic demo
kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic demo --from-beginning
```
